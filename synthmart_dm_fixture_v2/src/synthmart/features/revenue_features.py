import os
import time
from functools import reduce

from pyspark.sql import DataFrame as DF, SparkSession
from pyspark.sql import Window
import pyspark.sql.functions as F

from sparkprofile.create_spark_instance import generate_spark_instance
from lakeio.io import invalidate_impala
from synthmart.features.feature_utils import build_parquet_path, prior_periods, checking_dataframe_values
from synthmart.features.feature_config import (
    data_mart_name,
    run_date as DEFAULT_RUN_DATE,
    REV_WINDOW_SHORT,
    REV_WINDOW_LONG,
    REV_RANK_PARTITION,
    AREA_REVENUE,
)
from synthmart.data_engineering.utils import period_from_date


# revenue features: short and long window sums of NII and fees, plus a rank inside the segment
# product families we do not book revenue for (internal / suspense)
EXCLUDE_FAMILIES = ["SUSP", "INT"]
NEG_REV_FLOOR = -100000.00      # anything lower is a GL correction, not customer revenue
CORE_DB = "SYNTH_CORE"
FEAT_DB = "SYNTH_FEATURES"


def revenue_history(spark: SparkSession, period: str) -> DF:
    periods = prior_periods(period, REV_WINDOW_LONG)
    plist = ",".join("'" + p + "'" for p in periods)
    excl = ",".join("'" + p + "'" for p in EXCLUDE_FAMILIES)
    hist = spark.sql(f"""
        SELECT cust_id, period,
               sum(nii_amt) AS nii_amt,
               sum(fee_amt) AS fee_amt,
               sum(total_rev) AS total_rev
        FROM SYNTH_CORE.core_revenue_monthly
        WHERE period IN ({plist})
          AND product_family NOT IN ({excl})
          AND total_rev > {NEG_REV_FLOOR}
        GROUP BY cust_id, period
    """)
    return hist


def fill_missing_months(spark: SparkSession, hist: DF, period: str) -> DF:
    # customers with no revenue in a month have no row, which breaks rowsBetween windows
    periods = prior_periods(period, REV_WINDOW_LONG)
    months = spark.createDataFrame([(p,) for p in periods], ["period"])
    custs = hist.select("cust_id").distinct()
    grid = custs.crossJoin(months)
    out = grid.join(hist, ["cust_id", "period"], "left").fillna(0, subset=["nii_amt", "fee_amt", "total_rev"])
    return out


def window_sums(df: DF) -> DF:
    w = Window.partitionBy("cust_id").orderBy("period")
    w_short = w.rowsBetween(-(REV_WINDOW_SHORT - 1), 0)
    w_long = w.rowsBetween(-(REV_WINDOW_LONG - 1), 0)
    out = (
        df.withColumn("nii_3m", F.sum("nii_amt").over(w_short))
        .withColumn("fee_3m", F.sum("fee_amt").over(w_short))
        .withColumn("total_rev_12m", F.sum("total_rev").over(w_long))
        .withColumn("months_with_rev", F.sum(F.when(F.col("total_rev") != 0, 1).otherwise(0)).over(w_long))
    )
    return out


def rank_in_segment(spark: SparkSession, cur: DF, period: str) -> DF:
    cur.createOrReplaceTempView("v_rev_cur")
    ranked = spark.sql(f"""
        WITH seg AS (
            SELECT r.*, coalesce(c.{REV_RANK_PARTITION}, 'UNK') AS rank_grp
            FROM v_rev_cur r
            LEFT JOIN SYNTH_CORE.core_customer_dim c ON r.cust_id = c.cust_id
        )
        SELECT cust_id, nii_3m, fee_3m, total_rev_12m, months_with_rev, rank_grp,
               CAST(dense_rank() OVER (PARTITION BY rank_grp ORDER BY total_rev_12m DESC) AS INT) AS rev_rank,
               percent_rank() OVER (PARTITION BY rank_grp ORDER BY total_rev_12m DESC) AS rev_pct_rank,
               ntile(10) OVER (PARTITION BY rank_grp ORDER BY total_rev_12m DESC) AS rev_decile,
               '{period}' AS period
        FROM seg
    """)
    return ranked


def fee_mix(spark: SparkSession, period: str) -> DF:
    # fee share by product family for the current month only, used for logging
    return spark.sql(
        "SELECT product_family, sum(fee_amt) AS fee_amt, sum(nii_amt) AS nii_amt, "
        "sum(fee_amt) / nullif(sum(total_rev), 0) AS fee_share "
        "FROM SYNTH_CORE.core_revenue_monthly WHERE period = '" + period + "' "
        "GROUP BY product_family ORDER BY fee_amt DESC"
    )


def top_n_by_family(spark: SparkSession, period: str, n: int = 5) -> DF:
    # each product family's top customers by revenue this month
    w = Window.partitionBy("product_family").orderBy(F.desc("total_rev"))
    df = (
        spark.table("SYNTH_CORE.core_revenue_monthly")
        .where(F.col("period") == period)
        .withColumn("rn", F.row_number().over(w))
        .where(F.col("rn") <= n)
    )
    return df


def union_family_totals(spark: SparkSession, period: str) -> DF:
    # nii and fee as long rows, stacked
    base = spark.table("SYNTH_CORE.core_revenue_monthly").where(F.col("period") == period)
    parts = [
        base.groupBy("product_family").agg(F.sum(c).alias("amt")).withColumn("rev_type", F.lit(c))
        for c in ("nii_amt", "fee_amt", "total_rev")
    ]
    return reduce(DF.unionByName, parts)


def validate(final: DF) -> None:
    # ranks should start at 1 in every group
    bad = final.groupBy("rank_grp").agg(F.min("rev_rank").alias("mn")).where(F.col("mn") != 1).count()
    assert bad == 0, "rev_rank does not start at 1 for %s groups" % bad
    neg = final.where(F.col("total_rev_12m") < 0).count()
    print("customers with negative 12m revenue:", neg)


def write(spark: SparkSession, final: DF, run_date: str, period: str) -> str:
    out = final.select(
        "cust_id",
        F.col("nii_3m").cast("decimal(18,2)").alias("nii_3m"),
        F.col("fee_3m").cast("decimal(18,2)").alias("fee_3m"),
        F.col("total_rev_12m").cast("decimal(18,2)").alias("total_rev_12m"),
        "rev_rank",
        "period",
    )
    out.createOrReplaceTempView("v_rev_out")

    # hive table through SQL, dynamic partition on period
    spark.sql("""
        INSERT INTO TABLE SYNTH_FEATURES.ftr_revenue_monthly PARTITION (period)
        SELECT cust_id, nii_3m, fee_3m, total_rev_12m, rev_rank, period FROM v_rev_out
    """)

    path = build_parquet_path(data_mart_name, AREA_REVENUE, run_date, period)
    # Coalesce to reduce small files on HDFS write
    out.coalesce(10).write.mode("overwrite").partitionBy("period").parquet(path)
    invalidate_impala("SYNTH_FEATURES.ftr_revenue_monthly")
    return path


def revenue_trend(hist: DF) -> DF:
    # slope of monthly total revenue over the long window, from the shared helper
    from synthmart.features.feature_utils import slope_over_window
    tr = slope_over_window(hist.select("cust_id", "period", "total_rev"), "total_rev", REV_WINDOW_LONG)
    return tr


def concentration(final: DF) -> dict:
    """Share of 12 month revenue held by the top 1% / 10% of customers.

    Args:
        final (DataFrame): Ranked revenue features.

    Returns:
        dict: top1_share, top10_share, gini (approximate, from deciles).
    """
    w = Window.orderBy(F.desc("total_rev_12m"))
    tot = final.agg(F.sum("total_rev_12m")).first()[0] or 0.0
    if not tot:
        return {"top1_share": 0.0, "top10_share": 0.0, "gini": 0.0}
    pct = final.select("total_rev_12m", F.percent_rank().over(w).alias("pr"))
    top1 = pct.where(F.col("pr") <= 0.01).agg(F.sum("total_rev_12m")).first()[0] or 0.0
    top10 = pct.where(F.col("pr") <= 0.10).agg(F.sum("total_rev_12m")).first()[0] or 0.0
    dec = (
        pct.withColumn("dec", F.least(F.floor(F.col("pr") * 10) + 1, F.lit(10)))
        .groupBy("dec").agg(F.sum("total_rev_12m").alias("rev"))
        .orderBy(F.desc("dec"))
    )
    shares = [r["rev"] / tot for r in dec.take(10)]
    cum, area = 0.0, 0.0
    for s in shares:
        area += (cum + cum + s) / 2.0 * 0.1
        cum += s
    gini = 1.0 - 2.0 * area
    res = {"top1_share": round(top1 / tot, 4), "top10_share": round(top10 / tot, 4), "gini": round(gini, 4)}
    print("revenue concentration", res)
    return res


def rank_stability(spark: SparkSession, final: DF, period: str) -> float:
    # share of last month's top 1000 that are still top 1000
    prev_period = prior_periods(period, 2)[1]
    prev = spark.sql(f"""
        SELECT cust_id FROM (
            SELECT cust_id, row_number() OVER (ORDER BY total_rev_12m DESC) AS rn
            FROM {FEAT_DB}.ftr_revenue_monthly
            WHERE period = '{prev_period}'
        ) x WHERE rn <= 1000
    """)
    cur = final.orderBy(F.desc("total_rev_12m")).limit(1000).select("cust_id")
    n_prev = prev.count()
    if n_prev == 0:
        print("no prior ranks for", prev_period)
        return 0.0
    kept = cur.join(prev, "cust_id").count()
    rate = kept / float(n_prev)
    print("top1000 retention vs %s: %.3f" % (prev_period, rate))
    return rate


def fee_types(spark: SparkSession, period: str) -> DF:
    # fee counts by type for the month, so the fee_3m number can be explained to finance
    return (
        spark.table("SYNTH_STAGE.stg_txn_enriched")
        .where((F.col("txn_month") == period) & F.col("txn_type_cd").isin("FEE", "SVC", "OD", "WIRE_FEE"))
        .groupBy("cust_id")
        .pivot("txn_type_cd", ["FEE", "SVC", "OD", "WIRE_FEE"])
        .agg(F.sum(F.abs("txn_amt")))
        .fillna(0)
    )


def negative_revenue_customers(hist: DF) -> DF:
    # customers with negative total revenue in 3+ of the last 12 months (usually waived fees + rebates)
    return (
        hist.groupBy("cust_id")
        .agg(F.sum(F.when(F.col("total_rev") < 0, 1).otherwise(0)).alias("neg_months"))
        .where(F.col("neg_months") >= 3)
    )


def margin_by_family(spark: SparkSession, period: str) -> DF:
    # nii per unit of average balance by family, uses the monthly balances from core
    return spark.sql(f"""
        SELECT r.product_family,
               sum(r.nii_amt) AS nii_amt,
               sum(b.avg_bal) AS avg_bal,
               sum(r.nii_amt) * 12 / nullif(sum(b.avg_bal), 0) AS annual_margin
        FROM {CORE_DB}.core_revenue_monthly r
        JOIN {CORE_DB}.core_monthly_balances b
          ON r.cust_id = b.cust_id AND r.product_family = b.product_family AND r.period = b.period
        WHERE r.period = '{period}'
        GROUP BY r.product_family
    """)


def debug_extras(spark: SparkSession, hist: DF, final: DF, period: str) -> None:
    concentration(final)
    rank_stability(spark, final, period)
    margin_by_family(spark, period).show(20, False)
    fee_types(spark, period).describe().show()
    print("negative revenue customers:", negative_revenue_customers(hist).count())
    revenue_trend(hist).where(F.col("period") == period).describe("total_rev_slope").show()


# old version used a 6 month short window
# REV_WINDOW_SHORT = 6
# periods = ["202412", "202501", "202502", "202503", "202504", "202505", "202506"]


def main(spark: SparkSession, run_date: str = None, period: str = None):
    run_date = run_date or DEFAULT_RUN_DATE
    period = period or period_from_date(run_date)
    t0 = time.time()

    hist = revenue_history(spark, period)
    hist = fill_missing_months(spark, hist, period)
    hist = window_sums(hist)
    hist.persist()

    cur = hist.where(F.col("period") == period).drop("period")
    final = rank_in_segment(spark, cur, period)
    print(final.count())

    validate(final)
    checking_dataframe_values(final, "SYNTH_FEATURES.ftr_revenue_monthly")
    fee_mix(spark, period).show(20, False)
    if os.getenv("SYNTH_DEBUG", "0") == "1":
        debug_extras(spark, hist, final, period)

    path = write(spark, final, run_date, period)
    hist.unpersist()
    print("revenue features ->", path, "%.1fs" % (time.time() - t0))
    return path


def tier_thresholds(final: DF, cuts=(0.5, 0.8, 0.95, 0.99)) -> dict:
    # revenue value tiers per rank group, finance wants these in the monthly pack
    out = {}
    groups = [r[0] for r in final.select("rank_grp").distinct().take(50)]
    if len(groups) >= 50:
        print("WARNING: more than 50 rank groups, only the first 50 get tiers")
    for g in groups:
        sub = final.where(F.col("rank_grp") == g)
        q = sub.approxQuantile("total_rev_12m", list(cuts), 0.01)
        out[g] = dict(zip(["p%d" % int(c * 100) for c in cuts], q))
    for g, v in out.items():
        print("revenue tiers", g, v)
    return out


def value_tier_expr(th: dict, grp_col="rank_grp", val_col="total_rev_12m"):
    # turns the thresholds dict into one CASE expression, groups with no thresholds get T0
    expr = None
    for g, v in th.items():
        cond = F.col(grp_col) == g
        tier = (
            F.when(F.col(val_col) >= v.get("p99", 1e18), "T4")
            .when(F.col(val_col) >= v.get("p95", 1e18), "T3")
            .when(F.col(val_col) >= v.get("p80", 1e18), "T2")
            .when(F.col(val_col) >= v.get("p50", 1e18), "T1")
            .otherwise("T0")
        )
        expr = F.when(cond, tier) if expr is None else expr.when(cond, tier)
    return expr.otherwise("T0") if expr is not None else F.lit("T0")


def rebuild(spark: SparkSession, run_dates, periods):
    # oldest first so the parquet for prior months exists when the deltas run downstream
    for d, p in sorted(zip(run_dates, periods), key=lambda x: x[1]):
        print("revenue rebuild", d, p)
        main(spark, d, p)


# th = tier_thresholds(final)
# final = final.withColumn("value_tier", value_tier_expr(th))
# final.groupBy("rank_grp", "value_tier").count().show()


def write_tiers_csv(th: dict, period: str, out_dir: str = "output") -> str:
    # finance picks this file up from the shared drive sync
    if not os.path.exists(out_dir):
        os.makedirs(out_dir)
    path = os.path.join(out_dir, "revenue_tiers_" + period + ".csv")
    with open(path, "w") as fh:
        fh.write("rank_grp,p50,p80,p95,p99\n")
        for g, v in sorted(th.items()):
            fh.write("%s,%s,%s,%s,%s\n" % (g, v.get("p50"), v.get("p80"), v.get("p95"), v.get("p99")))
    return path


if __name__ == "__main__":
    import sys
    from synthmart.features import feature_config as cfg
    spark = generate_spark_instance(total_memory=80, total_vcpu=4, app_name="ftr_revenue_monthly")
    if "--all" in sys.argv:
        rebuild(spark, cfg.run_dates, cfg.periods)
    else:
        main(spark)
    spark.stop()
