import os, copy, time
import sys

from pyspark.sql import DataFrame as DF, SparkSession
from pyspark.sql import Window
import pyspark.sql.functions as F
from pyspark.sql.types import DoubleType

from sparkprofile import generate_spark_instance
from lakeio.io import invalidate_impala
from synthmart.features.feature_utils import *
from synthmart.features import feature_config as cfg
from synthmart.data_engineering.utils import period_from_date, month_end_list, timed
import pyspark.sql.functions as F


# Creating variables
TBL = "SYNTH_FEATURES.ftr_deposit_monthly"
FAMILIES = cfg.PRODUCT_FAMILIES_DEPOSIT
LOOKBACK = cfg.TREND_MONTHS + 1          # one extra month so the first lag is not null

KEEP = ["cust_id", "dda_avg_bal", "sav_avg_bal", "cd_avg_bal", "bal_trend_3m", "deposit_cnt", "withdrawal_cnt", "period"]

# MMDA was folded into SAV in 2024, old feeds still send it
FAMILY_REMAP = {"MMDA": "SAV", "CHK": "DDA", "TD": "CD"}

# old 6 month trend, too noisy
# TREND_MONTHS = 6


def monthly_balances(spark: SparkSession, period: str) -> DF:
    periods = month_end_list(period, LOOKBACK)
    in_list = period_in_list_sql(periods)
    remap = " ".join("WHEN product_family = '%s' THEN '%s'" % (k, v) for k, v in FAMILY_REMAP.items())
    sql = (
        "SELECT cust_id, "
        "CASE " + remap + " ELSE product_family END AS product_family, "
        "period, avg_bal, end_bal "
        "FROM SYNTH_CORE.core_monthly_balances "
        "WHERE period IN " + in_list
    )
    print(sql)
    return spark.sql(sql)


def pivot_families(bal: DF) -> DF:
    # one row per customer and period, one column per deposit family
    piv = (
        bal.where(F.col("product_family").isin(FAMILIES))
        .groupBy("cust_id", "period")
        .pivot("product_family", FAMILIES)
        .agg(F.sum("avg_bal"))
    )
    for fam in FAMILIES:
        if fam not in piv.columns:
            # family missing for the whole month (happened with CD in 202503)
            piv = piv.withColumn(fam, F.lit(0))
    for fam in FAMILIES:
        piv = piv.withColumnRenamed(fam, fam.lower() + "_avg_bal")
    return piv


def total_deposit_balance(piv: DF) -> DF:
    bal_cols = [c for c in piv.columns if c.endswith("_avg_bal")]
    total = None
    for c in bal_cols:
        expr = F.coalesce(F.col(c), F.lit(0))
        total = expr if total is None else total + expr
    return piv.withColumn("total_dep_bal", total.cast(DoubleType()))


def three_month_trend(piv: DF) -> DF:
    """Relative change of the total deposit balance over the last 3 months.

    Args:
        piv (DataFrame): Output of total_deposit_balance, several periods per customer.

    Returns:
        DataFrame: piv with bal_trend_3m (null when there is no history).
    """
    w = Window.partitionBy("cust_id").orderBy("period")
    lagged = F.lag("total_dep_bal", cfg.TREND_MONTHS).over(w)
    out = (
        piv.withColumn("bal_3m_ago", lagged)
        .withColumn(
            "bal_trend_3m",
            F.when(F.col("bal_3m_ago").isNull() | (F.col("bal_3m_ago") <= cfg.MIN_AVG_BAL), F.lit(None))
            .otherwise((F.col("total_dep_bal") - F.col("bal_3m_ago")) / F.col("bal_3m_ago")),
        )
        .withColumn("bal_avg_3m", F.avg("total_dep_bal").over(w.rowsBetween(-2, 0)))
    )
    return out


def txn_counts(spark: SparkSession, period: str) -> DF:
    dep_types = ",".join("'%s'" % t for t in cfg.DEPOSIT_TXN_TYPES)
    wd_types = ",".join("'%s'" % t for t in cfg.WITHDRAWAL_TXN_TYPES)
    df = spark.sql(f"""
        SELECT t.cust_id,
               sum(CASE WHEN t.txn_type_cd IN ({dep_types}) THEN 1 ELSE 0 END) AS deposit_cnt,
               sum(CASE WHEN t.txn_type_cd IN ({wd_types}) THEN 1 ELSE 0 END) AS withdrawal_cnt,
               sum(CASE WHEN t.txn_type_cd IN ({dep_types}) THEN t.txn_amt ELSE 0 END) AS deposit_amt,
               sum(CASE WHEN t.txn_type_cd IN ({wd_types}) THEN abs(t.txn_amt) ELSE 0 END) AS withdrawal_amt
        FROM SYNTH_STAGE.stg_txn_enriched t
        JOIN SYNTH_CORE.core_account_dim a ON t.acct_id = a.acct_id
        WHERE t.txn_month = '{period}'
          AND a.product_family IN ('DDA', 'SAV', 'CD', 'MMDA')
          AND t.source_sys <> 'card_proc'
        GROUP BY t.cust_id
    """)
    return df


def flow_ratio(df: DF) -> DF:
    # net flow as share of balance, used by the deposit trend insight
    return df.withColumn(
        "net_flow_ratio",
        F.when(F.col("total_dep_bal") > 0,
               (F.col("deposit_amt") - F.col("withdrawal_amt")) / F.col("total_dep_bal")).otherwise(F.lit(None)),
    )


def outlier_caps(df: DF, cols, pct=0.999) -> DF:
    # cap at the 99.9th percentile, approxQuantile is close enough here
    for c in cols:
        if c not in df.columns:
            continue
        cap = df.approxQuantile(c, [pct], 0.001)
        if cap and cap[0] is not None:
            df = df.withColumn(c, F.when(F.col(c) > cap[0], F.lit(cap[0])).otherwise(F.col(c)))
            print("capped", c, "at", cap[0])
    return df


def checks(df: DF) -> None:
    neg = df.where(
        (F.col("dda_avg_bal") < 0) | (F.col("sav_avg_bal") < 0) | (F.col("cd_avg_bal") < 0)
    ).count()
    print("negative average balances:", neg)
    for c in KEEP:
        if c not in df.columns:
            raise ValueError("deposit features missing " + c)
    n_null = {}
    for c in ["bal_trend_3m", "deposit_cnt", "withdrawal_cnt"]:
        n_null[c] = df.where(F.col(c).isNull()).count()
    print("null counts", n_null)


@timed
def build(spark: SparkSession, run_date: str, period: str) -> DF:
    bal = monthly_balances(spark, period)
    piv = pivot_families(bal)
    piv = total_deposit_balance(piv)
    piv = three_month_trend(piv)
    piv.cache()
    print("pivot rows", piv.count())

    curr = piv.where(F.col("period") == period)
    cnts = txn_counts(spark, period)

    final = (
        curr.join(cnts, "cust_id", "left")
        .transform(flow_ratio)
    )
    # counts come back as bigint from the sum, table wants int
    final = to_int_counts(final, ["deposit_cnt", "withdrawal_cnt"])
    for fam in FAMILIES:
        c = fam.lower() + "_avg_bal"
        final = final.withColumn(c, F.round(F.coalesce(F.col(c), F.lit(0)), 2).cast("decimal(18,2)"))
    final = outlier_caps(final, ["deposit_cnt", "withdrawal_cnt"])
    piv.unpersist()
    return final


def write(spark: SparkSession, final: DF, run_date: str, period: str) -> None:
    out = final.select(*KEEP)

    # rerun safe: drop the partition first, then append
    spark.sql(f"ALTER TABLE {TBL} DROP IF EXISTS PARTITION (period='{period}')")
    out.write.format("parquet").mode("append").saveAsTable("SYNTH_FEATURES.ftr_deposit_monthly")

    data_mart_name = cfg.data_mart_name
    path = "/tables/" + str(data_mart_name) + "/DEPOSIT/FD_DEPOSIT_" + str(run_date) + "/" + str(period) + ".parquet"
    # Coalesce to reduce small files on HDFS write
    out.coalesce(10).write.mode("overwrite").partitionBy("period").parquet(path)
    print("wrote", path)
    invalidate_impala(TBL)


def segment_summary(spark: SparkSession, final: DF) -> None:
    final.createOrReplaceTempView("v_dep_final")
    spark.sql("""
        SELECT c.segment_cd,
               count(*) AS n,
               avg(f.dda_avg_bal) AS dda,
               avg(f.sav_avg_bal) AS sav,
               avg(f.cd_avg_bal) AS cd,
               avg(f.bal_trend_3m) AS trend
        FROM v_dep_final f
        JOIN SYNTH_CORE.core_customer_dim c ON f.cust_id = c.cust_id
        GROUP BY c.segment_cd
        ORDER BY n DESC
    """).show(10, False)


def declining_customers(final: DF, threshold=-0.30) -> DF:
    # customers whose deposit balance fell by more than 30% in three months
    return (
        final.where(F.col("bal_trend_3m") <= threshold)
        .select("cust_id", "total_dep_bal", "bal_3m_ago", "bal_trend_3m")
        .orderBy("bal_trend_3m")
    )


def family_mix(final: DF) -> DF:
    # share of each family in the total, for the portfolio deck
    out = final
    for fam in FAMILIES:
        c = fam.lower() + "_avg_bal"
        out = out.withColumn(
            fam.lower() + "_share",
            F.when(F.col("total_dep_bal") > 0, F.col(c) / F.col("total_dep_bal")).otherwise(F.lit(0.0)),
        )
    return out


def mix_drift(curr: DF, prior: DF) -> dict:
    # compares mean family shares between two periods, logged only
    res = {}
    for fam in FAMILIES:
        c = fam.lower() + "_share"
        a = curr.agg(F.avg(c)).first()[0] or 0.0
        b = prior.agg(F.avg(c)).first()[0] or 0.0
        res[fam] = round(a - b, 4)
    print("family mix drift", res)
    return res


def dormant_flags(spark: SparkSession, period: str) -> DF:
    # accounts with balance but no transactions in the month
    return spark.sql(f"""
        SELECT b.cust_id, count(*) AS dormant_acct_cnt
        FROM (SELECT DISTINCT cust_id, product_family FROM {cfg.CORE_DB}.core_monthly_balances
              WHERE period = '{period}' AND end_bal > 0) b
        LEFT ANTI JOIN (SELECT DISTINCT cust_id FROM {cfg.STAGE_DB}.stg_txn_enriched
                        WHERE txn_month = '{period}') t
          ON b.cust_id = t.cust_id
        GROUP BY b.cust_id
    """)


def daily_volatility(spark: SparkSession, period: str) -> DF:
    """Intra-month volatility of the deposit balance from the daily table.

    Args:
        spark (SparkSession): Active session.
        period (str): yyyymm.

    Returns:
        DataFrame: cust_id, bal_std, bal_cv, min_daily_bal, days_negative.
    """
    start = period[:4] + "-" + period[4:] + "-01"
    nxt_y, nxt_m = (int(period[:4]) + 1, 1) if period[4:] == "12" else (int(period[:4]), int(period[4:]) + 1)
    nxt = "%04d-%02d-01" % (nxt_y, nxt_m)
    daily = spark.sql(f"""
        SELECT cust_id, business_date, sum(ledger_bal) AS bal
        FROM {cfg.CORE_DB}.core_daily_balances
        WHERE business_date >= '{start}' AND business_date < '{nxt}'
          AND product_family IN ('DDA', 'SAV', 'CD')
        GROUP BY cust_id, business_date
    """)
    vol = daily.groupBy("cust_id").agg(
        F.stddev_pop("bal").alias("bal_std"),
        F.avg("bal").alias("bal_mean"),
        F.min("bal").alias("min_daily_bal"),
        F.sum(F.when(F.col("bal") < 0, 1).otherwise(0)).alias("days_negative"),
    )
    vol = vol.withColumn("bal_cv", F.when(F.col("bal_mean") > 0, F.col("bal_std") / F.col("bal_mean")))
    return vol.drop("bal_mean")


def large_deposit_events(spark: SparkSession, period: str, multiple: float = 5.0) -> DF:
    # deposits more than `multiple` times the customer's running average deposit size
    txn = spark.sql(f"""
        SELECT cust_id, txn_ts, txn_amt
        FROM {cfg.STAGE_DB}.stg_txn_enriched
        WHERE txn_month = '{period}'
          AND txn_type_cd IN ('CR', 'DEP', 'ACH_CR', 'XFER_IN')
          AND txn_amt > 0
    """)
    w = Window.partitionBy("cust_id").orderBy("txn_ts").rowsBetween(Window.unboundedPreceding, -1)
    ev = (
        txn.withColumn("avg_before", F.avg("txn_amt").over(w))
        .where(F.col("avg_before").isNotNull() & (F.col("txn_amt") > F.col("avg_before") * multiple))
        .groupBy("cust_id")
        .agg(F.count("*").alias("large_dep_cnt"), F.max("txn_amt").alias("large_dep_max"))
    )
    return ev


def cd_maturity_proxy(spark: SparkSession, period: str, term_months: int = 12) -> DF:
    # we do not get maturity dates, assume 12 month terms from open_dt
    me = period[:4] + "-" + period[4:] + "-28"
    return spark.sql(f"""
        SELECT cust_id,
               count(*) AS cd_cnt,
               sum(CASE WHEN months_between(to_date('{me}'), open_dt) % {term_months} >= {term_months - 2}
                        THEN 1 ELSE 0 END) AS cd_maturing_60d
        FROM {cfg.CORE_DB}.core_account_dim
        WHERE product_family = 'CD' AND is_open = 1
        GROUP BY cust_id
    """)


def balance_tier(col_name="total_dep_bal"):
    c = F.col(col_name)
    return (
        F.when(c.isNull() | (c <= 0), "T0_ZERO")
        .when(c < 1000, "T1_LT1K")
        .when(c < 10000, "T2_LT10K")
        .when(c < 100000, "T3_LT100K")
        .when(c < 1000000, "T4_LT1M")
        .otherwise("T5_1M_PLUS")
    )


def tier_migration(curr: DF, prior: DF) -> DF:
    # matrix of tier moves between two periods, debug only
    a = curr.select("cust_id", balance_tier().alias("tier_now"))
    b = prior.select("cust_id", balance_tier().alias("tier_prev"))
    return (
        a.join(b, "cust_id", "full_outer")
        .fillna("NEW", subset=["tier_prev"])
        .fillna("GONE", subset=["tier_now"])
        .groupBy("tier_prev")
        .pivot("tier_now")
        .count()
        .orderBy("tier_prev")
    )


def debug_extras(spark: SparkSession, final: DF, period: str) -> None:
    vol = daily_volatility(spark, period)
    big = large_deposit_events(spark, period)
    cds = cd_maturity_proxy(spark, period)
    ext = final.select("cust_id", "total_dep_bal").join(vol, "cust_id", "left").join(big, "cust_id", "left") \
        .join(cds, "cust_id", "left")
    ext.describe().show()
    ext.groupBy(balance_tier()).count().orderBy(1).show()
    # prior = spark.read.parquet(...)
    # tier_migration(final, prior).show(10, False)


# old pivot before the families were fixed in the stage load
# bal = spark.sql("select cust_id, product_family, avg_bal from SYNTH_CORE.core_monthly_balances where period = '" + period + "'")
# dda = bal.where("product_family = 'DDA'").select("cust_id", F.col("avg_bal").alias("dda_avg_bal"))
# sav = bal.where("product_family in ('SAV', 'MMDA')").groupBy("cust_id").agg(F.sum("avg_bal").alias("sav_avg_bal"))
# cd = bal.where("product_family = 'CD'").select("cust_id", F.col("avg_bal").alias("cd_avg_bal"))
# final = dda.join(sav, "cust_id", "full_outer").join(cd, "cust_id", "full_outer")


# dates = ["2025-03-30", "2025-04-27", "2025-05-25"]
# for d in dates:
#     main(spark, d)


def main(spark: SparkSession, run_date: str = None, period: str = None):
    run_date = run_date or cfg.run_date
    period = period or period_from_date(run_date)
    done = timer("deposit_features " + period)

    final = build(spark, run_date, period)
    final.cache()
    print(final.count())
    checks(final)
    checking_dataframe_values(final, TBL)
    segment_summary(spark, final)

    if cfg.DEBUG:
        declining_customers(final).show(20, False)
        family_mix(final).select([c for c in final.columns if c.endswith("_avg_bal")]).describe().show()
        dormant_flags(spark, period).show(5)
        debug_extras(spark, final, period)

    write(spark, final, run_date, period)
    final.unpersist()
    done()


def account_counts(spark: SparkSession) -> DF:
    # open deposit accounts per family, the pivot only has balances
    acct = spark.table(cfg.CORE_DB + ".core_account_dim").where(F.col("is_open") == 1)
    acct = acct.withColumn(
        "fam",
        F.when(F.col("product_family").isin("SAV", "MMDA"), "SAV").otherwise(F.col("product_family")),
    ).where(F.col("fam").isin(FAMILIES))
    return (
        acct.groupBy("cust_id")
        .pivot("fam", FAMILIES)
        .agg(F.countDistinct("acct_id"))
        .fillna(0)
        .select("cust_id", *[F.col(f).alias(f.lower() + "_acct_cnt") for f in FAMILIES])
    )


def rebuild_range(spark: SparkSession, run_dates=None, periods=None) -> list:
    # sequential rebuild, newest first; the trend for older months needs history that is already in core
    run_dates = run_dates or cfg.run_dates
    periods = periods or cfg.periods
    done = []
    for d, p in zip(run_dates, periods):
        print("eeeee rebuilding", d, p)
        try:
            main(spark, d, p)
            done.append(p)
        except Exception as e:
            # keep going, the on-call checks the log in the morning
            print("FAILED", d, p, e)
    print("rebuilt periods:", done)
    return done


def _usage():
    print("usage: deposit_features.py [run_date | --all]")
    print("  run_date  yyyy-mm-dd, default " + cfg.run_date)
    print("  --all     rebuild every run date in feature_config.run_dates")


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] in ("-h", "--help"):
        _usage()
        sys.exit(0)
    spark = generate_spark_instance(total_memory=100, total_vcpu=4, app_name="ftr_deposit_monthly")
    if len(sys.argv) > 1 and sys.argv[1] == "--all":
        rebuild_range(spark)
    else:
        rd = sys.argv[1] if len(sys.argv) > 1 else cfg.run_date
        main(spark, rd)
    spark.stop()
