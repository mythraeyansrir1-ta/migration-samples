import os, sys, time
import datetime
import argparse

from pyspark.sql import DataFrame as DF, SparkSession
from pyspark.sql import Window
import pyspark.sql.functions as F
from pyspark.sql.types import ShortType, FloatType

from sparkprofile.create_spark_instance import generate_spark_instance
from lakeio.io import write_hive_table_from_schema, invalidate_impala
from lakeio.get_schema import get_schema
from synthmart.features.feature_utils import (
    build_parquet_path,
    prior_periods,
    fill_nulls,
    ensure_columns,
    checking_dataframe_values,
    set_feature_conf,
)
from synthmart.features import feature_config as cfg
from synthmart.data_engineering.utils import *


# Creating variables
TARGET_TABLE = "SYNTH_FEATURES.ftr_credit_monthly"
AREA = cfg.AREA_CREDIT
BUREAU_LOOKBACK_DAYS = 120

OUTPUT_COLS = ["cust_id", "bureau_score", "utilization_pct", "dpd_max", "loan_bal", "card_bal", "credit_limit", "period"]

# product families that count as credit exposure
CREDIT_FAMILIES = ("LOAN", "MORT", "CARD")

# default limit when the card processor sends 0 (SM-412)
DEFAULT_CARD_LIMIT = 5000.00

# bureau scores below this are almost always test records from the vendor
BUREAU_TEST_SCORE = 100

# period_dates = {"202501": "2025-01-31", "202502": "2025-02-28", "202503": "2025-03-31"}


def month_bounds(period):
    y, m = int(period[:4]), int(period[4:])
    start = datetime.date(y, m, 1)
    if m == 12:
        nxt = datetime.date(y + 1, 1, 1)
    else:
        nxt = datetime.date(y, m + 1, 1)
    end = nxt - datetime.timedelta(days=1)
    return start.strftime("%Y-%m-%d"), end.strftime("%Y-%m-%d")


def last_business_date_in_month(spark: SparkSession, period: str) -> str:
    start, end = month_bounds(period)
    row = spark.sql(f"""
        SELECT max(cal_date) AS bd
        FROM SYNTH_STAGE.stg_business_calendar
        WHERE is_business_day = 1
          AND cal_date BETWEEN '{start}' AND '{end}'
    """).first()
    if row is None or row["bd"] is None:
        print("no business date found for", period, "using month end")
        return end
    return row["bd"].strftime("%Y-%m-%d")


def latest_bureau(spark: SparkSession, as_of: str) -> DF:
    # one bureau row per customer, newest score_dt within the lookback window
    lower = date_minus_days(as_of, BUREAU_LOOKBACK_DAYS)
    bureau = spark.sql(f"""
        WITH b AS (
            SELECT cust_id, bureau_score, score_dt, delinquency_cnt, utilization_pct, inquiries_6m, load_date,
                   row_number() OVER (PARTITION BY cust_id ORDER BY score_dt DESC, load_date DESC) AS rn
            FROM SYNTH_RAW.raw_credit_bureau
            WHERE score_dt BETWEEN '{lower}' AND '{as_of}'
              AND bureau_score IS NOT NULL
        )
        SELECT cust_id,
               CAST(bureau_score AS SMALLINT) AS bureau_score,
               score_dt,
               delinquency_cnt,
               utilization_pct AS bureau_util_pct,
               inquiries_6m
        FROM b
        WHERE rn = 1
    """)
    return bureau


def clean_bureau(bureau: DF) -> DF:
    # out of range scores are nulled, not dropped, so the customer still gets a row
    cleaned = (
        bureau.withColumn(
            "bureau_score",
            F.when(
                (F.col("bureau_score") < cfg.MIN_BUREAU_SCORE) | (F.col("bureau_score") > cfg.MAX_BUREAU_SCORE),
                F.lit(None),
            ).otherwise(F.col("bureau_score")).cast(ShortType()),
        )
        .withColumn(
            "bureau_util_pct",
            F.when(F.col("bureau_util_pct") > cfg.UTIL_CAP, F.lit(None)).otherwise(F.col("bureau_util_pct")),
        )
        .withColumn("inquiries_6m", F.coalesce(F.col("inquiries_6m"), F.lit(0)))
    )
    return cleaned


def bureau_quality(bureau: DF) -> dict:
    # quick profile that goes in the job log
    stats = bureau.agg(
        F.count("*").alias("n"),
        F.sum(F.when(F.col("bureau_score").isNull(), 1).otherwise(0)).alias("null_score"),
        F.sum(F.when(F.col("bureau_score") < BUREAU_TEST_SCORE, 1).otherwise(0)).alias("test_score"),
        F.avg("bureau_score").alias("avg_score"),
        F.max("score_dt").alias("max_score_dt"),
    ).collect()[0]
    out = stats.asDict()
    print("bureau quality:", out)
    if out["n"] and out["null_score"] / float(out["n"]) > 0.25:
        print("WARNING: more than 25% of bureau scores are null")
    return out


def loan_positions(spark: SparkSession, business_date: str) -> DF:
    loans = spark.table("SYNTH_STAGE.stg_loan_position").where(F.col("business_date") == business_date)
    loans.createOrReplaceTempView("v_loan_pos")
    agg = spark.sql("""
        SELECT cust_id,
               sum(principal_bal) AS loan_bal,
               max(days_past_due) AS dpd_max,
               count(DISTINCT acct_id) AS loan_cnt,
               avg(rate_pct) AS avg_rate_pct,
               sum(CASE WHEN days_past_due >= 30 THEN principal_bal ELSE 0 END) AS dpd30_bal
        FROM v_loan_pos
        WHERE principal_bal IS NOT NULL
        GROUP BY cust_id
    """)
    return agg


def card_positions(spark: SparkSession, business_date: str) -> DF:
    cards = (
        spark.table("SYNTH_STAGE.stg_card_position")
        .where(F.col("business_date") == business_date)
        .withColumn(
            "credit_limit",
            F.when((F.col("credit_limit").isNull()) | (F.col("credit_limit") <= 0), F.lit(DEFAULT_CARD_LIMIT))
            .otherwise(F.col("credit_limit")),
        )
    )
    cards.createOrReplaceTempView("v_card_pos")
    agg = spark.sql(
        "SELECT cust_id, "
        "sum(card_bal) AS card_bal, "
        "sum(credit_limit) AS credit_limit, "
        "CAST(sum(card_bal) / sum(credit_limit) AS FLOAT) AS card_util_pct, "
        "count(*) AS card_cnt "
        "FROM v_card_pos "
        "WHERE business_date = '" + business_date + "' "
        "GROUP BY cust_id"
    )
    return agg


def credit_customers(spark: SparkSession) -> DF:
    # active customers holding at least one credit product
    fam_list = ",".join("'" + f + "'" for f in CREDIT_FAMILIES)
    cust = spark.sql(
        """
        SELECT DISTINCT c.cust_id, c.segment_cd
        FROM SYNTH_CORE.core_customer_dim c
        JOIN SYNTH_CORE.core_account_dim a ON c.cust_id = a.cust_id
        WHERE c.is_active = 1
          AND a.is_open = 1
          AND a.product_family IN (%s)
        """ % fam_list
    )
    return cust


def dpd_bucket_expr(col_name="dpd_max"):
    # 0, 1-29, 30-59, 60-89, 90-119, 120+
    b = cfg.DPD_BUCKETS
    expr = F.when(F.col(col_name).isNull() | (F.col(col_name) <= b[0]), F.lit("CURRENT"))
    for lo, hi in zip(b[:-1], b[1:]):
        expr = expr.when(F.col(col_name) < hi, F.lit("DPD_%s_%s" % (lo, hi)))
    return expr.otherwise(F.lit("DPD_%s_PLUS" % b[-1]))


def blend_utilization(df: DF) -> DF:
    # card utilization from our own positions wins, bureau is only used when we have no card
    return df.withColumn(
        "utilization_pct",
        F.when(F.col("card_util_pct").isNotNull(), F.col("card_util_pct"))
        .otherwise(F.col("bureau_util_pct"))
        .cast(FloatType()),
    )


def build_credit_features(spark: SparkSession, run_date: str, period: str) -> DF:
    bd = last_business_date_in_month(spark, period)
    print("credit features for", period, "using business date", bd)

    bureau = clean_bureau(latest_bureau(spark, bd))
    bureau.cache()
    bureau_quality(bureau)

    loans = loan_positions(spark, bd)
    cards = card_positions(spark, bd)
    custs = credit_customers(spark)

    df = (
        custs.join(bureau, "cust_id", "left")
        .join(loans, "cust_id", "left")
        .join(cards, "cust_id", "left")
    )
    df = blend_utilization(df)
    df = df.withColumn("dpd_bucket", dpd_bucket_expr())

    # print(df.count())
    # df.groupBy("dpd_bucket").count().show()

    final = (
        df.withColumn("dpd_max", F.coalesce(F.col("dpd_max"), F.lit(0)).cast("smallint"))
        .withColumn("loan_bal", F.coalesce(F.col("loan_bal"), F.lit(0)).cast("decimal(18,2)"))
        .withColumn("card_bal", F.coalesce(F.col("card_bal"), F.lit(0)).cast("decimal(18,2)"))
        .withColumn("credit_limit", F.coalesce(F.col("credit_limit"), F.lit(0)).cast("decimal(18,2)"))
        .withColumn("period", F.lit(period))
    )
    return final


def high_util_report(final: DF) -> None:
    # how many customers are over the high utilization threshold, by segment
    rep = (
        final.where(F.col("utilization_pct") >= cfg.HIGH_UTIL_PCT)
        .groupBy("segment_cd")
        .agg(F.count("*").alias("high_util_cust"), F.avg("bureau_score").alias("avg_score"))
        .orderBy(F.desc("high_util_cust"))
    )
    rep.show(20, False)


def compare_to_prior(spark: SparkSession, final: DF, period: str) -> None:
    # month over month row count and exposure check against what is already in the table
    prior = prior_periods(period, 2)[1]
    prev = spark.sql(f"""
        SELECT count(*) AS n, sum(loan_bal + card_bal) AS exposure
        FROM SYNTH_FEATURES.ftr_credit_monthly
        WHERE period = '{prior}'
    """).first()
    cur = final.agg(F.count("*").alias("n"), F.sum(F.col("loan_bal") + F.col("card_bal")).alias("exposure")).first()
    if prev is None or not prev["n"]:
        print("no prior period", prior, "to compare against")
        return
    chg = (cur["n"] - prev["n"]) / float(prev["n"])
    print("row count change vs %s: %.2f%%" % (prior, chg * 100))
    if abs(chg) > 0.15:
        print("WARNING: credit row count moved more than 15%")


def check_columns(final: DF) -> None:
    schema = get_schema(TARGET_TABLE)
    for field in schema.fields:
        if field.name not in final.columns:
            print("missing column", field.name)
    for c in OUTPUT_COLS:
        if c in final.columns and dict(final.dtypes)[c] == "null":
            print("column", c, "is all null type")


def write_outputs(spark: SparkSession, final: DF, run_date: str, period: str) -> str:
    out = final.select(*OUTPUT_COLS)
    out = ensure_columns(out, OUTPUT_COLS)

    write_hive_table_from_schema(spark, out, TARGET_TABLE, mode="overwrite")

    path = build_parquet_path(cfg.data_mart_name, AREA, run_date, period)
    print("writing", path)
    # Coalesce to reduce small files on HDFS write
    out.coalesce(10).write.mode("overwrite").partitionBy("period").parquet(path)
    invalidate_impala(TARGET_TABLE)
    return path


def main(spark: SparkSession, run_date: str = None, period: str = None):
    run_date = run_date or cfg.run_date
    period = period or period_from_date(run_date)
    set_feature_conf(spark)
    t0 = time.time()

    final = build_credit_features(spark, run_date, period)
    final = fill_nulls(final, skip=("cust_id", "period", "bureau_score", "utilization_pct"))
    final.cache()
    print(final.count())

    checking_dataframe_values(final, TARGET_TABLE)
    check_columns(final)
    high_util_report(final)
    compare_to_prior(spark, final, period)

    path = write_outputs(spark, final, run_date, period)
    final.unpersist()
    print("credit features done in %.1fs -> %s" % (time.time() - t0, path))
    return path


# for d, p in zip(cfg.run_dates, cfg.periods):
#     main(spark, d, p)


def _bureau_inquiry_flags(bureau: DF) -> DF:
    # not used yet, risk asked for this for the next model refresh
    return (
        bureau.withColumn("inq_flag", F.when(F.col("inquiries_6m") >= 3, 1).otherwise(0))
        .withColumn("delinq_flag", F.when(F.col("delinquency_cnt") > 0, 1).otherwise(0))
    )


def _exposure_by_family(spark: SparkSession, business_date: str) -> DF:
    # used by the credit exposure insight before it moved to insights/, kept for the backfill notebook
    return spark.sql(f"""
        SELECT a.cust_id, a.product_family,
               sum(coalesce(l.principal_bal, 0)) + sum(coalesce(c.card_bal, 0)) AS exposure
        FROM {cfg.CORE_DB}.core_account_dim a
        LEFT JOIN {cfg.STAGE_DB}.stg_loan_position l
               ON a.acct_id = l.acct_id AND l.business_date = '{business_date}'
        LEFT JOIN {cfg.STAGE_DB}.stg_card_position c
               ON a.acct_id = c.acct_id AND c.business_date = '{business_date}'
        WHERE a.product_family IN ('LOAN', 'MORT', 'CARD')
        GROUP BY a.cust_id, a.product_family
    """)


def score_band(score):
    # python version of the band logic, the risk team uses the same cut points in their excel
    if score is None:
        return "NO_SCORE"
    if score < 580:
        return "POOR"
    if score < 670:
        return "FAIR"
    if score < 740:
        return "GOOD"
    if score < 800:
        return "VERY_GOOD"
    return "EXCEPTIONAL"


def score_band_expr(col_name="bureau_score"):
    c = F.col(col_name)
    return (
        F.when(c.isNull(), "NO_SCORE")
        .when(c < 580, "POOR")
        .when(c < 670, "FAIR")
        .when(c < 740, "GOOD")
        .when(c < 800, "VERY_GOOD")
        .otherwise("EXCEPTIONAL")
    )


def score_distribution(final: DF) -> DF:
    # percentiles by segment, logged for the model validation pack
    dist = (
        final.where(F.col("bureau_score").isNotNull())
        .groupBy("segment_cd")
        .agg(
            F.expr("percentile_approx(bureau_score, 0.10)").alias("p10"),
            F.expr("percentile_approx(bureau_score, 0.25)").alias("p25"),
            F.expr("percentile_approx(bureau_score, 0.50)").alias("p50"),
            F.expr("percentile_approx(bureau_score, 0.75)").alias("p75"),
            F.expr("percentile_approx(bureau_score, 0.90)").alias("p90"),
            F.count("*").alias("n"),
        )
    )
    return dist


def band_mix(final: DF) -> DF:
    w = Window.partitionBy("segment_cd")
    return (
        final.withColumn("score_band", score_band_expr())
        .groupBy("segment_cd", "score_band")
        .agg(F.count("*").alias("cust_cnt"))
        .withColumn("band_share", F.col("cust_cnt") / F.sum("cust_cnt").over(w))
        .orderBy("segment_cd", "score_band")
    )


def credit_deltas(curr: DF, prior: DF) -> DF:
    """Month over month change in the credit features.

    Args:
        curr (DataFrame): Current period features.
        prior (DataFrame): Prior period features (same columns).

    Returns:
        DataFrame: cust_id plus *_chg columns.
    """
    p = prior.select(
        "cust_id",
        F.col("bureau_score").alias("bureau_score_prev"),
        F.col("utilization_pct").alias("utilization_pct_prev"),
        F.col("loan_bal").alias("loan_bal_prev"),
        F.col("card_bal").alias("card_bal_prev"),
    )
    d = curr.join(p, "cust_id", "left")
    d = (
        d.withColumn("bureau_score_chg", F.col("bureau_score") - F.col("bureau_score_prev"))
        .withColumn("utilization_chg", F.col("utilization_pct") - F.col("utilization_pct_prev"))
        .withColumn("loan_bal_chg", F.col("loan_bal") - F.coalesce(F.col("loan_bal_prev"), F.lit(0)))
        .withColumn("card_bal_chg", F.col("card_bal") - F.coalesce(F.col("card_bal_prev"), F.lit(0)))
        .withColumn("new_to_credit", F.when(F.col("loan_bal_prev").isNull() & F.col("card_bal_prev").isNull(), 1)
                    .otherwise(0))
    )
    return d.select("cust_id", "bureau_score_chg", "utilization_chg", "loan_bal_chg", "card_bal_chg", "new_to_credit")


def read_prior_parquet(spark: SparkSession, run_dates, periods, idx):
    # the prior period's parquet, used for deltas when the hive table was rebuilt
    if idx + 1 >= len(run_dates):
        return None
    path = build_parquet_path(cfg.data_mart_name, AREA, run_dates[idx + 1], periods[idx + 1])
    try:
        return spark.read.parquet(path)
    except Exception as e:
        print("could not read prior parquet", path, e)
        return None


def summarize_deltas(deltas: DF) -> None:
    s = deltas.agg(
        F.avg("bureau_score_chg").alias("avg_score_chg"),
        F.avg("utilization_chg").alias("avg_util_chg"),
        F.sum("new_to_credit").alias("new_to_credit"),
        F.sum(F.when(F.col("bureau_score_chg") <= -50, 1).otherwise(0)).alias("score_drop_50"),
    )
    s.show(1, False)


def _old_dpd_flags(df: DF) -> DF:
    # replaced by dpd_bucket_expr, still referenced by the 2024 validation notebook
    # df = df.withColumn("dpd30", F.when(F.col("dpd_max") >= 30, 1).otherwise(0))
    # df = df.withColumn("dpd60", F.when(F.col("dpd_max") >= 60, 1).otherwise(0))
    # df = df.withColumn("dpd90", F.when(F.col("dpd_max") >= 90, 1).otherwise(0))
    for d in (30, 60, 90):
        df = df.withColumn("dpd" + str(d), F.when(F.col("dpd_max") >= d, 1).otherwise(0))
    return df


def run_history(spark: SparkSession, run_dates=None, periods=None):
    # rebuilds every configured period, newest first, and logs deltas
    run_dates = run_dates or cfg.run_dates
    periods = periods or cfg.periods
    for i, (d, p) in enumerate(zip(run_dates, periods)):
        print("eeeee", i, d, p)
        main(spark, d, p)
        prior = read_prior_parquet(spark, run_dates, periods, i)
        if prior is None:
            continue
        curr = spark.read.parquet(build_parquet_path(cfg.data_mart_name, AREA, d, p))
        summarize_deltas(credit_deltas(curr, prior))


def parse_args(argv=None):
    p = argparse.ArgumentParser(description="Build SYNTH_FEATURES.ftr_credit_monthly")
    p.add_argument("--run-date", default=cfg.run_date, help="run date yyyy-mm-dd")
    p.add_argument("--period", default=None, help="period yyyymm, defaults from run date")
    p.add_argument("--all-dates", action="store_true", help="rebuild every run date in feature_config")
    return p.parse_args(argv)


if __name__ == "__main__":
    args = parse_args()
    spark = generate_spark_instance(total_memory=120, total_vcpu=4, app_name="ftr_credit_monthly")
    if args.all_dates:
        for d, p in zip(cfg.run_dates, cfg.periods):
            main(spark, d, p)
    else:
        main(spark, args.run_date, args.period)
    spark.stop()
