"""Monthly feature builders: CORE/STAGE -> SYNTH_FEATURES plus the parquet areas under /tables/SYNTH_MART.

One module for the five builders that used to live in their own files (credit, deposit,
revenue, txn behavior, digital engagement) plus the old feature_config / feature_utils.
customer_360 imports the helpers and the config values from here.

    python feature_builders.py --job credit --run-date 2025-07-27
    python feature_builders.py --job all --all-dates
"""
import os, copy, time
import sys
import datetime
import argparse

from pyspark.sql import DataFrame as DF, SparkSession
from pyspark.sql import Window
import pyspark.sql.functions as F
from pyspark.sql.types import DecimalType, DoubleType, StringType, ShortType, FloatType, IntegerType

from sparkprofile import generate_spark_instance
from lakeio import write_hive_table_from_schema, write_table_from_schema, invalidate_impala
from lakeio import get_schema
from synthmart.data_engineering.utils import (
    period_from_date,
    month_end_list,
    date_minus_days,
    timed,
)
import pyspark.sql.functions as F


###########################################################################
# config (was feature_config.py)
###########################################################################
# Creating variables
data_mart_name = "SYNTH_MART"
run_date = os.getenv("SYNTH_RUN_DATE", "2025-07-27")
period = os.getenv("SYNTH_PERIOD", "202507")

FEATURE_DB = "SYNTH_FEATURES"
CORE_DB = "SYNTH_CORE"
STAGE_DB = "SYNTH_STAGE"
RAW_DB = "SYNTH_RAW"

# parquet areas under /tables/<data_mart_name>/
AREA_CREDIT = "CREDIT"
AREA_DEPOSIT = "DEPOSIT"
AREA_REVENUE = "REVENUE"
AREA_C360 = "C360"
AREA_TXN = "TXN"

AREAS = [AREA_CREDIT, AREA_DEPOSIT, AREA_REVENUE, AREA_C360, AREA_TXN]

# month-end run dates (last Sunday) for the rebuild
run_dates = [
    "2025-07-27",
    "2025-06-29",
    "2025-05-25",
    "2025-04-27",
]
periods = ["202507", "202506", "202505", "202504"]

# old run dates, from the 2024 backfill
# run_dates = ["2024-12-29", "2025-01-26", "2025-02-23", "2025-03-30"]
# periods = ["202412", "202501", "202502", "202503"]

# credit thresholds
MIN_BUREAU_SCORE = 300
MAX_BUREAU_SCORE = 850
DPD_BUCKETS = [0, 30, 60, 90, 120]
HIGH_UTIL_PCT = 0.80
UTIL_CAP = 1.5          # anything above this is a bad feed row

# deposit thresholds
PRODUCT_FAMILIES_DEPOSIT = ["DDA", "SAV", "CD"]
TREND_MONTHS = 3
DEPOSIT_TXN_TYPES = ["CR", "DEP", "ACH_CR", "XFER_IN"]
WITHDRAWAL_TXN_TYPES = ["DR", "WD", "POS", "ATM", "ACH_DR"]
MIN_AVG_BAL = 0.01

# revenue
REV_WINDOW_SHORT = 3
REV_WINDOW_LONG = 12
REV_RANK_PARTITION = "segment_cd"

# txn behavior
TXN_LOOKBACK_MONTHS = 3
MAX_TXN_AMT_CAP = 5000000.00

# digital engagement bands (login days per month)
ENGAGEMENT_BANDS = [
    (0, 0, "NONE"),
    (1, 3, "LOW"),
    (4, 11, "MEDIUM"),
    (12, 31, "HIGH"),
]
DIGITAL_CHANNELS = ["MOB", "WEB"]

# customer 360
C360_SEGMENTS = ["COMM", "CONS", "WLTH", "UNK"]
NULL_FILL_NUMERIC = 0
NULL_FILL_STRING = "UNK"

# number of output files per period partition
OUTPUT_FILES = 10

DEBUG = os.getenv("SYNTH_DEBUG", "0") == "1"


###########################################################################
# shared helpers (was feature_utils.py) - copied out of the old notebooks
###########################################################################
def build_parquet_path(data_mart_name, area, run_date, period):
    """Builds the HDFS parquet location for a feature area.

    Args:
        data_mart_name (str): Data mart name, normally SYNTH_MART.
        area (str): Area folder such as CREDIT or C360.
        run_date (str): Run date yyyy-mm-dd.
        period (str): Period yyyymm.

    Returns:
        str: e.g. /tables/SYNTH_MART/CREDIT/FD_CREDIT_2025-07-27/202507.parquet
    """
    path = "/tables/" + str(data_mart_name) + "/" + str(area) + "/FD_" + str(area) + "_" + str(run_date) + "/" + str(period) + ".parquet"
    return path


def prior_periods(period, n):
    # newest first, includes the given period
    y, m = int(period[:4]), int(period[4:6])
    out = []
    for _ in range(n):
        out.append("%04d%02d" % (y, m))
        m -= 1
        if m == 0:
            y, m = y - 1, 12
    return out


def period_in_list_sql(periods):
    return "(" + ",".join("'" + p + "'" for p in periods) + ")"


def month_range(period):
    # [first day of month, first day of next month)
    y, m = int(period[:4]), int(period[4:])
    start = "%04d-%02d-01" % (y, m)
    ny, nm = (y + 1, 1) if m == 12 else (y, m + 1)
    return start, "%04d-%02d-01" % (ny, nm)


# def set_feature_conf(spark: SparkSession):
#     # feature jobs shuffle a lot less than the stage loads
#     spark.conf.set("spark.sql.shuffle.partitions", "400")


def slope_over_window(df: DF, col_name: str, months: int, key: str = "cust_id", order_col: str = "period") -> DF:
    """Least-squares slope of col_name against a month index over the last `months` rows."""
    w_idx = Window.partitionBy(key).orderBy(order_col)
    w = Window.partitionBy(key).orderBy(order_col).rowsBetween(-(months - 1), 0)
    df = df.withColumn("_t", F.row_number().over(w_idx).cast(DoubleType()))
    df = (
        df.withColumn("_n", F.count(F.col(col_name)).over(w))
        .withColumn("_sx", F.sum("_t").over(w))
        .withColumn("_sy", F.sum(F.col(col_name)).over(w))
        .withColumn("_sxy", F.sum(F.col("_t") * F.col(col_name)).over(w))
        .withColumn("_sxx", F.sum(F.col("_t") * F.col("_t")).over(w))
    )
    denom = F.col("_n") * F.col("_sxx") - F.col("_sx") * F.col("_sx")
    df = df.withColumn(
        col_name + "_slope",
        F.when(denom == 0, F.lit(0.0)).otherwise((F.col("_n") * F.col("_sxy") - F.col("_sx") * F.col("_sy")) / denom),
    )
    return df.drop("_t", "_n", "_sx", "_sy", "_sxy", "_sxx")


def fill_nulls(df: DF, num_fill=NULL_FILL_NUMERIC, str_fill=NULL_FILL_STRING, skip=("cust_id", "period")) -> DF:
    # Filling nulls by type, keys are left alone
    fills = {}
    for c, t in df.dtypes:
        if c in skip:
            continue
        if t.startswith("decimal") or t in ("int", "bigint", "smallint", "tinyint", "double", "float"):
            fills[c] = num_fill
        elif t == "string":
            fills[c] = str_fill
        elif isinstance(df.schema[c].dataType, DecimalType):
            # never hit, kept from the old version
            fills[c] = 0
    print("fill_nulls ->", len(fills), "columns")
    return df.fillna(fills)


def ensure_columns(df: DF, cols, default=None) -> DF:
    # adds any expected column that is missing so the schema writer does not fail
    for c in cols:
        if c not in df.columns:
            df = df.withColumn(c, F.lit(default))
    return df


def union_all(dfs):
    # older spark versions did not have unionByName(allowMissingColumns)
    out = None
    for d in dfs:
        out = d if out is None else out.unionByName(d)
    return out


def checking_dataframe_values(df: DF, tbl_nm: str) -> None:
    # Grabbing one row to check if any values exist
    row = df.take(1)
    assert len(row) > 0, "no rows for " + tbl_nm
    print(tbl_nm, "ok")


def dedup_latest(df: DF, key: str, order_col: str) -> DF:
    w = Window.partitionBy(key).orderBy(F.col(order_col).desc())
    return df.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")


def to_int_counts(df: DF, cols) -> DF:
    for c in cols:
        df = df.withColumn(c, F.coalesce(F.col(c), F.lit(0)).cast("int"))
    return df


def timer(label):
    t0 = time.time()

    def done():
        print("%s finished in %.1fs" % (label, time.time() - t0))
    return done


def write_area_parquet(df: DF, area: str, run_date: str, period: str) -> str:
    # every builder writes its parquet area the same way, the c360 job reads them back
    path = build_parquet_path(data_mart_name, area, run_date, period)
    print("writing", path)
    # Coalesce to reduce small files on HDFS write
    df.coalesce(OUTPUT_FILES).write.mode("overwrite").partitionBy("period").parquet(path)
    return path


###########################################################################
# CREDIT -> SYNTH_FEATURES.ftr_credit_monthly, parquet area CREDIT
###########################################################################
CREDIT_TABLE = "SYNTH_FEATURES.ftr_credit_monthly"
BUREAU_LOOKBACK_DAYS = 120

CREDIT_COLS = ["cust_id", "bureau_score", "utilization_pct", "dpd_max", "loan_bal", "card_bal", "credit_limit", "period"]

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
                (F.col("bureau_score") < MIN_BUREAU_SCORE) | (F.col("bureau_score") > MAX_BUREAU_SCORE),
                F.lit(None),
            ).otherwise(F.col("bureau_score")),
        )
        .withColumn(
            "bureau_util_pct",
            F.when(F.col("bureau_util_pct") > UTIL_CAP, F.lit(None)).otherwise(F.col("bureau_util_pct")),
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
    loans = spark.table(STAGE_DB + ".stg_loan_position").where(F.col("business_date") == business_date)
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
        spark.table(STAGE_DB + ".stg_card_position")
        .where(F.col("business_date") == business_date)
        .withColumn(
            "credit_limit",
            F.when((F.col("credit_limit").isNull()) | (F.col("credit_limit") <= 0), F.lit(DEFAULT_CARD_LIMIT))
            .otherwise(F.col("credit_limit")),
        )
    )
    agg = (
        cards.groupBy("cust_id")
        .agg(F.sum("card_bal").alias("card_bal"),
             F.sum("credit_limit").alias("credit_limit"),
             F.count("*").alias("card_cnt"))
        .withColumn("card_util_pct", F.col("card_bal") / F.col("credit_limit"))
    )
    return agg


def credit_customers(spark: SparkSession) -> DF:
    # active customers holding at least one credit product
    fam_list = ",".join("'" + f + "'" for f in CREDIT_FAMILIES)
    cust = spark.sql(
        """
        SELECT DISTINCT c.cust_id, c.segment_cd
        FROM %s.core_customer_dim c
        JOIN %s.core_account_dim a ON c.cust_id = a.cust_id
        WHERE c.is_active = 1
          AND a.is_open = 1
          AND a.product_family IN (%s)
        """ % (CORE_DB, CORE_DB, fam_list)
    )
    return cust


def dpd_bucket_expr(col_name="dpd_max"):
    # 0, 1-29, 30-59, 60-89, 90-119, 120+
    b = DPD_BUCKETS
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
    # bureau.cache()     # small enough, the cache made the plan slower on the 2025 cluster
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
        df.withColumn("dpd_max", F.coalesce(F.col("dpd_max"), F.lit(0)))
        .withColumn("loan_bal", F.coalesce(F.col("loan_bal"), F.lit(0)).cast("decimal(18,2)"))
        .withColumn("card_bal", F.coalesce(F.col("card_bal"), F.lit(0)).cast("decimal(18,2)"))
        .withColumn("credit_limit", F.coalesce(F.col("credit_limit"), F.lit(0)).cast("decimal(18,2)"))
        .withColumn("period", F.lit(period))
    )
    return final


def high_util_report(final: DF) -> None:
    # how many customers are over the high utilization threshold, by segment
    rep = (
        final.where(F.col("utilization_pct") >= HIGH_UTIL_PCT)
        .groupBy("segment_cd")
        .agg(F.count("*").alias("high_util_cust"), F.avg("bureau_score").alias("avg_score"))
        .orderBy(F.desc("high_util_cust"))
    )
    rep.show(20, False)


def credit_compare_to_prior(spark: SparkSession, final: DF, period: str) -> None:
    # month over month row count check against what is already in the table
    prior = prior_periods(period, 2)[1]
    prev = (spark.table(CREDIT_TABLE).where(F.col("period") == prior)
            .agg(F.count("*").alias("n"), F.sum(F.col("loan_bal") + F.col("card_bal")).alias("exposure")).first())
    cur = final.agg(F.count("*").alias("n"), F.sum(F.col("loan_bal") + F.col("card_bal")).alias("exposure")).first()
    if prev is None or not prev["n"]:
        print("no prior period", prior, "to compare against")
        return
    chg = (cur["n"] - prev["n"]) / float(prev["n"])
    print("row count change vs %s: %.2f%%" % (prior, chg * 100))
    if abs(chg) > 0.15:
        print("WARNING: credit row count moved more than 15%")


def credit_check_columns(final: DF) -> None:
    schema = get_schema(CREDIT_TABLE)
    for field in schema.fields:
        if field.name not in final.columns:
            print("missing column", field.name)


def score_band_expr(col_name="bureau_score"):
    # same cut points the risk team uses in their excel
    c = F.col(col_name)
    return (
        F.when(c.isNull(), "NO_SCORE")
        .when(c < 580, "POOR")
        .when(c < 670, "FAIR")
        .when(c < 740, "GOOD")
        .when(c < 800, "VERY_GOOD")
        .otherwise("EXCEPTIONAL")
    )


def band_mix(final: DF) -> DF:
    w = Window.partitionBy("segment_cd")
    return (
        final.withColumn("score_band", score_band_expr())
        .groupBy("segment_cd", "score_band")
        .agg(F.count("*").alias("cust_cnt"))
        .withColumn("band_share", F.col("cust_cnt") / F.sum("cust_cnt").over(w))
        .orderBy("segment_cd", "score_band")
    )


def run_credit(spark: SparkSession, run_date: str, period: str) -> str:
    t0 = time.time()
    final = build_credit_features(spark, run_date, period)
    final = fill_nulls(final, skip=("cust_id", "period", "bureau_score", "utilization_pct"))
    final.cache()
    print(final.count())

    checking_dataframe_values(final, CREDIT_TABLE)
    credit_check_columns(final)
    high_util_report(final)
    credit_compare_to_prior(spark, final, period)
    if DEBUG:
        band_mix(final).show(40, False)

    out = ensure_columns(final.select(*CREDIT_COLS), CREDIT_COLS)
    write_hive_table_from_schema(spark, out, CREDIT_TABLE, mode="overwrite")
    path = write_area_parquet(out, AREA_CREDIT, run_date, period)
    invalidate_impala(CREDIT_TABLE)
    final.unpersist()
    print("credit features done in %.1fs -> %s" % (time.time() - t0, path))
    return path


###########################################################################
# DEPOSIT -> SYNTH_FEATURES.ftr_deposit_monthly, parquet area DEPOSIT
###########################################################################
DEPOSIT_TABLE = "SYNTH_FEATURES.ftr_deposit_monthly"
FAMILIES = PRODUCT_FAMILIES_DEPOSIT
LOOKBACK = TREND_MONTHS + 1          # one extra month so the first lag is not null

DEPOSIT_KEEP = ["cust_id", "dda_avg_bal", "sav_avg_bal", "cd_avg_bal", "bal_trend_3m", "deposit_cnt",
                "withdrawal_cnt", "period"]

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
        "FROM " + CORE_DB + ".core_monthly_balances "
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
    total = None
    for fam in FAMILIES:
        expr = F.coalesce(F.col(fam.lower() + "_avg_bal"), F.lit(0))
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
    lagged = F.lag("total_dep_bal", TREND_MONTHS).over(w)
    out = (
        piv.withColumn("bal_3m_ago", lagged)
        .withColumn(
            "bal_trend_3m",
            F.when(F.col("bal_3m_ago").isNull() | (F.col("bal_3m_ago") <= MIN_AVG_BAL), F.lit(None))
            .otherwise((F.col("total_dep_bal") - F.col("bal_3m_ago")) / F.col("bal_3m_ago")),
        )
        .withColumn("bal_avg_3m", F.avg("total_dep_bal").over(w.rowsBetween(-2, 0)))
    )
    return out


def deposit_txn_counts(spark: SparkSession, period: str) -> DF:
    dep_types = ",".join("'%s'" % t for t in DEPOSIT_TXN_TYPES)
    wd_types = ",".join("'%s'" % t for t in WITHDRAWAL_TXN_TYPES)
    df = spark.sql(f"""
        SELECT t.cust_id,
               sum(CASE WHEN t.txn_type_cd IN ({dep_types}) THEN 1 ELSE 0 END) AS deposit_cnt,
               sum(CASE WHEN t.txn_type_cd IN ({wd_types}) THEN 1 ELSE 0 END) AS withdrawal_cnt,
               sum(CASE WHEN t.txn_type_cd IN ({dep_types}) THEN t.txn_amt ELSE 0 END) AS deposit_amt,
               sum(CASE WHEN t.txn_type_cd IN ({wd_types}) THEN abs(t.txn_amt) ELSE 0 END) AS withdrawal_amt
        FROM {STAGE_DB}.stg_txn_enriched t
        JOIN {CORE_DB}.core_account_dim a ON t.acct_id = a.acct_id
        WHERE t.txn_month = '{period}'
          AND a.product_family IN ('DDA', 'SAV', 'CD', 'MMDA')
          AND t.source_sys != 'card_proc'
        GROUP BY t.cust_id
    """)
    return df


def flow_ratio(df: DF) -> DF:
    # net flow as share of balance, the deposit trend screen in IQ wanted it
    return df.withColumn(
        "net_flow_ratio",
        F.when(F.col("total_dep_bal") > 0,
               (F.col("deposit_amt") - F.col("withdrawal_amt")) / F.col("total_dep_bal")).otherwise(F.lit(None)),
    )


def outlier_caps(df: DF, cols, pct=0.999) -> DF:
    # cap at the 99.9th percentile, approxQuantile is close enough here
    for c in cols:
        cap = df.approxQuantile(c, [pct], 0.001)
        if cap and cap[0] is not None:
            df = df.withColumn(c, F.when(F.col(c) > cap[0], F.lit(cap[0])).otherwise(F.col(c)))
            print("capped", c, "at", cap[0])
    return df


def deposit_checks(df: DF) -> None:
    neg = df.where(
        (F.col("dda_avg_bal") < 0) | (F.col("sav_avg_bal") < 0) | (F.col("cd_avg_bal") < 0)
    ).count()
    print("negative average balances:", neg)
    missing = [c for c in DEPOSIT_KEEP if c not in df.columns]
    if missing:
        raise ValueError("deposit features missing %s" % missing)
    n_null = {}
    for c in ["bal_trend_3m", "deposit_cnt", "withdrawal_cnt"]:
        n_null[c] = df.where(F.col(c).isNull()).count()
    print("null counts", n_null)


@timed
def build_deposit(spark: SparkSession, run_date: str, period: str) -> DF:
    bal = monthly_balances(spark, period)
    piv = pivot_families(bal)
    piv = total_deposit_balance(piv)
    piv = three_month_trend(piv)
    piv.cache()
    print("pivot rows", piv.count())

    curr = piv.where(F.col("period") == period)
    cnts = deposit_txn_counts(spark, period)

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


def deposit_segment_summary(spark: SparkSession, final: DF) -> None:
    seg = spark.table(CORE_DB + ".core_customer_dim").select("cust_id", "segment_cd")
    (final.join(seg, "cust_id", "left")
     .groupBy("segment_cd")
     .agg(F.count("*").alias("n"), F.avg("dda_avg_bal").alias("dda"), F.avg("sav_avg_bal").alias("sav"),
          F.avg("cd_avg_bal").alias("cd"), F.avg("bal_trend_3m").alias("trend"))
     .orderBy(F.desc("n"))
     .show(10, False))


def declining_customers(final: DF, threshold=-0.30) -> DF:
    # customers whose deposit balance fell by more than 30% in three months
    return (
        final.where(F.col("bal_trend_3m") <= threshold)
        .select("cust_id", "total_dep_bal", "bal_3m_ago", "bal_trend_3m")
        .orderBy("bal_trend_3m")
    )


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


def daily_volatility(spark: SparkSession, period: str) -> DF:
    # intra-month volatility of the deposit balance from the daily table, debug only
    start, nxt = month_range(period)
    daily = (
        spark.table(CORE_DB + ".core_daily_balances")
        .where((F.col("business_date") >= start) & (F.col("business_date") < nxt))
        .where(F.col("product_family").isin(FAMILIES))
        .groupBy("cust_id", "business_date").agg(F.sum("ledger_bal").alias("bal"))
    )
    vol = daily.groupBy("cust_id").agg(
        F.stddev_pop("bal").alias("bal_std"),
        F.avg("bal").alias("bal_mean"),
        F.min("bal").alias("min_daily_bal"),
        F.sum(F.when(F.col("bal") < 0, 1).otherwise(0)).alias("days_negative"),
    )
    return vol.withColumn("bal_cv", F.when(F.col("bal_mean") > 0, F.col("bal_std") / F.col("bal_mean"))).drop("bal_mean")


# old pivot before the families were fixed in the stage load
# bal = spark.sql("select cust_id, product_family, avg_bal from SYNTH_CORE.core_monthly_balances where period = '" + period + "'")
# dda = bal.where("product_family = 'DDA'").select("cust_id", F.col("avg_bal").alias("dda_avg_bal"))
# sav = bal.where("product_family in ('SAV', 'MMDA')").groupBy("cust_id").agg(F.sum("avg_bal").alias("sav_avg_bal"))
# final = dda.join(sav, "cust_id", "full_outer")


def run_deposit(spark: SparkSession, run_date: str, period: str) -> str:
    done = timer("deposit_features " + period)

    final = build_deposit(spark, run_date, period)
    deposit_checks(final)
    checking_dataframe_values(final, DEPOSIT_TABLE)
    deposit_segment_summary(spark, final)

    if DEBUG:
        declining_customers(final).show(20, False)
        final.groupBy(balance_tier()).count().orderBy(1).show()
        daily_volatility(spark, period).describe().show()

    out = final.select(*DEPOSIT_KEEP)
    # rerun safe: drop the partition first, then append
    spark.sql(f"ALTER TABLE {DEPOSIT_TABLE} DROP IF EXISTS PARTITION (period='{period}')")
    out.write.format("parquet").mode("append").saveAsTable("SYNTH_FEATURES.ftr_deposit_monthly")

    # path = "/tables/" + str(data_mart_name) + "/DEPOSIT/FD_DEPOSIT_" + str(run_date) + "/" + str(period) + ".parquet"
    path = write_area_parquet(out, AREA_DEPOSIT, run_date, period)
    invalidate_impala(DEPOSIT_TABLE)
    done()
    return path


###########################################################################
# REVENUE -> SYNTH_FEATURES.ftr_revenue_monthly, parquet area REVENUE
###########################################################################
REVENUE_TABLE = "SYNTH_FEATURES.ftr_revenue_monthly"
# product families we do not book revenue for (internal / suspense)
EXCLUDE_FAMILIES = ["SUSP", "INT"]
NEG_REV_FLOOR = -100000.00      # anything lower is a GL correction, not customer revenue


def revenue_history(spark: SparkSession, period: str) -> DF:
    periods = prior_periods(period, REV_WINDOW_LONG)
    plist = ",".join("'" + p + "'" for p in periods)
    excl = ",".join("'" + p + "'" for p in EXCLUDE_FAMILIES)
    hist = spark.sql(f"""
        SELECT cust_id, period,
               sum(nii_amt) AS nii_amt,
               sum(fee_amt) AS fee_amt,
               sum(total_rev) AS total_rev
        FROM {CORE_DB}.core_revenue_monthly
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
            LEFT JOIN {CORE_DB}.core_customer_dim c ON r.cust_id = c.cust_id
        )
        SELECT cust_id, nii_3m, fee_3m, total_rev_12m, months_with_rev, rank_grp,
               dense_rank() OVER (PARTITION BY rank_grp ORDER BY total_rev_12m DESC) AS rev_rank,
               percent_rank() OVER (PARTITION BY rank_grp ORDER BY total_rev_12m DESC) AS rev_pct_rank,
               ntile(10) OVER (PARTITION BY rank_grp ORDER BY total_rev_12m DESC) AS rev_decile,
               '{period}' AS period
        FROM seg
    """)
    return ranked


def fee_mix(spark: SparkSession, period: str) -> DF:
    # fee share by product family for the current month only, used for logging
    return (
        spark.table(CORE_DB + ".core_revenue_monthly").where(F.col("period") == period)
        .groupBy("product_family")
        .agg(F.sum("fee_amt").alias("fee_amt"), F.sum("nii_amt").alias("nii_amt"), F.sum("total_rev").alias("rev"))
        .withColumn("fee_share", F.col("fee_amt") / F.when(F.col("rev") != 0, F.col("rev")))
        .orderBy(F.desc("fee_amt"))
    )


def revenue_validate(final: DF) -> None:
    # ranks should start at 1 in every group
    bad = final.groupBy("rank_grp").agg(F.min("rev_rank").alias("mn")).where(F.col("mn") != 1).count()
    assert bad == 0, "rev_rank does not start at 1 for %s groups" % bad
    neg = final.where(F.col("total_rev_12m") < 0).count()
    print("customers with negative 12m revenue:", neg)


def concentration(final: DF) -> dict:
    """Share of 12 month revenue held by the top 1% / 10% of customers.

    Args:
        final (DataFrame): Ranked revenue features.

    Returns:
        dict: top1_share, top10_share.
    """
    w = Window.orderBy(F.desc("total_rev_12m"))
    tot = final.agg(F.sum("total_rev_12m")).first()[0] or 0.0
    if not tot:
        return {"top1_share": 0.0, "top10_share": 0.0}
    pct = final.select("total_rev_12m", F.percent_rank().over(w).alias("pr"))
    top1 = pct.where(F.col("pr") <= 0.01).agg(F.sum("total_rev_12m")).first()[0] or 0.0
    top10 = pct.where(F.col("pr") <= 0.10).agg(F.sum("total_rev_12m")).first()[0] or 0.0
    res = {"top1_share": round(top1 / tot, 4), "top10_share": round(top10 / tot, 4)}
    print("revenue concentration", res)
    return res


def negative_revenue_customers(hist: DF) -> DF:
    # customers with negative total revenue in 3+ of the last 12 months (usually waived fees + rebates)
    return (
        hist.groupBy("cust_id")
        .agg(F.sum(F.when(F.col("total_rev") < 0, 1).otherwise(0)).alias("neg_months"))
        .where(F.col("neg_months") >= 3)
    )


# old version used a 6 month short window
# REV_WINDOW_SHORT = 6
# periods = ["202412", "202501", "202502", "202503", "202504", "202505", "202506"]


def run_revenue(spark: SparkSession, run_date: str, period: str) -> str:
    t0 = time.time()

    hist = revenue_history(spark, period)
    hist = fill_missing_months(spark, hist, period)
    hist = window_sums(hist)

    cur = hist.where(F.col("period") == period).drop("period")
    final = rank_in_segment(spark, cur, period)
    print(final.count())

    revenue_validate(final)
    checking_dataframe_values(final, REVENUE_TABLE)
    fee_mix(spark, period).show(20, False)
    if DEBUG:
        concentration(final)
        print("negative revenue customers:", negative_revenue_customers(hist).count())
        slope_over_window(hist.select("cust_id", "period", "total_rev"), "total_rev", REV_WINDOW_LONG) \
            .where(F.col("period") == period).describe("total_rev_slope").show()

    out = final.select(
        "cust_id",
        F.col("nii_3m").cast("decimal(18,2)").alias("nii_3m"),
        F.col("fee_3m").cast("decimal(18,2)").alias("fee_3m"),
        F.col("total_rev_12m").cast("decimal(18,2)").alias("total_rev_12m"),
        "rev_rank",
        "period",
    )
    # used to go through INSERT INTO ... PARTITION (period) from a temp view, the conform writer does the casts now
    write_hive_table_from_schema(spark, out, REVENUE_TABLE, mode="overwrite")
    path = write_area_parquet(out, AREA_REVENUE, run_date, period)
    invalidate_impala(REVENUE_TABLE)
    print("revenue features ->", path, "%.1fs" % (time.time() - t0))
    return path


###########################################################################
# TXN BEHAVIOR -> SYNTH_FEATURES.ftr_txn_behavior, parquet area TXN
###########################################################################
TXN_TABLE = "SYNTH_FEATURES.ftr_txn_behavior"

# txn types that are not customer initiated, excluded from behavior
SYSTEM_TXN_TYPES = ["FEE", "SVC", "INT", "ADJ", "REV"]


def txn_base(spark: SparkSession, period: str) -> DF:
    months = prior_periods(period, TXN_LOOKBACK_MONTHS)
    sys_types = ",".join("'" + t + "'" for t in SYSTEM_TXN_TYPES)
    q = """
        SELECT cust_id, txn_id, txn_ts, txn_amt, txn_type_cd, channel_cd, txn_month
        FROM SYNTH_STAGE.stg_txn_enriched
        WHERE txn_month IN ({months})
          AND txn_type_cd NOT IN ({sys_types})
          AND abs(txn_amt) < {cap}
    """.format(months=",".join("'%s'" % m for m in months), sys_types=sys_types, cap=MAX_TXN_AMT_CAP)
    return spark.sql(q)


def amount_stats(base: DF) -> DF:
    return (
        base.groupBy("cust_id")
        .agg(
            F.avg(F.abs("txn_amt")).alias("avg_txn_amt"),
            F.count("txn_id").alias("txn_cnt_3m"),
            F.max(F.abs("txn_amt")).alias("max_txn_amt"),
            F.countDistinct("txn_month").alias("active_months"),
        )
    )


def merchant_diversity(spark: SparkSession, period: str) -> DF:
    # Shannon entropy of merchant categories across card and deposit transactions, normalized 0..1
    lower = date_minus_days(month_range(period)[0], 90)
    cats = spark.sql(f"""
        SELECT a.cust_id, x.merchant_cat
        FROM (
            SELECT acct_id, mcc_cd AS merchant_cat FROM SYNTH_RAW.raw_card_txn
            WHERE load_date >= '{lower}'
            UNION ALL
            SELECT acct_id, merchant_cat FROM SYNTH_RAW.raw_deposit_txn
            WHERE load_date >= '{lower}' AND merchant_cat IS NOT NULL
        ) x
        JOIN {CORE_DB}.core_account_dim a ON x.acct_id = a.acct_id
    """)
    cnt = cats.groupBy("cust_id", "merchant_cat").agg(F.count("*").alias("n"))
    tot = cnt.groupBy("cust_id").agg(F.sum("n").alias("tot"), F.count("*").alias("k"))
    ent = (
        cnt.join(tot, "cust_id")
        .withColumn("p", F.col("n") / F.col("tot"))
        .groupBy("cust_id", "k")
        .agg(F.sum(-F.col("p") * F.log(F.col("p"))).alias("h"))
        .withColumn(
            "merchant_div_idx",
            F.when(F.col("k") <= 1, F.lit(0.0)).otherwise(F.col("h") / F.log(F.col("k"))),
        )
    )
    return ent.select("cust_id", "merchant_div_idx")


def txn_sanity(final: DF) -> None:
    n = final.count()
    zero = final.where(F.col("txn_cnt_3m") == 0).count()
    hi = final.where(F.col("merchant_div_idx") > 1.0001).count()
    print("txn behavior rows", n, "zero txn", zero, "div idx > 1:", hi)
    assert hi == 0, "merchant_div_idx must be within 0..1"


# old merchant diversity = count of distinct categories, replaced by entropy
# div = cats.groupBy("cust_id").agg(F.countDistinct("merchant_cat").alias("merchant_div_idx"))


def run_txn(spark: SparkSession, run_date: str, period: str) -> str:
    t0 = time.time()
    base = txn_base(spark, period)
    base.cache()
    stats = amount_stats(base)
    div = merchant_diversity(spark, period)

    final = (
        stats.join(div, "cust_id", "left")
        .withColumn("max_txn_amt", F.col("max_txn_amt").cast("decimal(18,2)"))
        .withColumn("merchant_div_idx", F.coalesce(F.col("merchant_div_idx"), F.lit(0.0)))
        .withColumn("period", F.lit(period))
    )
    final = to_int_counts(final, ["txn_cnt_3m"])
    final = final.select("cust_id", "avg_txn_amt", "txn_cnt_3m", "max_txn_amt", "merchant_div_idx", "period")
    if DEBUG:
        final.describe("avg_txn_amt", "txn_cnt_3m", "merchant_div_idx").show()
    txn_sanity(final)

    write_hive_table_from_schema(spark, final, TXN_TABLE, mode="overwrite")
    path = write_area_parquet(final, AREA_TXN, run_date, period)
    base.unpersist()
    print("txn behavior done", path, round(time.time() - t0, 1))
    return path


###########################################################################
# DIGITAL ENGAGEMENT -> SYNTH_FEATURES.ftr_digital_engagement (no parquet area)
###########################################################################
DIGITAL_TABLE = "SYNTH_FEATURES.ftr_digital_engagement"
DIGITAL_LOCATION = "/warehouse/tablespace/external/hive/synth_features.db/ftr_digital_engagement"
LOGIN_EVENTS = ("login", "app_open", "web_login")


def login_events(spark: SparkSession, period: str) -> DF:
    start, nxt = month_range(period)
    ev = (
        spark.table(STAGE_DB + ".stg_channel_events")
        .where((F.col("event_date") >= start) & (F.col("event_date") < nxt))
        .where(F.col("event_type").isin(*LOGIN_EVENTS))
        .where(F.col("channel_cd").isin(*DIGITAL_CHANNELS))
        .select("cust_id", "channel_cd", "event_ts", F.to_date("event_ts").alias("evt_dt"))
    )
    return ev


def engagement(ev: DF) -> DF:
    agg = ev.groupBy("cust_id").agg(
        F.countDistinct("evt_dt").cast(IntegerType()).alias("login_days"),
        F.count("*").alias("login_cnt"),
        F.sum(F.when(F.col("channel_cd") == "MOB", 1).otherwise(0)).alias("mob_cnt"),
        F.max("evt_dt").alias("last_login_dt"),
    )
    agg = agg.withColumn("mobile_share", F.col("mob_cnt") / F.col("login_cnt"))
    return agg


def band_expr():
    # bands come from the config block above so marketing can tweak them without touching the logic
    expr = None
    for lo, hi, name in ENGAGEMENT_BANDS:
        cond = (F.col("login_days") >= lo) & (F.col("login_days") <= hi)
        expr = F.when(cond, F.lit(name)) if expr is None else expr.when(cond, F.lit(name))
    return expr.otherwise(F.lit("UNK"))


def band_counts(final: DF) -> dict:
    rows = final.groupBy("engagement_band").count().collect()
    out = {r["engagement_band"]: r["count"] for r in rows}
    print("engagement bands", out)
    return out


def band_shift(spark: SparkSession, final: DF, period: str) -> None:
    # how many customers moved band since last month
    prev = prior_periods(period, 2)[1]
    old = spark.table(DIGITAL_TABLE).where(F.col("period") == prev).select(
        "cust_id", F.col("engagement_band").alias("prev_band"))
    moves = final.join(old, "cust_id", "left").groupBy("prev_band", "engagement_band").count()
    moves.orderBy("prev_band", "engagement_band").show(30, False)


# def old_band(days):
#     if days == 0: return "NONE"
#     if days < 5: return "LOW"
#     return "HIGH"


def run_digital(spark: SparkSession, run_date: str, period: str) -> str:
    t0 = time.time()
    ev = login_events(spark, period)
    print("login events partitions", ev.rdd.getNumPartitions())

    eng = engagement(ev)
    final = (
        spark.table(CORE_DB + ".core_customer_dim").where("is_active = 1").select("cust_id")
        .join(eng, "cust_id", "left")
        .withColumn("login_days", F.coalesce(F.col("login_days"), F.lit(0)))
        .withColumn("mobile_share", F.coalesce(F.col("mobile_share"), F.lit(0.0)))
        .withColumn("engagement_band", band_expr())
        .withColumn("period", F.lit(period))
        .select("cust_id", "login_days", "mobile_share", "last_login_dt", "engagement_band", "period")
    )

    band_counts(final)
    if final.where(F.col("engagement_band") == "UNK").count() > 0:
        print("WARNING: login_days outside the configured bands")
    if DEBUG:
        band_shift(spark, final, period)

    # write straight into the table location then repair, the insertInto path was too slow for this one
    write_table_from_schema(final, DIGITAL_LOCATION, DIGITAL_TABLE, mode="append")
    spark.sql("MSCK REPAIR TABLE " + DIGITAL_TABLE)
    invalidate_impala(DIGITAL_TABLE)
    print("digital engagement done in %.1fs" % (time.time() - t0))
    return DIGITAL_LOCATION


###########################################################################
# dispatcher
###########################################################################
# digital first: customer_360 and the deposit summary both lean on the active customer list
JOBS = {
    "digital": run_digital,
    "credit": run_credit,
    "deposit": run_deposit,
    "revenue": run_revenue,
    "txn": run_txn,
}
JOB_ORDER = ["digital", "credit", "deposit", "revenue", "txn"]


def main(spark: SparkSession, job: str = "all", run_date: str = None, period: str = None):
    run_date = run_date or globals()["run_date"]
    period = period or period_from_date(run_date)
    todo = JOB_ORDER if job == "all" else [j.strip() for j in job.split(",")]
    print("feature builders", todo, run_date, period)
    out = {}
    for j in todo:
        if j not in JOBS:
            raise ValueError("unknown feature job %s (one of %s)" % (j, JOB_ORDER))
        t0 = time.time()
        out[j] = JOBS[j](spark, run_date, period)
        print("eeeee", j, "%.1fs" % (time.time() - t0))
    return out


def rebuild_history(spark: SparkSession, job: str = "all", dates=None, pers=None) -> list:
    # oldest first so the trend windows see the months they need
    dates = dates or run_dates
    pers = pers or periods
    done = []
    for d, p in sorted(zip(dates, pers), key=lambda x: x[1]):
        print("eeeee rebuilding", d, p)
        try:
            main(spark, job, d, p)
            done.append(p)
        except Exception as e:
            # keep going, the on-call checks the log in the morning
            print("FAILED", d, p, e)
    print("rebuilt periods:", done)
    return done


def parse_args(argv=None):
    p = argparse.ArgumentParser(description="Build the monthly SYNTH_FEATURES tables")
    p.add_argument("--job", default="all", help="all or comma separated: " + ",".join(JOB_ORDER))
    p.add_argument("--run-date", default=run_date, help="run date yyyy-mm-dd")
    p.add_argument("--period", default=None, help="period yyyymm, defaults from run date")
    p.add_argument("--all-dates", action="store_true", help="rebuild every run date in the config block")
    return p.parse_args(argv)


if __name__ == "__main__":
    args = parse_args()
    spark = generate_spark_instance(total_memory=120, total_vcpu=4, app_name="synthmart-feature-builders")
    if args.all_dates:
        rebuild_history(spark, args.job)
    else:
        main(spark, args.job, args.run_date, args.period)
    spark.stop()
