"""RAW -> STAGE -> CORE loads for the synthmart data mart (one module, four stages).

This used to be four separate jobs (stage_loads, core_dims, daily_balances,
monthly_rollups). They were merged when the scheduler moved to one spark-submit
per layer; the old entry points are kept as run_* functions and the dispatcher at
the bottom picks one with --stage:

    stage      RAW  -> SYNTH_STAGE  (every business day, after the landing feeds)
    core_dims  STAGE -> SYNTH_CORE dims (customer, account, household, branch)
    daily      STAGE -> SYNTH_CORE.core_daily_balances (MTD average, carry forward)
    monthly    CORE/STAGE -> SYNTH_CORE monthly rollups (month end only)
    all        everything above in that order

Every loader owns exactly one table and is safe to rerun for the same date.
"""
import os, sys, time
import copy
import argparse
import datetime
from functools import reduce

from pyspark import SparkContext
from pyspark.sql import DataFrame as DF, SparkSession
from pyspark.sql import Window
import pyspark.sql.functions as F
from pyspark.sql.types import ShortType
from pyspark.sql import types as T

from sparkprofile import generate_spark_instance
from lakeio import write_hive_table_from_schema, invalidate_impala
from lakeio import get_schema
from hive_apply import apply_hive
from synthmart.data_engineering.utils import (
    get_most_recent_business_date,
    date_minus_days,
    period_from_date,
    month_end_list,
    timed,
)
from synthmart.data_engineering.utils import *
from synthmart.data_engineering.secure_ids import id_expr, prepare as prepare_ids
import pyspark.sql.functions as F


RAW = "SYNTH_RAW"
STG = "SYNTH_STAGE"
CORE = "SYNTH_CORE"

# Creating variables
DEFAULT_LOAD_DATE = "2025-07-27"
DEFAULT_PERIOD = "202507"
LOOKBACK_DAYS = 3
HOLD_TXN_TYPES = ("HLD", "PND")
SOURCE_SYS = {"DEP": "core_dep", "LN": "core_loan", "CRD": "card_proc"}

# credit limits by card product until the card processor sends them (ticket SM-412)
CARD_LIMITS = {"CRD_PLAT": 25000, "CRD_GOLD": 12000, "CRD_STD": 5000, "CRD_BIZ": 30000}

# old load dates from the 2024 backfill, keep for reference
# BACKFILL_DATES = ["2024-11-29", "2024-12-31", "2025-01-31", "2025-02-28",
#                   "2025-03-31", "2025-04-30", "2025-05-30", "2025-06-30"]

EXPECTED_COLS = {
    "stg_customer": ["cust_id", "full_nm", "age_yrs", "segment_cd", "branch_id", "tenure_months", "status_cd", "zip5"],
    "stg_loan_position": ["acct_id", "cust_id", "principal_bal", "rate_pct", "days_past_due"],
    "stg_card_position": ["acct_id", "cust_id", "card_bal", "credit_limit", "utilization_pct"],
    "stg_product_holdings": ["cust_id", "product_family", "product_cd", "acct_cnt", "first_open_dt"],
}

STAGE_TABLES = ["stg_customer", "stg_account", "stg_daily_balance", "stg_txn_enriched", "stg_loan_position",
                "stg_card_position", "stg_channel_events", "stg_product_holdings", "stg_rm_portfolio",
                "stg_business_calendar"]

# core dims
MAX_HH_SIZE = 12          # anything bigger is a data problem (shared PO boxes etc)
INACTIVE_STATUS = ["C", "O"]

DIM_KEYS = {
    "core_customer_dim": ["cust_id"],
    "core_account_dim": ["acct_id"],
    "core_household": ["household_id", "cust_id"],
    "core_branch_dim": ["branch_id"],
}

# daily balances
DAILY_TARGET = "SYNTH_CORE.core_daily_balances"
CARRY_FORWARD_DAYS = 5          # weekends + one holiday
JUMP_THRESHOLD = 10.0           # 10x day over day balance change gets flagged
SHUFFLE_PARTITIONS = "400"

# hard-coded month ends from the first load, keep for reruns
# MONTH_ENDS_2025 = ["2025-01-31", "2025-02-28", "2025-03-31", "2025-04-30",
#                    "2025-05-30", "2025-06-30"]

# monthly rollups
N_PERIODS = 1                       # set to 13 for a full rebuild

# annual NII rates by product family (finance sends these once a year)
NII_RATES = {"DDA": 0.021, "SAV": 0.012, "CD": 0.008, "LOAN": 0.034, "MORT": 0.017, "CARD": 0.11}
FEE_TXN_TYPES = ["FEE", "SVC", "OD", "WIRE_FEE"]
DEBIT_TYPES = ["DR", "WD", "POS", "ATM", "ACH_DR"]
CREDIT_TYPES = ["CR", "DEP", "ACH_CR", "XFER_IN"]

ROLLUPS = ["monthly_balances", "txn_monthly", "product_holdings", "revenue_monthly", "channel_usage_monthly"]

# periods that were rebuilt after the Q1 restatement
# RESTATED = ["202501", "202502", "202503"]

STAGES = ["stage", "core_dims", "daily", "monthly"]


#####################################################################################
# helpers shared by all stages
#####################################################################################
def set_stage_conf(spark):
    # needed for INSERT OVERWRITE ... PARTITION with dynamic partition columns
    spark.conf.set("hive.exec.dynamic.partition", "true")
    spark.conf.set("hive.exec.dynamic.partition.mode", "nonstrict")


def _tag_job(name):
    # shows up as the job description in the YARN / history server UI
    sc = SparkContext.getOrCreate()
    sc.setJobDescription("synthmart pipeline_loads: " + name)
    return sc


def latest_partition(spark, table, part_col="load_date"):
    # Grabbing the max partition value so reruns pick up the newest drop
    row = spark.table(table).agg(F.max(part_col).alias("mx")).first()
    return row["mx"] if row else None


def _is_month_end(load_date):
    d = datetime.datetime.strptime(load_date, "%Y-%m-%d").date()
    nxt = d + datetime.timedelta(days=1)
    return nxt.month != d.month


def period_bounds(period):
    y, m = int(period[:4]), int(period[4:])
    start = "%04d-%02d-01" % (y, m)
    ny, nm = (y + 1, 1) if m == 12 else (y, m + 1)
    nxt = "%04d-%02d-01" % (ny, nm)
    return start, nxt


def month_start(date_str):
    return date_str[:8] + "01"


#####################################################################################
# STAGE: RAW -> SYNTH_STAGE
#####################################################################################
@timed
def load_stg_customer(spark, load_date):
    lower = date_minus_days(load_date, LOOKBACK_DAYS)
    # prod extracts carry cust_id encrypted with a fresh IV per row: decrypt before the dedup
    prepare_ids(spark)
    cid = id_expr("cust_id")
    df = spark.sql(f"""
        SELECT {cid} AS cust_id, first_nm, last_nm, birth_dt, segment_cd, branch_id,
               open_dt, status_cd, zip5,
               row_number() OVER (PARTITION BY {cid} ORDER BY load_date DESC, open_dt DESC) AS rn
        FROM SYNTH_RAW.raw_customer_master
        WHERE load_date BETWEEN '{lower}' AND '{load_date}'
    """)
    df = df.filter(F.col("rn") == 1).drop("rn")

    cleaned = (
        df.withColumn("full_nm", F.trim(F.concat_ws(" ", F.initcap("first_nm"), F.initcap("last_nm"))))
        .withColumn("age_yrs",
                    F.floor(F.months_between(F.lit(load_date), F.col("birth_dt")) / 12).cast(ShortType()))
        .withColumn("tenure_months", F.floor(F.months_between(F.lit(load_date), F.col("open_dt"))))
        .withColumn("segment_cd", F.expr("""
            CASE WHEN upper(segment_cd) IN ('C', 'COM', 'COMM', 'BUS') THEN 'COMM'
                 WHEN upper(segment_cd) IN ('R', 'RET', 'CONS') THEN 'CONS'
                 WHEN upper(segment_cd) IN ('W', 'WM', 'PB') THEN 'WLTH'
                 WHEN segment_cd IS NULL OR trim(segment_cd) = '' THEN 'UNK'
                 ELSE upper(segment_cd) END"""))
        .withColumn("status_cd", F.when(F.col("status_cd").isin("A", "ACT", "OPEN"), "A")
                    .when(F.col("status_cd").isin("C", "CLS", "CLOSED"), "C")
                    .otherwise("O"))
        .withColumn("zip5", F.lpad(F.regexp_replace("zip5", "[^0-9]", ""), 5, "0"))
        .withColumn("load_date", F.lit(load_date))
    )
    # bad birth dates come through as 1900-01-01 from the core system
    cleaned = cleaned.withColumn("age_yrs", F.when(F.col("age_yrs") > 110, None).otherwise(F.col("age_yrs")))
    write_hive_table_from_schema(spark, cleaned, "SYNTH_STAGE.stg_customer", mode="overwrite")
    return cleaned


@timed
def load_stg_account(spark, load_date, acct_raw):
    acct_raw.createOrReplaceTempView("v_acct_raw")
    spark.sql(f"""
        INSERT OVERWRITE TABLE SYNTH_STAGE.stg_account PARTITION (load_date = '{load_date}')
        SELECT a.acct_id,
               a.cust_id,
               a.product_cd,
               coalesce(p.product_family, 'OTHER') AS product_family,
               a.open_dt,
               a.close_dt,
               CAST(CASE WHEN a.close_dt IS NULL AND a.acct_status IN ('A', 'O') THEN 1 ELSE 0 END AS TINYINT) AS is_open,
               a.branch_id
        FROM v_acct_raw a
        LEFT JOIN SYNTH_RAW.raw_product_ref p
          ON a.product_cd = p.product_cd
    """)
    # print(spark.table(STG + ".stg_account").count())


def dedup_accounts(spark, load_date):
    w = Window.partitionBy("acct_id").orderBy(F.col("load_date").desc())
    acct = (
        spark.table(RAW + ".raw_account_master")
        .where(F.col("load_date") <= load_date)
        .withColumn("rn", F.row_number().over(w))
        .where("rn = 1")
        .drop("rn", "load_date")
    )
    return acct.cache()


@timed
def load_stg_daily_balance(spark, business_date):
    # Running ledger balance per account from the deposit transaction feed
    spark.sql(f"""
        INSERT OVERWRITE TABLE SYNTH_STAGE.stg_daily_balance PARTITION (business_date)
        SELECT acct_id, cust_id, ledger_bal, avail_bal, product_family, business_date
        FROM (
            SELECT t.acct_id,
                   a.cust_id,
                   sum(t.txn_amt) OVER (PARTITION BY t.acct_id ORDER BY t.txn_ts
                                        ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS ledger_bal,
                   sum(CASE WHEN t.txn_type_cd IN {HOLD_TXN_TYPES} THEN 0 ELSE t.txn_amt END)
                       OVER (PARTITION BY t.acct_id ORDER BY t.txn_ts
                             ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS avail_bal,
                   a.product_family,
                   to_date(t.txn_ts) AS txn_dt,
                   row_number() OVER (PARTITION BY t.acct_id ORDER BY t.txn_ts DESC) AS rn,
                   '{business_date}' AS business_date
            FROM {RAW}.raw_deposit_txn t
            JOIN v_acct_raw_fam a ON t.acct_id = a.acct_id
            WHERE to_date(t.txn_ts) <= '{business_date}'
        ) x
        WHERE rn = 1
        DISTRIBUTE BY business_date
    """)


@timed
def load_stg_txn_enriched(spark, load_date, acct):
    txn_month = period_from_date(load_date)
    keys = acct.select("acct_id", "cust_id")

    dep = (spark.table("SYNTH_RAW.raw_deposit_txn").where(F.col("load_date") == load_date)
           .select("txn_id", "acct_id", "txn_ts", "txn_amt", "txn_type_cd", "channel_cd")
           .withColumn("source_sys", F.lit(SOURCE_SYS["DEP"])))
    ln = (spark.table(RAW + ".raw_loan_txn").where(F.col("load_date") == load_date)
          .select("txn_id", "acct_id", "txn_ts",
                  (F.col("principal_amt") + F.col("interest_amt")).alias("txn_amt"),
                  "txn_type_cd")
          .withColumn("channel_cd", F.lit("BRANCH"))
          .withColumn("source_sys", F.lit(SOURCE_SYS["LN"])))
    crd = (spark.table(RAW + ".raw_card_txn").where(F.col("load_date") == load_date)
           .select("txn_id", "acct_id", "txn_ts", "txn_amt",
                   F.concat(F.lit("MCC"), F.col("mcc_cd")).alias("txn_type_cd"), "channel_cd")
           .withColumn("source_sys", F.lit(SOURCE_SYS["CRD"])))

    allx = dep.unionByName(ln).unionByName(crd)
    enriched = (
        allx.join(keys, "acct_id", "left")
        .withColumn("channel_cd", F.upper(F.coalesce(F.col("channel_cd"), F.lit("UNK"))))
        .withColumn("txn_month", F.lit(txn_month))
        .dropDuplicates(["txn_id", "source_sys"])
        .select("txn_id", "acct_id", "cust_id", "txn_ts", "txn_amt", "txn_type_cd", "channel_cd",
                "source_sys", "txn_month")
    )
    print("eeeee")
    # enriched.write.mode("overwrite").insertInto("SYNTH_STAGE.stg_txn_enriched")   # wiped every month once (SM-388)
    write_hive_table_from_schema(spark, enriched, STG + ".stg_txn_enriched", mode="overwrite")
    return enriched


@timed
def load_stg_loan_position(spark, business_date, acct):
    ln = spark.table(RAW + ".raw_loan_txn").where(F.to_date("txn_ts") <= F.lit(business_date))
    pos = (
        ln.groupBy("acct_id")
        .agg(
            F.sum(F.when(F.col("txn_type_cd") == "DISB", F.col("principal_amt"))
                  .otherwise(-F.col("principal_amt"))).alias("principal_bal"),
            F.sum("interest_amt").alias("int_paid"),
            F.max(F.when(F.col("txn_type_cd") == "PMT", F.col("txn_ts"))).alias("last_pmt_ts"),
        )
        .join(acct.select("acct_id", "cust_id"), "acct_id")
        .withColumn("rate_pct",
                    F.round(F.col("int_paid") / F.greatest(F.col("principal_bal"), F.lit(1.0)) * 100, 3))
        .withColumn("days_past_due",
                    F.expr(f"CAST(greatest(datediff('{business_date}', to_date(last_pmt_ts)) - 30, 0) AS SMALLINT)"))
        .withColumn("business_date", F.lit(business_date))
    )
    write_hive_table_from_schema(spark, pos, STG + ".stg_loan_position", mode="overwrite")
    return pos


@timed
def load_stg_card_position(spark, business_date, acct):
    limits = spark.createDataFrame([(k, float(v)) for k, v in CARD_LIMITS.items()], ["product_cd", "credit_limit"])
    card = (
        spark.table(f"{RAW}.raw_card_txn")
        .where(F.to_date("txn_ts") <= business_date)
        .groupBy("acct_id").agg(F.sum("txn_amt").alias("card_bal"))
        .join(acct.select("acct_id", "cust_id", "product_cd"), "acct_id")
        .join(limits, "product_cd", "left")
        .withColumn("credit_limit", F.coalesce("credit_limit", F.lit(5000.0)))
        .withColumn("utilization_pct",
                    F.when(F.col("credit_limit") > 0, F.col("card_bal") / F.col("credit_limit")).otherwise(F.lit(0.0)))
        .withColumn("business_date", F.lit(business_date))
        .drop("product_cd")
    )
    write_hive_table_from_schema(spark, card, f"{STG}.stg_card_position", mode="overwrite")
    return card


@timed
def load_stg_channel_events(spark, load_date):
    ev = spark.sql(f"""
        SELECT event_id, cust_id, event_ts, upper(channel_cd) AS channel_cd, lower(event_type) AS event_type,
               CASE WHEN device_type IS NULL THEN 'unknown'
                    WHEN lower(device_type) LIKE '%ios%' OR lower(device_type) LIKE '%android%' THEN 'mobile'
                    WHEN lower(device_type) LIKE '%windows%' OR lower(device_type) LIKE '%mac%' THEN 'desktop'
                    ELSE 'other' END AS device_type,
               to_date(event_ts) AS event_date
        FROM {RAW}.raw_channel_events
        WHERE load_date = '{load_date}'
          AND event_type <> 'heartbeat'
          AND cust_id IS NOT NULL
    """)
    ev = ev.dropDuplicates(["event_id"]).withColumn("event_date", F.date_format("event_date", "yyyy-MM-dd"))
    write_hive_table_from_schema(spark, ev, STG + ".stg_channel_events", mode="overwrite")
    return ev


@timed
def load_stg_rm_portfolio(spark, load_date):
    snapshot_month = period_from_date(load_date)
    # multi-role assignments arrive as 'PRI|TM' in one row -> one row per role
    prepare_ids(spark)
    cid = id_expr("cust_id")  # encrypted in prod, see secure_ids
    spark.sql(f"""
        SELECT a_user_id, {cid} AS cust_id, role_cd, assign_start_dt, assign_end_dt
        FROM {RAW}.raw_rm_assignment
        LATERAL VIEW explode(split(rm_role_cd, '\\\\|')) r AS role_cd
        WHERE load_date = '{load_date}'
          AND (assign_end_dt IS NULL OR assign_end_dt >= '{load_date}')
    """).createOrReplaceTempView("v_rm_roles")

    spark.sql(f"""
        INSERT OVERWRITE TABLE SYNTH_STAGE.stg_rm_portfolio PARTITION (snapshot_month = '{snapshot_month}')
        SELECT a_user_id, cust_id, role_cd AS rm_role_cd,
               CAST(CASE WHEN role_cd = 'PRI' AND rk = 1 THEN 1 ELSE 0 END AS TINYINT) AS is_primary
        FROM (
            SELECT v.*, dense_rank() OVER (PARTITION BY cust_id, role_cd ORDER BY assign_start_dt DESC) AS rk
            FROM v_rm_roles v
        ) z
    """)


@timed
def load_stg_product_holdings(spark, load_date):
    snapshot_month = period_from_date(load_date)
    hold = (
        spark.table(STG + ".stg_account")
        .where((F.col("load_date") == load_date) & (F.col("is_open") == 1))
        .groupBy("cust_id", "product_family", "product_cd")
        .agg(F.countDistinct("acct_id").alias("acct_cnt"), F.min("open_dt").alias("first_open_dt"))
        .withColumn("snapshot_month", F.lit(snapshot_month))
    )
    write_hive_table_from_schema(spark, hold, "SYNTH_STAGE.stg_product_holdings", mode="overwrite")
    return hold


@timed
def load_stg_business_calendar(spark):
    cal = spark.table(f"{RAW}.raw_business_calendar")
    bd = cal.where("is_business_day = 1").select("cal_date")
    w = Window.orderBy("cal_date")
    prior = bd.withColumn("prior_business_date", F.lag("cal_date").over(w))
    out = (
        cal.join(prior, "cal_date", "left")
        .withColumn("prior_business_date",
                    F.last("prior_business_date", ignorenulls=True).over(w.rowsBetween(Window.unboundedPreceding, 0)))
        .select("cal_date", "is_business_day", "prior_business_date", "fiscal_month")
    )
    out.write.mode("overwrite").format("hive").saveAsTable("SYNTH_STAGE.stg_business_calendar")
    return out


def check_stage_columns(frames):
    # quick sanity check that the loaders kept the catalog columns
    bad = {}
    for tbl, frame in frames.items():
        missing = [c for c in EXPECTED_COLS.get(tbl, []) if c not in frame.columns]
        print(tbl, "missing:", missing)
        if missing:
            bad[tbl] = missing
    return bad


def stage_row_counts(spark, load_date, tables=None):
    # Creating a small dict of row counts so the run log shows what landed
    tables = tables or ["stg_customer", "stg_account", "stg_channel_events"]
    counts = {}
    for t in tables:
        try:
            n = spark.table(STG + "." + t).where(F.col("load_date") == load_date).count()
        except Exception as e:  # partition column differs on some tables
            print("count failed for", t, str(e)[:200])
            n = -1
        counts[t] = n
    print(counts)
    return counts


def landing_freshness(spark, load_date, feeds=None):
    """Checks that every landing feed has a partition for the load date.

    Args:
        spark (SparkSession): Active session.
        load_date (str): yyyy-mm-dd.
        feeds (list): RAW tables partitioned by load_date; the usual daily feeds when None.

    Returns:
        dict: feed -> latest load_date found (None when the table is empty).
    """
    feeds = feeds or ["raw_customer_master", "raw_account_master", "raw_deposit_txn", "raw_loan_txn",
                      "raw_card_txn", "raw_channel_events", "raw_rm_assignment"]
    out = {}
    late = []
    for f in feeds:
        mx = latest_partition(spark, RAW + "." + f)
        out[f] = mx
        if mx is None or mx < load_date:
            late.append(f)
    print("landing partitions:", out)
    if late:
        # the stage load still runs, the lookback picks up yesterday's drop
        print("WARNING: feeds behind %s: %s" % (load_date, late))
    return out


def stage_partition_report(acct):
    # partitions of the deduped account frame; anything under 50 means the raw feed was tiny or broken
    n_parts = acct.rdd.getNumPartitions()
    print("dedup accounts partitions:", n_parts)
    if n_parts < 50:
        print("small account feed today, check raw_account_master")
    return n_parts


# ---------------------------------------------------------------------------
# Old customer loader from before the segment re-map (Jan 2025). Left here in
# case the business asks for the old segment codes again.
# ---------------------------------------------------------------------------
# def load_stg_customer_v1(spark, load_date):
#     df = spark.sql("select * from SYNTH_RAW.raw_customer_master where load_date = '" + load_date + "'")
#     df = df.dropDuplicates(["cust_id"])
#     df = df.withColumn("full_nm", F.concat_ws(" ", "first_nm", "last_nm"))
#     df = df.withColumn("age_yrs", F.lit(None).cast("smallint"))
#     df = df.withColumn("tenure_months", F.lit(None).cast("int"))
#     df.write.mode("overwrite").saveAsTable("SYNTH_STAGE.stg_customer_old")
#     return df


def run_stage(spark, load_date=None):
    set_stage_conf(spark)
    _tag_job("stage")
    t0 = time.time()
    load_date = load_date or os.getenv("SYNTH_LOAD_DATE") or DEFAULT_LOAD_DATE
    business_date = get_most_recent_business_date(spark, load_date)
    print("load_date:", load_date, "business_date:", business_date)

    apply_hive(spark, database=STG, tables=STAGE_TABLES)
    landing_freshness(spark, load_date)

    # calendar first, the business date lookup for downstream jobs depends on it
    load_stg_business_calendar(spark)

    acct = dedup_accounts(spark, load_date)
    print(acct.count())
    stage_partition_report(acct)
    load_stg_account(spark, load_date, acct)

    # product family lookup for the balance load
    spark.table(f"{STG}.stg_account").where(F.col("load_date") == load_date) \
        .select("acct_id", "cust_id", "product_family").createOrReplaceTempView("v_acct_raw_fam")

    frames = {}
    frames["stg_customer"] = load_stg_customer(spark, load_date)
    load_stg_daily_balance(spark, business_date)
    load_stg_txn_enriched(spark, load_date, acct)
    frames["stg_loan_position"] = load_stg_loan_position(spark, business_date, acct)
    frames["stg_card_position"] = load_stg_card_position(spark, business_date, acct)
    load_stg_channel_events(spark, load_date)
    load_stg_rm_portfolio(spark, load_date)
    frames["stg_product_holdings"] = load_stg_product_holdings(spark, load_date)

    bad = check_stage_columns(frames)
    if bad:
        print("WARNING stage column drift:", bad)

    acct.unpersist()
    for t in ["stg_customer", "stg_account", "stg_daily_balance", "stg_txn_enriched"]:
        invalidate_impala(STG + "." + t)

    stage_row_counts(spark, load_date)
    if _is_month_end(load_date):
        # month end: the monthly stage picks up stg_product_holdings for the period
        print("month end load ->", period_from_date(load_date))

    # last = latest_partition(spark, "SYNTH_STAGE.stg_customer")
    # print("latest stg_customer partition", last)
    print("stage loads finished in %.1f min" % ((time.time() - t0) / 60.0))
    return business_date


#####################################################################################
# CORE DIMS: STAGE -> SYNTH_CORE dims
#####################################################################################
def build_branch_dim(spark):
    # branch reference is small (few hundred rows) and static
    br = spark.sql("""
        SELECT branch_id,
               initcap(trim(branch_nm)) AS branch_nm,
               upper(coalesce(region_cd, 'UNK')) AS region_cd,
               upper(coalesce(market_cd, 'UNK')) AS market_cd
        FROM SYNTH_RAW.raw_branch_ref
        WHERE branch_id IS NOT NULL
    """).dropDuplicates(["branch_id"])
    br.write.mode("overwrite").saveAsTable(CORE + ".core_branch_dim")
    return br


def build_household(spark, load_date):
    cust = spark.table(STG + ".stg_customer").where(F.col("load_date") == load_date)

    # household = same last name token + same zip5 (simple rule agreed with the CRM team)
    hh = (
        cust.withColumn("last_tok", F.upper(F.element_at(F.split(F.col("full_nm"), " "), -1)))
        .withColumn("household_id", F.substring(F.sha2(F.concat_ws("|", "last_tok", "zip5"), 256), 1, 16))
    )
    w_size = Window.partitionBy("household_id")
    w_role = Window.partitionBy("household_id").orderBy(F.col("tenure_months").desc_nulls_last(), "cust_id")
    hh = (
        hh.withColumn("hh_size", F.count("cust_id").over(w_size))
        .withColumn("hh_rank", F.row_number().over(w_role))
        .withColumn("hh_role_cd", F.when(F.col("hh_rank") == 1, "HEAD")
                    .when(F.col("hh_rank") == 2, "SPOUSE").otherwise("MEMBER"))
    )
    # oversized households get split back into singletons
    hh = (
        hh.withColumn("household_id", F.when(F.col("hh_size") > MAX_HH_SIZE, F.concat(F.lit("S"), F.col("cust_id")))
                      .otherwise(F.col("household_id")))
        .withColumn("hh_role_cd", F.when(F.col("hh_size") > MAX_HH_SIZE, "HEAD").otherwise(F.col("hh_role_cd")))
        .withColumn("hh_size", F.when(F.col("hh_size") > MAX_HH_SIZE, 1).otherwise(F.col("hh_size")))
        .select("household_id", "cust_id", "hh_role_cd", "hh_size")
    )
    write_hive_table_from_schema(spark, hh, "SYNTH_CORE.core_household", mode="overwrite")
    return hh


def build_customer_dim(spark, load_date, branch_df, hh_df):
    cust = spark.table("SYNTH_STAGE.stg_customer").where(F.col("load_date") == load_date)
    dim = (
        cust.join(branch_df.select("branch_id", "region_cd"), "branch_id", "left")
        .join(hh_df.select("cust_id", "household_id"), "cust_id", "left")
        .withColumn("region_cd", F.coalesce("region_cd", F.lit("UNK")))
        .withColumn("is_active", F.when(F.col("status_cd").isin(INACTIVE_STATUS), 0).otherwise(1))
        .select("cust_id", "full_nm", "segment_cd", "branch_id", "region_cd", "age_yrs",
                "tenure_months", "household_id", "is_active")
    )

    # keep customers that dropped off the feed but mark them inactive (soft delete)
    old = spark.table(CORE + ".core_customer_dim")
    gone = (
        old.join(dim.select("cust_id"), "cust_id", "left_anti")
        .withColumn("is_active", F.lit(0))
        .select(*dim.columns)
    )
    merged = dim.unionByName(gone).cache()
    print(merged.count())

    # overwrite of a table being read in the same plan fails -> break lineage with a checkpoint first
    # merged.write.mode("overwrite").saveAsTable(CORE + ".core_customer_dim_tmp")
    snap = merged.localCheckpoint(eager=True)
    write_hive_table_from_schema(spark, snap, "SYNTH_CORE.core_customer_dim", mode="overwrite")
    merged.unpersist()
    return dim


def build_account_dim(spark, load_date):
    acct = spark.sql(f"""
        SELECT s.acct_id, s.cust_id, s.product_cd, s.product_family,
               coalesce(p.line_of_business, 'UNASSIGNED') AS line_of_business,
               s.open_dt, s.close_dt, s.is_open
        FROM {STG}.stg_account s
        LEFT JOIN SYNTH_RAW.raw_product_ref p ON s.product_cd = p.product_cd
        WHERE s.load_date = '{load_date}'
    """)
    # print(acct.groupBy("line_of_business").count().show())
    acct.write.mode("overwrite").format("parquet").saveAsTable("SYNTH_CORE.core_account_dim")
    return acct


def duplicate_key_report(spark, frames):
    # Grabbing dup counts per dim so they show in the log
    report = []
    for name, frame in frames.items():
        keys = [k for k in DIM_KEYS[name] if k in frame.columns]
        dups = frame.groupBy(*keys).count().where("count > 1").limit(5)
        rows = dups.collect()
        report.append((name, len(rows)))
        if rows:
            print("dup keys in", name, rows[:3])
    return report


def null_rate_profile(df, cols=None, threshold=0.25):
    """Computes the share of nulls per column and flags the ones above threshold.

    Args:
        df (DataFrame): Dimension to profile.
        cols (list): Columns to check; all columns when None.
        threshold (float): Null share that triggers a warning.

    Returns:
        dict: column -> null share.
    """
    cols = cols or df.columns
    total = df.count()
    if total == 0:
        print("empty dim, skipping null profile")
        return {}
    aggs = [F.sum(F.when(F.col(c).isNull(), 1).otherwise(0)).alias(c) for c in cols]
    row = df.agg(*aggs).first()
    shares = {}
    for c in cols:
        shares[c] = float(row[c] or 0) / total
        if shares[c] > threshold:
            print("WARNING: %s null share %.2f above %.2f" % (c, shares[c], threshold))
    return shares


def segment_change_counts(spark, load_date):
    # how many customers moved segment since the previous load (for the weekly ops mail)
    stg_cust = spark.table(STG + ".stg_customer")
    prev = stg_cust.where(F.col("load_date") < load_date).agg(F.max("load_date").alias("d")).first()["d"]
    if prev is None:
        print("no previous load, skipping segment change counts")
        return None

    cur_df = stg_cust.where(F.col("load_date") == load_date).select("cust_id", F.col("segment_cd").alias("seg_new"))
    prev_df = stg_cust.where(F.col("load_date") == prev).select("cust_id", F.col("segment_cd").alias("seg_old"))

    moves = (
        cur_df.join(prev_df, "cust_id", "inner")
        .where(F.col("seg_new") != F.col("seg_old"))
        .groupBy("seg_old", "seg_new").count()
        .orderBy(F.col("count").desc())
    )
    moves.show(20, False)
    return moves


def region_rollup_check(cust_dim, branch_dim):
    # every region on the customer dim should exist on the branch dim
    cust_regions = cust_dim.select("region_cd").distinct()
    br_regions = branch_dim.select("region_cd").distinct()
    orphans = cust_regions.join(br_regions, "region_cd", "left_anti").where(F.col("region_cd") != "UNK")
    n = orphans.count()
    if n > 0:
        print("orphan regions on customer dim:", n)
        orphans.show(10, False)
    return n


def age_tenure_sanity(cust_dim, max_age=110, max_tenure=1200):
    # impossible ages / tenures come from bad source dates, the stage load nulls most of them
    bad_age = cust_dim.where((F.col("age_yrs") < 0) | (F.col("age_yrs") > max_age)).count()
    bad_ten = cust_dim.where((F.col("tenure_months") < 0) | (F.col("tenure_months") > max_tenure)).count()
    print("bad ages:", bad_age, "bad tenures:", bad_ten)
    return bad_age, bad_ten


def line_of_business_mix(acct_dim):
    # open accounts by line of business; UNASSIGNED means a product missing from the reference data
    mix = (
        acct_dim.where(F.col("is_open") == 1)
        .groupBy("line_of_business").agg(F.count("acct_id").alias("open_accts"))
        .orderBy(F.col("open_accts").desc())
    )
    mix.show(20, False)
    return mix


def household_size_hist(hh):
    # quick distribution, sizes over 6 are rare
    hist = (
        hh.groupBy("hh_size").agg(F.countDistinct("household_id").alias("hh_cnt"))
        .orderBy("hh_size")
    )
    hist.show(15, False)
    return hist


def orphan_accounts(acct_dim, cust_dim):
    # open accounts whose customer is not on the dim (closed customer with an open loan etc)
    orphans = (
        acct_dim.where(F.col("is_open") == 1)
        .join(cust_dim.select("cust_id"), "cust_id", "left_anti")
    )
    n = orphans.count()
    print("open accounts without a customer on the dim:", n)
    if n:
        orphans.groupBy("product_family").count().orderBy(F.desc("count")).show(10, False)
    return n


@timed
def run_core_dims(spark, load_date=None):
    load_date = load_date or DEFAULT_LOAD_DATE
    _tag_job("core_dims")
    bd = get_most_recent_business_date(spark, load_date)
    print("Running core dims for", load_date, "(business date", bd, ")")

    branch = build_branch_dim(spark)
    hh = build_household(spark, load_date)
    cust = build_customer_dim(spark, load_date, branch, hh)
    acct = build_account_dim(spark, load_date)

    rep = duplicate_key_report(spark, {
        "core_customer_dim": cust,
        "core_account_dim": acct,
        "core_household": hh,
        "core_branch_dim": branch,
    })
    print(rep)

    # data quality prints, nothing fails on these yet
    null_rate_profile(cust, ["segment_cd", "region_cd", "age_yrs", "household_id"])
    null_rate_profile(acct, threshold=0.4)
    region_rollup_check(cust, branch)
    household_size_hist(hh)
    age_tenure_sanity(cust)
    line_of_business_mix(acct)
    orphan_accounts(acct, cust)
    segment_change_counts(spark, load_date)

    for t in DIM_KEYS:
        invalidate_impala(CORE + "." + t)

    # old hard-coded run, Feb close
    # run_core_dims(spark, "2025-02-28")


#####################################################################################
# DAILY: SYNTH_STAGE.stg_daily_balance -> SYNTH_CORE.core_daily_balances
#####################################################################################
def business_dates_between(spark, start_dt, end_dt):
    # Grabbing business days from the stage calendar (inclusive range)
    rows = spark.sql(f"""
        SELECT date_format(cal_date, 'yyyy-MM-dd') AS d
        FROM {STG}.stg_business_calendar
        WHERE is_business_day = 1
          AND cal_date BETWEEN '{start_dt}' AND '{end_dt}'
        ORDER BY cal_date
    """).take(400)
    return [r["d"] for r in rows]


def read_stage_balances(spark, start_dt, end_dt):
    bal = (
        spark.table(STG + ".stg_daily_balance")
        .where((F.col("business_date") >= start_dt) & (F.col("business_date") <= end_dt))
        .select("acct_id", "cust_id", "product_family", "ledger_bal", "avail_bal", "business_date")
    )
    return bal


def carry_forward(spark, bal, business_dates):
    """Fills days where an account had no stage row with its last known balance.

    Args:
        spark (SparkSession): Active session.
        bal (DataFrame): Stage balances for the month so far.
        business_dates (list): Business dates to fill, yyyy-mm-dd.

    Returns:
        DataFrame: One row per account per business date.
    """
    days = spark.createDataFrame([(d,) for d in business_dates], ["business_date"])
    accts = bal.select("acct_id", "cust_id", "product_family").dropDuplicates(["acct_id"])
    # days is at most 23 rows, spark broadcasts it on its own
    grid = accts.crossJoin(days)

    w = Window.partitionBy("acct_id").orderBy("business_date").rowsBetween(-CARRY_FORWARD_DAYS, 0)
    filled = (
        grid.join(bal.select("acct_id", "business_date", "ledger_bal", "avail_bal"),
                  ["acct_id", "business_date"], "left")
        .withColumn("ledger_bal", F.last("ledger_bal", ignorenulls=True).over(w))
        .withColumn("avail_bal", F.last("avail_bal", ignorenulls=True).over(w))
        .where(F.col("ledger_bal").isNotNull())
    )
    return filled


def add_mtd_average(df):
    # MTD average = running mean over the business days of the month so far
    w = (Window.partitionBy("acct_id", F.substring("business_date", 1, 7))
         .orderBy("business_date")
         .rowsBetween(Window.unboundedPreceding, Window.currentRow))
    out = df.withColumn("avg_bal_mtd", F.avg("ledger_bal").over(w).cast(T.DecimalType(18, 2)))
    out = out.withColumn("day_of_month_cnt", F.count("ledger_bal").over(w))
    return out


def flag_jumps(df):
    # day over day jump check, printed only
    w = Window.partitionBy("acct_id").orderBy("business_date")
    j = (
        df.withColumn("prev_bal", F.lag("ledger_bal").over(w))
        .withColumn("ratio", F.abs(F.col("ledger_bal")) / F.greatest(F.abs(F.col("prev_bal")), F.lit(1)))
        .where(F.col("ratio") > JUMP_THRESHOLD)
    )
    n = j.count()
    print("balance jumps over %sx: %s" % (JUMP_THRESHOLD, n))
    if n:
        j.select("acct_id", "business_date", "prev_bal", "ledger_bal").show(10, False)
    return n


def write_core_daily(spark, df, business_date):
    # Only the target business date is written, earlier days of the month were written by earlier runs
    sel = (
        df.where(F.col("business_date") == business_date)
        .select("cust_id", "acct_id", "product_family",
                F.col("ledger_bal").cast(T.DecimalType(18, 2)).alias("ledger_bal"),
                F.col("avail_bal").cast(T.DecimalType(18, 2)).alias("avail_bal"),
                "avg_bal_mtd", "business_date")
    )
    # sel.createOrReplaceTempView("v_core_daily_bal")
    # spark.sql("INSERT OVERWRITE TABLE " + DAILY_TARGET + " PARTITION (business_date = '" + business_date + "') "
    #           "SELECT ... FROM v_core_daily_bal")
    sel.write.insertInto(DAILY_TARGET, overwrite=True)
    print("wrote", DAILY_TARGET, business_date)


def compare_to_prior_day(spark, business_date):
    prior = date_minus_days(business_date, 1)
    prior_bd = get_most_recent_business_date(spark, prior)
    q = """
        SELECT business_date, count(*) AS acct_cnt, sum(ledger_bal) AS tot_bal
        FROM SYNTH_CORE.core_daily_balances
        WHERE business_date IN ('{0}', '{1}')
        GROUP BY business_date
    """.format(prior_bd, business_date)
    res = spark.sql(q).take(2)
    for r in res:
        print(r["business_date"], r["acct_cnt"], r["tot_bal"])
    if len(res) == 2:
        a, b = sorted(res, key=lambda x: x["business_date"])
        if a["acct_cnt"] and abs(b["acct_cnt"] - a["acct_cnt"]) / float(a["acct_cnt"]) > 0.05:
            print("WARNING: account count moved more than 5% vs", prior_bd)
    return res


def product_family_summary(final, business_date):
    # totals by product family for the ops log, compared to a simple floor
    floors = {"DDA": 1.0e6, "SAV": 5.0e5, "CD": 1.0e5}
    summ = (
        final.where(F.col("business_date") == business_date)
        .groupBy("product_family")
        .agg(F.count("acct_id").alias("acct_cnt"),
             F.sum("ledger_bal").alias("tot_ledger"),
             F.sum("avail_bal").alias("tot_avail"),
             F.avg("avg_bal_mtd").alias("mean_mtd"))
        .orderBy("product_family")
    )
    rows = summ.take(50)
    for r in rows:
        fl = floors.get(r["product_family"])
        flag = ""
        if fl is not None and r["tot_ledger"] is not None and float(r["tot_ledger"]) < fl:
            flag = "  <-- below floor"
        print("%-10s %10s %18s%s" % (r["product_family"], r["acct_cnt"], r["tot_ledger"], flag))
    return rows


def negative_balance_accounts(final, business_date, limit=20):
    # overdrawn accounts are expected on DDA only
    neg = final.where(
        (F.col("business_date") == business_date)
        & (F.col("ledger_bal") < 0)
        & (~F.col("product_family").isin("DDA", "CARD", "LOC"))
    )
    cnt = neg.count()
    if cnt:
        print("non-DDA negative balances:", cnt)
        neg.select("acct_id", "cust_id", "product_family", "ledger_bal").show(limit, False)
    return cnt


# ---- old version computed MTD in SQL directly against the target table ----
# def add_mtd_average_sql(spark, business_date):
#     start = month_start(business_date)
#     return spark.sql(f"""
#         SELECT cust_id, acct_id, product_family, ledger_bal, avail_bal,
#                avg(ledger_bal) OVER (PARTITION BY acct_id) AS avg_bal_mtd, business_date
#         FROM SYNTH_CORE.core_daily_balances
#         WHERE business_date BETWEEN '{start}' AND '{business_date}'
#     """)
# this double counted days after reruns, replaced by carry_forward + add_mtd_average


def stage_vs_core_counts(spark, business_date):
    # every stage account should land in core (carry forward can only add rows)
    stg = spark.table(STG + ".stg_daily_balance").where(F.col("business_date") == business_date) \
        .select("acct_id").distinct()
    core = spark.table(DAILY_TARGET).where(F.col("business_date") == business_date).select("acct_id").distinct()
    missing = stg.join(core, "acct_id", "left_anti").count()
    added = core.join(stg, "acct_id", "left_anti").count()
    print("stage accounts missing in core:", missing, "| carried forward into core:", added)
    if missing:
        print("WARNING: %s stage accounts did not make it to core for %s" % (missing, business_date))
    return missing, added


def mtd_window_check(final, business_date):
    """Checks that the MTD average used the right number of days.

    Args:
        final (DataFrame): Output of add_mtd_average.
        business_date (str): yyyy-mm-dd.

    Returns:
        int: Number of accounts with more days than business days so far.
    """
    rows = final.where(F.col("business_date") == business_date) \
        .agg(F.max("day_of_month_cnt").alias("mx"), F.min("day_of_month_cnt").alias("mn")).first()
    print("MTD day counts on", business_date, "min", rows["mn"], "max", rows["mx"])
    too_many = final.where(
        (F.col("business_date") == business_date)
        & (F.col("day_of_month_cnt") > int(business_date[8:10]))
    ).count()
    if too_many:
        print("WARNING: %s accounts with more MTD days than calendar days" % too_many)
    return too_many


def run_one_day(spark, business_date):
    start = month_start(business_date)
    bdays = business_dates_between(spark, start, business_date)
    if not bdays:
        print("no business days found between", start, business_date)
        return 0
    print("business days in month so far:", len(bdays))

    bal = read_stage_balances(spark, start, business_date)
    filled = carry_forward(spark, bal, bdays)
    final = add_mtd_average(filled).repartition(200, "acct_id").cache()
    print(final.count())

    flag_jumps(final)
    product_family_summary(final, business_date)
    negative_balance_accounts(final, business_date)
    mtd_window_check(final, business_date)
    write_core_daily(spark, final, business_date)
    stage_vs_core_counts(spark, business_date)
    final.unpersist()
    return len(bdays)


def run_daily(spark, start=None, end=None, skip_compare=False):
    # spark.conf.set("spark.sql.shuffle.partitions", SHUFFLE_PARTITIONS)   # set by the scheduler wrapper now
    _tag_job("daily")
    end = end or get_most_recent_business_date(spark)
    start = start or end
    print("daily balances from", start, "to", end, "period", period_from_date(end))

    dates = business_dates_between(spark, start, end)
    # dates = ["2025-07-23", "2025-07-24", "2025-07-25"]   # manual rerun
    t0 = time.time()
    for d in dates:
        print("eeeee", d)
        run_one_day(spark, d)
        if not skip_compare:
            compare_to_prior_day(spark, d)
    print("loaded %s days in %.1fs" % (len(dates), time.time() - t0))

    invalidate_impala(DAILY_TARGET)
    return dates


#####################################################################################
# MONTHLY: CORE/STAGE -> SYNTH_CORE monthly rollups
#####################################################################################
class MonthlyRollups(object):

    def __init__(self, spark, period):

        self.spark = spark

        self.period = period

        self.start, self.next_start = period_bounds(period)

        self.frames = {}


    def build_monthly_balances(self):

        # month end balance = last business day row of the month
        df = self.spark.sql(f"""
            WITH daily AS (
                SELECT cust_id, product_family, business_date,
                       sum(ledger_bal) AS bal
                FROM SYNTH_CORE.core_daily_balances
                WHERE business_date >= '{self.start}' AND business_date < '{self.next_start}'
                GROUP BY cust_id, product_family, business_date
            ),
            ranked AS (
                SELECT d.*,
                       row_number() OVER (PARTITION BY cust_id, product_family ORDER BY business_date DESC) AS rn
                FROM daily d
            )
            SELECT cust_id, product_family,
                   to_date(max(business_date)) AS month_end_dt,
                   CAST(avg(bal) AS DECIMAL(18,2)) AS avg_bal,
                   CAST(max(CASE WHEN rn = 1 THEN bal END) AS DECIMAL(18,2)) AS end_bal,
                   CAST(max(bal) AS DECIMAL(18,2)) AS max_bal,
                   CAST(min(bal) AS DECIMAL(18,2)) AS min_bal,
                   '{self.period}' AS period
            FROM ranked
            GROUP BY cust_id, product_family
        """)

        return df


    def build_txn_monthly(self):

        txn = self.spark.table("SYNTH_STAGE.stg_txn_enriched").where(F.col("txn_month") == self.period)

        out = (
            txn.groupBy("cust_id", "channel_cd")
            .agg(
                F.count("txn_id").alias("txn_cnt"),
                F.sum("txn_amt").cast("decimal(18,2)").alias("txn_amt"),
                F.sum(F.when(F.col("txn_type_cd").isin(DEBIT_TYPES), 1).otherwise(0)).alias("debit_cnt"),
                F.sum(F.when(F.col("txn_type_cd").isin(CREDIT_TYPES), 1).otherwise(0)).alias("credit_cnt"),
            )
            .where(F.col("cust_id").isNotNull())
            .withColumn("period", F.lit(self.period))
        )

        return out


    def build_product_holdings(self):

        hold = self.spark.sql(
            "SELECT h.cust_id, h.product_family, sum(h.acct_cnt) AS acct_cnt, "
            "min(h.first_open_dt) AS first_open_dt "
            "FROM SYNTH_STAGE.stg_product_holdings h "
            "WHERE h.snapshot_month = '" + self.period + "' "
            "GROUP BY h.cust_id, h.product_family"
        )

        out = (
            hold.withColumn("acct_cnt", F.col("acct_cnt").cast(ShortType()))
            .withColumn("holding_flag", F.when(F.col("acct_cnt") > 0, 1).otherwise(0))
            .withColumn("tenure_months",
                        F.floor(F.months_between(F.to_date(F.lit(self.next_start)), F.col("first_open_dt"))))
            .drop("first_open_dt")
            .withColumn("period", F.lit(self.period))
        )

        return out


    def build_revenue_monthly(self):

        bal = self.frames.get("monthly_balances")
        if bal is None:
            bal = self.spark.table(CORE + ".core_monthly_balances").where(F.col("period") == self.period)

        rate_case = "CASE " + " ".join(
            ["WHEN product_family = '%s' THEN %s" % (k, v) for k, v in NII_RATES.items()]) + " ELSE 0.0 END"

        nii = (
            bal.withColumn("rate", F.expr(rate_case))
            .withColumn("nii_amt", F.round(F.col("avg_bal") * F.col("rate") / 12, 2))
            .select("cust_id", "product_family", "nii_amt")
        )

        fee_list = ",".join("'" + x + "'" for x in FEE_TXN_TYPES)
        fees = self.spark.sql(f"""
            SELECT t.cust_id, coalesce(a.product_family, 'OTHER') AS product_family,
                   sum(abs(t.txn_amt)) AS fee_amt
            FROM SYNTH_STAGE.stg_txn_enriched t
            LEFT JOIN {CORE}.core_account_dim a ON t.acct_id = a.acct_id
            WHERE t.txn_month = '{self.period}'
              AND t.txn_type_cd IN ({fee_list})
            GROUP BY t.cust_id, coalesce(a.product_family, 'OTHER')
        """)

        rev = (
            nii.join(fees, ["cust_id", "product_family"], "full_outer")
            .fillna(0, ["nii_amt", "fee_amt"])
            .withColumn("total_rev", F.col("nii_amt") + F.col("fee_amt"))
            .withColumn("period", F.lit(self.period))
        )

        return rev


    def build_channel_usage_monthly(self):

        ev = (
            self.spark.table("SYNTH_STAGE.stg_channel_events")
            .where((F.col("event_date") >= self.start) & (F.col("event_date") < self.next_start))
            .groupBy("cust_id", "channel_cd")
            .agg(F.countDistinct("event_id").alias("session_cnt"), F.max("event_ts").alias("last_event_ts"))
        )
        txn = self.frames.get("txn_monthly")
        if txn is None:
            txn = self.build_txn_monthly()

        out = (
            ev.join(txn.select("cust_id", "channel_cd", "txn_cnt"), ["cust_id", "channel_cd"], "full_outer")
            .fillna(0, ["session_cnt", "txn_cnt"])
            .withColumn("period", F.lit(self.period))
        )

        return out


    def run(self):

        for name in ROLLUPS:
            t0 = time.time()
            df = getattr(self, "build_" + name)()
            self.frames[name] = df.cache()
            print(name, self.frames[name].count(), "rows in %.1fs" % (time.time() - t0))

        return self.frames


    def unpersist(self):

        for df in self.frames.values():
            df.unpersist()


def check_against_catalog(frames, period):
    # compare built columns with the catalog schema before writing
    problems = []
    for name, df in frames.items():
        expected = [f.name for f in get_schema(CORE + ".core_" + name).fields]
        extra = [c for c in df.columns if c not in expected]
        missing = [c for c in expected if c not in df.columns]
        if extra or missing:
            problems.append((name, extra, missing))
    print("period", period, "schema problems:", problems)
    return problems


def write_rollups(spark, frames, period):
    # every rollup goes through the catalog conform; mode overwrite = dynamic partition overwrite on period
    # frames["monthly_balances"].createOrReplaceTempView("v_monthly_bal")
    # spark.sql(f"INSERT OVERWRITE TABLE SYNTH_CORE.core_monthly_balances PARTITION (period = '{period}') "
    #           "SELECT cust_id, product_family, month_end_dt, avg_bal, end_bal, max_bal, min_bal FROM v_monthly_bal")
    for name in ROLLUPS:
        tbl = CORE + ".core_" + name
        n_cols = write_hive_table_from_schema(spark, frames[name], tbl, mode="overwrite")
        print("wrote", tbl, period, n_cols, "cols")


def balance_tie_out(spark, frames, period, tolerance=0.005):
    """Compares month end balances with the last daily balance load of the month.

    Args:
        spark (SparkSession): Active session.
        frames (dict): Rollup frames for the period.
        period (str): yyyymm.
        tolerance (float): Allowed relative difference.

    Returns:
        bool: True when the totals agree within tolerance.
    """
    mb = frames["monthly_balances"].agg(F.sum("end_bal").alias("t"), F.max("month_end_dt").alias("d")).first()
    if mb["d"] is None:
        print("no month end date for", period)
        return False
    daily = (
        spark.table(DAILY_TARGET)
        .where(F.col("business_date") == mb["d"].strftime("%Y-%m-%d"))
        .agg(F.sum("ledger_bal").alias("t"))
        .first()
    )
    a, b = float(mb["t"] or 0), float(daily["t"] or 0)
    rel = abs(a - b) / max(abs(b), 1.0)
    print("period", period, "month end", a, "daily", b, "rel diff %.5f" % rel)
    return rel <= tolerance


def channel_mix(frames, period):
    # share of transactions by channel, the digital team asks for it every month
    tm = frames["txn_monthly"]
    tot = tm.agg(F.sum("txn_cnt").alias("t")).first()["t"] or 1
    mix = (
        tm.groupBy("channel_cd").agg(F.sum("txn_cnt").alias("txn_cnt"))
        .withColumn("share", F.round(F.col("txn_cnt") / F.lit(tot), 4))
        .orderBy(F.col("txn_cnt").desc())
    )
    print("channel mix for", period)
    mix.show(20, False)
    return mix


def holdings_per_customer(frames):
    # average product families held, by holding flag (sanity only)
    ph = frames["product_holdings"]
    ph.groupBy("cust_id").agg(F.sum("holding_flag").alias("fam_cnt")) \
        .agg(F.avg("fam_cnt").alias("avg_families"), F.max("fam_cnt").alias("max_families")).show()


def revenue_trend(spark, periods):
    # Stack the per-period revenue totals into one frame for a quick trend print
    frames = []
    for p in periods:
        frames.append(
            spark.table(CORE + ".core_revenue_monthly").where(F.col("period") == p)
            .agg(F.sum("total_rev").alias("total_rev"), F.countDistinct("cust_id").alias("cust_cnt"))
            .withColumn("period", F.lit(p))
        )
    if not frames:
        return None
    trend = reduce(DF.unionByName, frames).orderBy("period")
    trend.show(len(periods), False)
    return trend


def fee_without_account(spark, period):
    # fee transactions whose account is not on core_account_dim end up under OTHER, count them
    txn = spark.table(STG + ".stg_txn_enriched").where(
        (F.col("txn_month") == period) & F.col("txn_type_cd").isin(FEE_TXN_TYPES))
    acct = spark.table(CORE + ".core_account_dim").select("acct_id")
    n = txn.join(acct, "acct_id", "left_anti").count()
    print("fee txns without an account on the dim:", n, "period", period)
    return n


@timed
def run_monthly(spark, period=None, n_periods=N_PERIODS):
    period = period or os.getenv("SYNTH_PERIOD", DEFAULT_PERIOD)
    _tag_job("monthly")
    periods = month_end_list(period, n_periods)
    print("rolling up periods:", periods)

    for p in periods:
        r = MonthlyRollups(spark, p)
        frames = r.run()
        check_against_catalog(frames, p)
        if not balance_tie_out(spark, frames, p):
            print("WARNING: month end balances do not tie to the daily load for", p)
        channel_mix(frames, p)
        holdings_per_customer(frames)
        fee_without_account(spark, p)
        write_rollups(spark, frames, p)
        r.unpersist()
        print("eeeee done", p)

    revenue_trend(spark, month_end_list(period, 6))

    for name in ROLLUPS:
        invalidate_impala(CORE + ".core_" + name)
    return periods


#####################################################################################
# dispatcher
#####################################################################################
def parse_args(argv=None):
    p = argparse.ArgumentParser(description="synthmart RAW -> STAGE -> CORE loads")
    p.add_argument("--stage", default="all", choices=["all"] + STAGES, help="which part of the pipeline to run")
    p.add_argument("--load-date", default=None, help="landing load date yyyy-mm-dd (stage, core_dims)")
    p.add_argument("--start", default=None, help="first business date to (re)load, yyyy-mm-dd (daily)")
    p.add_argument("--end", default=None, help="last business date, defaults to most recent business date (daily)")
    p.add_argument("--skip-compare", action="store_true", help="skip the prior day comparison (daily)")
    p.add_argument("--period", default=None, help="yyyymm for the monthly rollups")
    p.add_argument("--n-periods", type=int, default=N_PERIODS, help="number of periods to roll up, newest first")
    p.add_argument("--force-monthly", action="store_true", help="run the monthly rollups even when not month end")
    return p.parse_args(argv)


def main(spark, stage="all", load_date=None, start=None, end=None, skip_compare=False,
         period=None, n_periods=N_PERIODS, force_monthly=False):
    t0 = time.time()
    load_date = load_date or os.getenv("SYNTH_LOAD_DATE") or DEFAULT_LOAD_DATE
    todo = STAGES if stage == "all" else [stage]
    print("pipeline_loads stages:", todo, "load_date:", load_date)
    done = {}

    if "stage" in todo:
        done["stage"] = run_stage(spark, load_date)

    if "core_dims" in todo:
        run_core_dims(spark, load_date)
        done["core_dims"] = load_date

    if "daily" in todo:
        # a full run loads the business date the stage just landed
        end = end or done.get("stage")
        done["daily"] = run_daily(spark, start, end, skip_compare)

    if "monthly" in todo:
        if stage == "all" and not (force_monthly or _is_month_end(load_date)):
            print("not a month end (%s), skipping monthly rollups" % load_date)
        else:
            done["monthly"] = run_monthly(spark, period or period_from_date(load_date), n_periods)

    print("pipeline_loads finished in %.1f min:" % ((time.time() - t0) / 60.0), list(done))
    return done


if __name__ == "__main__":
    args = parse_args()
    # sizing from the old stage_loads job, the biggest of the four
    spark = generate_spark_instance(total_memory=200, total_vcpu=16, app_name="synthmart-pipeline-loads")
    main(spark, args.stage, args.load_date, args.start, args.end, args.skip_compare,
         args.period, args.n_periods, args.force_monthly)
    spark.stop()
