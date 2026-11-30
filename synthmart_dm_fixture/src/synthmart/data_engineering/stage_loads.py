"""RAW -> STAGE loads for the synthmart data mart.

Runs once per business day after the landing feeds arrive. Every loader below
owns exactly one SYNTH_STAGE table and is safe to rerun for the same load date.
"""
import os, sys, time
import datetime

from pyspark.sql import DataFrame as DF, SparkSession
from pyspark.sql import Window
import pyspark.sql.functions as F
from pyspark.sql.types import ShortType

from sparkprofile.create_spark_instance import generate_spark_instance
from lakeio.io import write_hive_table_from_schema, invalidate_impala
from hive_apply import apply_hive
from synthmart.data_engineering.utils import (
    get_most_recent_business_date,
    date_minus_days,
    period_from_date,
    timed,
)
import pyspark.sql.functions as F


RAW = "SYNTH_RAW"
STG = "SYNTH_STAGE"

# Creating variables
DEFAULT_LOAD_DATE = "2025-07-27"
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


def set_stage_conf(spark):
    # needed for INSERT OVERWRITE ... PARTITION with dynamic partition columns
    spark.conf.set("hive.exec.dynamic.partition", "true")
    spark.conf.set("hive.exec.dynamic.partition.mode", "nonstrict")


def latest_partition(spark, table, part_col="load_date"):
    # Grabbing the max partition value so reruns pick up the newest drop
    row = spark.sql("SELECT max(" + part_col + ") AS mx FROM " + table).first()
    return row["mx"] if row else None


@timed
def load_stg_customer(spark, load_date):
    lower = date_minus_days(load_date, LOOKBACK_DAYS)
    df = spark.sql(f"""
        SELECT cust_id, first_nm, last_nm, birth_dt, segment_cd, branch_id,
               open_dt, status_cd, zip5,
               row_number() OVER (PARTITION BY cust_id ORDER BY load_date DESC, open_dt DESC) AS rn
        FROM SYNTH_RAW.raw_customer_master
        WHERE load_date BETWEEN '{lower}' AND '{load_date}'
    """)
    df = df.filter(F.col("rn") == 1).drop("rn")

    cleaned = (
        df.withColumn("full_nm", F.trim(F.concat_ws(" ", F.initcap("first_nm"), F.initcap("last_nm"))))
        .withColumn("age_yrs",
                    F.floor(F.months_between(F.lit(load_date), F.col("birth_dt")) / 12).cast(ShortType()))
        .withColumn("tenure_months", F.months_between(F.lit(load_date), F.col("open_dt")).cast("int"))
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
    enriched.write.mode("overwrite").insertInto("SYNTH_STAGE.stg_txn_enriched")
    return enriched


@timed
def load_stg_loan_position(spark, business_date, acct):
    ln = spark.sql(f"SELECT * FROM {RAW}.raw_loan_txn WHERE to_date(txn_ts) <= '{business_date}'")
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
                    F.round(F.col("int_paid") / F.greatest(F.col("principal_bal"), F.lit(1.0)) * 100, 3).cast("float"))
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
    spark.sql(f"""
        SELECT a_user_id, cust_id, role_cd, assign_start_dt, assign_end_dt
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
        print(tbl, len(frame.columns), "missing:", missing)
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


def _is_month_end(load_date):
    d = datetime.datetime.strptime(load_date, "%Y-%m-%d").date()
    nxt = d + datetime.timedelta(days=1)
    return nxt.month != d.month


def main(spark, load_date=None):
    set_stage_conf(spark)
    t0 = time.time()
    load_date = load_date or os.getenv("SYNTH_LOAD_DATE") or DEFAULT_LOAD_DATE
    business_date = get_most_recent_business_date(spark, load_date)
    print("load_date:", load_date, "business_date:", business_date)

    apply_hive(spark, database=STG, tables=["stg_customer", "stg_account", "stg_daily_balance",
                                            "stg_txn_enriched", "stg_loan_position", "stg_card_position",
                                            "stg_channel_events", "stg_product_holdings", "stg_rm_portfolio",
                                            "stg_business_calendar"])

    # calendar first, the business date lookup for downstream jobs depends on it
    load_stg_business_calendar(spark)

    acct = dedup_accounts(spark, load_date)
    print(acct.count())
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
        # month end: downstream monthly_rollups picks up stg_product_holdings for the period
        print("month end load ->", period_from_date(load_date))

    # last = latest_partition(spark, "SYNTH_STAGE.stg_customer")
    # print("latest stg_customer partition", last)
    print("stage loads finished in %.1f min" % ((time.time() - t0) / 60.0))


if __name__ == "__main__":
    spark = generate_spark_instance(total_memory=120, total_vcpu=8, app_name="synthmart-stage-loads")
    load_date = sys.argv[1] if len(sys.argv) > 1 else None
    main(spark, load_date)
    spark.stop()
