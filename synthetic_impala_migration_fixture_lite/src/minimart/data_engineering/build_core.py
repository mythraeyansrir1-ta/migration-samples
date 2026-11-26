"""Build synth_core dimensions, facts and the daily account snapshot for one business date.

Order matters: type-2 dimensions first (d_customer, d_account), then type-1 dimensions, then
facts and the snapshot that look up surrogate keys from the current dimension rows.
"""

import calendar
import datetime as dt

from pyspark.sql import Window
from pyspark.sql import functions as F

from minimart.common import tables as tn
from minimart.common.settings import days_back
from minimart.common.spark_utils import get_spark, row_hash
from minimart.common.sql_io import insert_overwrite, job_args, run_job

JOB_NAME = "build_core"
INPUTS = [tn.STG_CUST_PROFILE, tn.STG_ACCT_MASTER, tn.STG_PRODUCT_REF, tn.STG_MERCHANT_REF,
          tn.STG_TXN_EVENTS, tn.STG_LOAN_APP, tn.CORE_D_CUSTOMER, tn.CORE_D_ACCOUNT]
OUTPUTS = [tn.CORE_D_CUSTOMER, tn.CORE_D_ACCOUNT, tn.CORE_D_PRODUCT, tn.CORE_D_MERCHANT, tn.CORE_D_CALENDAR,
           tn.CORE_F_TXN, tn.CORE_F_LOAN_APP, tn.CORE_S_ACCOUNT_DAILY]

FX_TO_USD = {"USD": 1.0, "EUR": 1.08, "GBP": 1.27, "CAD": 0.73, "AUD": 0.66}
DPD_BY_STATUS = {"OPEN": 0, "CLOSED": 0, "ARREARS_30": 30, "ARREARS_60": 60, "ARREARS_90": 90}
OPEN_END = dt.date(9999, 12, 31)


def status_to_dpd(status):
    return DPD_BY_STATUS.get((status or "").upper(), 0)


def calendar_rows(start, end):
    """Pure list of d_calendar rows between two ISO dates (inclusive)."""
    d = dt.datetime.strptime(start, "%Y-%m-%d").date()
    stop = dt.datetime.strptime(end, "%Y-%m-%d").date()
    rows = []
    while d <= stop:
        last = calendar.monthrange(d.year, d.month)[1]
        rows.append((int(d.strftime("%Y%m%d")), d, d.year, (d.month - 1) // 3 + 1, d.month,
                     d.strftime("%Y-%m"), d.isoweekday(), d.isoweekday() >= 6, d.day == last))
        d += dt.timedelta(days=1)
    return rows


def scd2(current, incoming, natural_key, key_col, hash_cols, run_dt):
    """Type-2 merge: expire changed current rows, append new versions with fresh surrogate keys."""
    expire_dt = F.to_date(F.lit(days_back(run_dt, 1)))
    cur = current.withColumn("_h", row_hash(hash_cols))
    inc = incoming.withColumn("_h", row_hash(hash_cols))
    live = cur.filter("is_current")
    changed = (inc.alias("i").join(live.select(natural_key, "_h").alias("c"), natural_key, "left")
                  .filter(F.col("c._h").isNull() | (F.col("c._h") != F.col("i._h")))
                  .select("i.*"))
    changed_keys = changed.select(natural_key).withColumn("_chg", F.lit(True))
    kept = (cur.join(changed_keys, natural_key, "left")
               .withColumn("valid_to", F.when(F.col("_chg") & F.col("is_current"), expire_dt)
                           .otherwise(F.col("valid_to")))
               .withColumn("is_current", F.when(F.col("_chg"), F.lit(False)).otherwise(F.col("is_current")))
               .drop("_chg"))
    max_key = current.agg(F.coalesce(F.max(key_col), F.lit(0))).first()[0]
    w = Window.orderBy(natural_key)
    new_rows = (changed.withColumn(key_col, (F.row_number().over(w) + F.lit(max_key)).cast("bigint"))
                       .withColumn("valid_from", F.to_date(F.lit(run_dt)))
                       .withColumn("valid_to", F.lit(OPEN_END))
                       .withColumn("is_current", F.lit(True)))
    cols = [c for c in current.columns]
    # The target is also the source: cut lineage so insertInto can overwrite it.
    return kept.select(*cols).unionByName(new_rows.select(*cols)).localCheckpoint()


def build_d_customer(spark, run_dt):
    stg = (spark.table(tn.STG_CUST_PROFILE).filter(F.col("load_dt") == run_dt)
           .withColumn("primary_phone", F.col("phones").getItem(0)))
    return scd2(spark.table(tn.CORE_D_CUSTOMER), stg, "cust_no", "cust_key",
                ["display_name", "email_masked", "tier", "addr.postcode"], run_dt)


def build_d_account(spark, run_dt):
    stg = spark.table(tn.STG_ACCT_MASTER).filter(F.col("load_dt") == run_dt)
    return scd2(spark.table(tn.CORE_D_ACCOUNT), stg, "acct_no", "acct_key",
                ["cust_no", "product_cd", "acct_status", "limit_amt", "closed_on"], run_dt)


def build_d_product(spark):
    return spark.table(tn.STG_PRODUCT_REF).withColumn("product_key", F.crc32("product_cd").cast("bigint"))


def build_d_merchant(spark):
    return spark.table(tn.STG_MERCHANT_REF).withColumn("merchant_key", F.crc32("merchant_cd").cast("bigint"))


def current(spark, table, cols):
    return F.broadcast(spark.table(table).filter("is_current").select(*cols))


def build_f_txn(spark, run_dt):
    fx = spark.createDataFrame(list(FX_TO_USD.items()), ["ccy", "usd_rate"])
    txn = spark.table(tn.STG_TXN_EVENTS).filter(F.col("txn_dt") == run_dt).cache()
    out = (txn.join(current(spark, tn.CORE_D_ACCOUNT, ["acct_no", "acct_key", "cust_no"]), "acct_no", "left")
              .join(current(spark, tn.CORE_D_CUSTOMER, ["cust_no", "cust_key"]), "cust_no", "left")
              .join(F.broadcast(spark.table(tn.CORE_D_MERCHANT).select("merchant_cd", "merchant_key")),
                    "merchant_cd", "left")
              .join(F.broadcast(fx), "ccy", "left")
              .withColumn("amt_local", F.col("amt"))
              .withColumn("amt_usd", (F.col("amt") * F.coalesce("usd_rate", F.lit(1.0))).cast("decimal(18,2)")))
    return out


def build_f_loan_app(spark, run_dt):
    apps = spark.table(tn.STG_LOAN_APP).filter(F.col("load_dt") == run_dt)
    secs = F.unix_timestamp("decided_at") - F.unix_timestamp("submitted_at")
    return (apps.join(current(spark, tn.CORE_D_CUSTOMER, ["cust_no", "cust_key"]), "cust_no", "left")
                .join(F.broadcast(spark.table(tn.CORE_D_PRODUCT).select("product_cd", "product_key")),
                      "product_cd", "left")
                .withColumn("decision_hrs", secs / 3600.0)
                .withColumn("app_dt", F.date_format("submitted_at", "yyyy-MM-dd")))


def build_s_account_daily(spark, run_dt):
    dpd = F.udf(status_to_dpd, "int")
    stg = spark.table(tn.STG_ACCT_MASTER).filter(F.col("load_dt") == run_dt).drop("limit_amt")
    return (stg.join(current(spark, tn.CORE_D_ACCOUNT, ["acct_no", "acct_key", "limit_amt"]), "acct_no")
               .join(current(spark, tn.CORE_D_CUSTOMER, ["cust_no", "cust_key"]), "cust_no", "left")
               .join(F.broadcast(spark.table(tn.CORE_D_PRODUCT).select("product_cd", "product_key")),
                     "product_cd", "left")
               .withColumn("utilisation", F.when(F.col("limit_amt") > 0, F.col("balance_amt") / F.col("limit_amt")))
               .withColumn("dpd", dpd("acct_status"))
               .withColumn("snap_dt", F.lit(run_dt)))


def run(spark, run_dt, dry_run=False):
    cal = spark.createDataFrame(calendar_rows("2015-01-01", "2030-12-31"), tn.columns(tn.CORE_D_CALENDAR))
    steps = [
        (build_d_customer(spark, run_dt), tn.CORE_D_CUSTOMER),
        (build_d_account(spark, run_dt), tn.CORE_D_ACCOUNT),
        (build_d_product(spark), tn.CORE_D_PRODUCT),
        (build_d_merchant(spark), tn.CORE_D_MERCHANT),
        (cal, tn.CORE_D_CALENDAR),
    ]
    for df, table in steps:
        insert_overwrite(spark, df, table, dry_run)
    facts = [(build_f_txn(spark, run_dt), tn.CORE_F_TXN),
             (build_f_loan_app(spark, run_dt), tn.CORE_F_LOAN_APP),
             (build_s_account_daily(spark, run_dt), tn.CORE_S_ACCOUNT_DAILY)]
    rows = 0
    for df, table in facts:
        out = insert_overwrite(spark, df, table, dry_run)
        rows += 0 if dry_run else out.count()
    return rows


def main(argv=None):
    args = job_args(argv, __doc__)
    run_job(get_spark(JOB_NAME), JOB_NAME, args.run_dt, run, args.dry_run)


if __name__ == "__main__":
    main()
