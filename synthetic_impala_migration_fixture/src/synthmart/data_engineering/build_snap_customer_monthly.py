"""Build the month-end customer snapshot synth_core.snap_customer_monthly.

Runs every day from the coordinator but only writes on the last calendar day
of the month.
"""

from pyspark.sql import functions as F

from synthmart.common import table_names as tn
from synthmart.common.date_utils import is_month_end, lookback, month_key
from synthmart.common.hive_utils import insert_overwrite
from synthmart.common.job_base import run_job
from synthmart.common.logging_utils import get_logger

JOB_NAME = "build_snap_customer_monthly"
INPUTS = [tn.CORE_SNAP_ACCOUNT_DAILY, tn.CORE_FACT_TRANSACTION, tn.CORE_FACT_INTERACTION]
OUTPUTS = [tn.CORE_SNAP_CUSTOMER_MONTHLY]

LOG = get_logger(__name__)
WINDOW_DAYS = 30


def window_bounds(run_date, days=WINDOW_DAYS):
    """(exclusive start, inclusive end) of the trailing window."""
    return lookback(run_date, days), run_date


def transform(accounts, txns, interactions, run_date):
    acct = accounts.groupBy("customer_sk").agg(
        F.sum(F.when(F.col("status") == "ACTIVE", 1).otherwise(0)).cast("int").alias("active_accounts"),
        F.sum("balance").cast("decimal(18,2)").alias("total_balance"),
        F.sum("credit_limit").cast("decimal(18,2)").alias("total_limit"))
    txn = txns.groupBy("customer_sk").agg(
        F.count("txn_id").cast("int").alias("txn_count_30d"),
        F.sum("amount_base").cast("decimal(18,2)").alias("txn_amount_30d"))
    inter = interactions.groupBy("customer_sk").agg(F.count("interaction_id").cast("int").alias("interaction_count_30d"))
    return (acct.join(txn, "customer_sk", "left").join(inter, "customer_sk", "left")
                .fillna(0, subset=["txn_count_30d", "interaction_count_30d"])
                .withColumn("snapshot_month", F.lit(month_key(run_date))))


def run(spark, run_date, dry_run=False):
    if not is_month_end(run_date):
        LOG.info("%s is not a month end; nothing to do", run_date)
        return 0
    start, end = window_bounds(run_date)
    accounts = spark.table(tn.CORE_SNAP_ACCOUNT_DAILY).where(F.col("snapshot_date") == run_date)
    txns = spark.table(tn.CORE_FACT_TRANSACTION).where((F.col("txn_date") > start) & (F.col("txn_date") <= end))
    inter = spark.table(tn.CORE_FACT_INTERACTION).where((F.col("event_date") > start) & (F.col("event_date") <= end))
    snap = transform(accounts, txns, inter, run_date)
    insert_overwrite(spark, snap, tn.CORE_SNAP_CUSTOMER_MONTHLY, dry_run=dry_run)
    return None if dry_run else snap.count()


if __name__ == "__main__":
    run_job(JOB_NAME, run, __doc__)
