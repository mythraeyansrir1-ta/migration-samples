"""Build the daily account snapshot synth_core.snap_account_daily.

days_past_due is carried forward from the previous snapshot: it increments
while an account is delinquent (over limit, FROZEN or CHARGED_OFF) and resets
to zero otherwise. The previous partition is read straight from its HDFS
folder to avoid Spark's read-while-overwrite check on the same table.
"""

from pyspark.sql import functions as F

from synthmart.common import table_names as tn
from synthmart.common.catalog_columns import HDFS_LOCATIONS
from synthmart.common.date_utils import lookback
from synthmart.common.hive_utils import insert_overwrite
from synthmart.common.job_base import run_job
from synthmart.common.paths import partition_path

JOB_NAME = "build_snap_account_daily"
INPUTS = [tn.CORE_DIM_ACCOUNT, tn.STG_ACCOUNTS, tn.CORE_DIM_PRODUCT, tn.CORE_DIM_CUSTOMER,
          tn.CORE_SNAP_ACCOUNT_DAILY]
OUTPUTS = [tn.CORE_SNAP_ACCOUNT_DAILY]

DELINQUENT_STATUSES = ("FROZEN", "CHARGED_OFF")


def next_dpd(prev_dpd, delinquent):
    return (prev_dpd or 0) + 1 if delinquent else 0


def utilization(balance, limit):
    if not limit:
        return None
    return round(float(balance or 0) / float(limit), 4)


def transform(accounts, balances, products, customers, previous, run_date):
    acct = accounts.filter("is_current").select("account_sk", "account_id", "customer_id", "product_code",
                                                 "credit_limit", "status")
    bal = balances.select("account_id", F.col("current_balance").alias("balance"))
    prev = previous.select("account_sk", F.col("days_past_due").alias("_prev_dpd"))
    df = (acct.join(bal, "account_id", "left")
              .join(F.broadcast(products.select("product_code", "product_sk")), "product_code", "left")
              .join(customers.filter("is_current").select("customer_id", "customer_sk"), "customer_id", "left")
              .join(prev, "account_sk", "left"))
    delinquent = (F.col("balance") > F.col("credit_limit")) | F.col("status").isin(*DELINQUENT_STATUSES)
    return (df.withColumn("balance", F.coalesce("balance", F.lit(0)).cast("decimal(18,2)"))
              .withColumn("utilization",
                          F.when(F.col("credit_limit") > 0,
                                 F.round(F.col("balance") / F.col("credit_limit"), 4).cast("double")))
              .withColumn("days_past_due",
                          F.when(delinquent, F.coalesce("_prev_dpd", F.lit(0)) + 1).otherwise(0).cast("int"))
              .withColumn("snapshot_date", F.lit(run_date)))


def read_previous(spark, run_date):
    path = partition_path(HDFS_LOCATIONS[tn.CORE_SNAP_ACCOUNT_DAILY], snapshot_date=lookback(run_date, 1))
    try:
        return spark.read.parquet(path)
    except Exception:  # first run or missing day
        return spark.createDataFrame([], "account_sk BIGINT, days_past_due INT")


def run(spark, run_date, dry_run=False):
    balances = spark.table(tn.STG_ACCOUNTS).where(F.col("load_date") == run_date)
    snap = transform(spark.table(tn.CORE_DIM_ACCOUNT), balances, spark.table(tn.CORE_DIM_PRODUCT),
                     spark.table(tn.CORE_DIM_CUSTOMER), read_previous(spark, run_date), run_date)
    insert_overwrite(spark, snap, tn.CORE_SNAP_ACCOUNT_DAILY, dry_run=dry_run)
    return None if dry_run else snap.count()


if __name__ == "__main__":
    run_job(JOB_NAME, run, __doc__)
