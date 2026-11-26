"""Build synth_core.fact_transaction for one business date.

Joins staged transactions (all batches for the txn_date) to the current
account / customer versions, the merchant dimension (broadcast) and the FX
rates of the day, then dynamic-partition overwrites the txn_date partition.
"""

from pyspark.sql import functions as F

from synthmart.common import table_names as tn
from synthmart.common.dataframe_utils import dedupe_latest
from synthmart.common.hive_utils import insert_overwrite
from synthmart.common.job_base import run_job
from synthmart.data_engineering.currency_conversion import base_rates, to_base

JOB_NAME = "build_fact_transaction"
INPUTS = [tn.STG_TRANSACTIONS, tn.CORE_DIM_ACCOUNT, tn.CORE_DIM_CUSTOMER, tn.CORE_DIM_MERCHANT, tn.STG_FX_RATES]
OUTPUTS = [tn.CORE_FACT_TRANSACTION]

REVERSAL_TYPES = ("REVERSAL",)


def is_reversal(txn_type):
    return (txn_type or "").upper() in REVERSAL_TYPES


def transform(txns, accounts, customers, merchants, fx):
    txns = dedupe_latest(txns, ["txn_id"], "ingest_ts")
    acct = (accounts.filter("is_current")
            .select("account_id", "account_sk", "customer_id"))
    cust = customers.filter("is_current").select("customer_id", "customer_sk")
    merch = merchants.select("merchant_id", "merchant_sk")
    df = (txns.join(acct, "account_id", "left")
              .join(cust, "customer_id", "left")
              .join(F.broadcast(merch), "merchant_id", "left"))
    df = to_base(df.withColumnRenamed("amount", "amount_local"), base_rates(fx),
                 "amount_local", "currency_code", "amount_base", "txn_ts")
    return (df.withColumn("is_reversal", F.col("txn_type").isin(*REVERSAL_TYPES))
              .withColumnRenamed("batch_id", "load_batch_id"))


def run(spark, run_date, dry_run=False):
    txns = spark.table(tn.STG_TRANSACTIONS).where(F.col("txn_date") == run_date)
    fx = spark.table(tn.STG_FX_RATES).where(F.col("load_date") == run_date)
    fact = transform(txns, spark.table(tn.CORE_DIM_ACCOUNT), spark.table(tn.CORE_DIM_CUSTOMER),
                     spark.table(tn.CORE_DIM_MERCHANT), fx)
    fact = fact.repartition(16, "txn_date")
    insert_overwrite(spark, fact, tn.CORE_FACT_TRANSACTION, dry_run=dry_run)
    return None if dry_run else fact.count()


def run_for_dates(spark, dates, dry_run=False):
    return sum(run(spark, d, dry_run=dry_run) or 0 for d in dates)


if __name__ == "__main__":
    run_job(JOB_NAME, run, __doc__)
