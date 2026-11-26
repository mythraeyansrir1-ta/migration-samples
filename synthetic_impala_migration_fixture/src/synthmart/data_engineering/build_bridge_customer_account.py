"""Build the customer/account bridge synth_core.bridge_customer_account."""

from pyspark.sql import functions as F

from synthmart.common import table_names as tn
from synthmart.common.hive_utils import insert_overwrite
from synthmart.common.job_base import run_job

JOB_NAME = "build_bridge_customer_account"
INPUTS = [tn.CORE_DIM_ACCOUNT, tn.CORE_DIM_CUSTOMER]
OUTPUTS = [tn.CORE_BRIDGE_CUSTOMER_ACCOUNT]

PRIMARY = "PRIMARY"


def transform(accounts, customers):
    cust = customers.filter("is_current").select("customer_id", "customer_sk")
    return (accounts.join(cust, "customer_id", "inner")
                    .select("customer_sk", "account_sk",
                            F.lit(PRIMARY).alias("relationship_type"),
                            F.col("effective_from").alias("valid_from"),
                            F.col("effective_to").alias("valid_to"))
                    .dropDuplicates(["customer_sk", "account_sk", "valid_from"]))


def run(spark, run_date, dry_run=False):
    bridge = transform(spark.table(tn.CORE_DIM_ACCOUNT), spark.table(tn.CORE_DIM_CUSTOMER))
    insert_overwrite(spark, bridge, tn.CORE_BRIDGE_CUSTOMER_ACCOUNT, dry_run=dry_run)
    return None if dry_run else bridge.count()


if __name__ == "__main__":
    run_job(JOB_NAME, run, __doc__)
