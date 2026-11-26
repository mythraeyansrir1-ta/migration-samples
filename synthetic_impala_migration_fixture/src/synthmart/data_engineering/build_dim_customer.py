"""Build the type-2 customer dimension synth_core.dim_customer.

The dimension is a bucketed ORC table (16 buckets on customer_id). Spark 2.4
cannot produce Hive-compatible bucket files, so bucketing enforcement is
switched off for the write - the files Spark writes are NOT bucketed.
"""

from pyspark.sql import functions as F

from synthmart.common import table_names as tn
from synthmart.common.dataframe_utils import dedupe_latest, record_hash
from synthmart.common.hive_utils import insert_overwrite
from synthmart.common.job_base import run_job
from synthmart.data_engineering.scd2 import apply_scd2, materialize

JOB_NAME = "build_dim_customer"
INPUTS = [tn.STG_CUSTOMERS, tn.CORE_DIM_CUSTOMER]
OUTPUTS = [tn.CORE_DIM_CUSTOMER]

ATTRIBUTE_COLS = ["full_name", "birth_year", "email_masked", "primary_phone", "address", "segment"]


def full_name(first, last):
    return " ".join(p for p in (first, last) if p) or None


def prepare_incoming(stage_df):
    df = (stage_df
          .withColumn("full_name", F.concat_ws(" ", "first_name", "last_name"))
          .withColumn("primary_phone", F.col("phone_numbers").getItem(0)))
    df = dedupe_latest(df, ["customer_id"], "created_ts")
    hashed = [c for c in ATTRIBUTE_COLS if c != "address"] + ["address.postal_code", "address.region"]
    return (df.withColumn("record_hash", record_hash(hashed))
              .select("customer_id", *ATTRIBUTE_COLS + ["record_hash"]))


def transform(existing, stage_df, run_date):
    return apply_scd2(existing, prepare_incoming(stage_df), "customer_id", "customer_sk", run_date)


def disable_bucketing_checks(spark):
    spark.sql("SET hive.enforce.bucketing=false")
    spark.sql("SET hive.enforce.sorting=false")


def run(spark, run_date, dry_run=False):
    stage = spark.table(tn.STG_CUSTOMERS).where(F.col("load_date") == run_date)
    result = transform(spark.table(tn.CORE_DIM_CUSTOMER), stage, run_date)
    if dry_run:
        insert_overwrite(spark, result, tn.CORE_DIM_CUSTOMER, dry_run=True)
        return None
    disable_bucketing_checks(spark)
    result = materialize(spark, result, JOB_NAME)
    insert_overwrite(spark, result, tn.CORE_DIM_CUSTOMER)
    return result.count()


if __name__ == "__main__":
    run_job(JOB_NAME, run, __doc__)
