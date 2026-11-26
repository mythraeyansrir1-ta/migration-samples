"""Stage customer profiles: synth_raw.customers_raw (JSON) -> synth_stage.customers_stg.

E-mail addresses are masked with the shared Python UDF before they leave the
landing zone; phone numbers are normalised with a Spark 2.4 higher-order function.
"""

from pyspark.sql import functions as F

from synthmart.common import table_names as tn
from synthmart.common.dataframe_utils import add_ingest_columns, dedupe_latest
from synthmart.common.job_base import run_job
from synthmart.common.udfs import mask_email_udf
from synthmart.ingestion.base_ingestor import BaseIngestor

JOB_NAME = "ingest_customers"
INPUTS = [tn.RAW_CUSTOMERS]
OUTPUTS = [tn.STG_CUSTOMERS, tn.STG_REJECTED_RECORDS]

HASH_COLS = ["customer_id", "first_name", "last_name", "birth_year", "email_masked", "segment"]
PHONE_CLEANUP = "transform(phone_numbers, p -> regexp_replace(p, '[^0-9+]', ''))"
VALID_SEGMENTS = ("MASS", "AFFLUENT", "PRIVATE", "SMALL_BUSINESS", "STUDENT")


def clean_segment(value):
    value = (value or "").strip().upper()
    return value if value in VALID_SEGMENTS else "UNKNOWN"


def transform(raw_df, run_date):
    segment = F.upper(F.trim(F.col("segment")))
    df = (raw_df
          .withColumn("first_name", F.initcap(F.trim("first_name")))
          .withColumn("last_name", F.initcap(F.trim("last_name")))
          .withColumn("email_masked", mask_email_udf(F.col("email")))
          .withColumn("phone_numbers", F.expr(PHONE_CLEANUP))
          .withColumn("segment", F.when(segment.isin(*VALID_SEGMENTS), segment).otherwise(F.lit("UNKNOWN")))
          .withColumn("created_ts", F.to_timestamp("created_ts"))
          .withColumn("load_date", F.lit(run_date))
          .drop("email"))
    df = dedupe_latest(df, ["customer_id"], "created_ts")
    return add_ingest_columns(df, HASH_COLS)


class CustomersIngestor(BaseIngestor):
    source = "customers"

    def to_stage(self, df, run_date):
        return transform(df, run_date)


def run(spark, run_date, dry_run=False):
    return CustomersIngestor().ingest(spark, run_date, dry_run=dry_run)


if __name__ == "__main__":
    run_job(JOB_NAME, run, __doc__)
