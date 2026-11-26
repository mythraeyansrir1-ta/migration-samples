"""Stage the daily accounts extract: synth_raw.accounts_raw -> synth_stage.accounts_stg."""

from pyspark.sql import functions as F

from synthmart.common import table_names as tn
from synthmart.common.dataframe_utils import add_ingest_columns, dedupe_latest
from synthmart.common.job_base import run_job
from synthmart.ingestion.base_ingestor import BaseIngestor

JOB_NAME = "ingest_accounts"
INPUTS = [tn.RAW_ACCOUNTS]
OUTPUTS = [tn.STG_ACCOUNTS, tn.STG_REJECTED_RECORDS]

HASH_COLS = ["account_id", "customer_id", "product_code", "branch_code", "open_date",
             "close_date", "status", "credit_limit", "currency_code"]
DATE_FORMAT = "yyyy-MM-dd"


def normalize_status(value):
    if value is None:
        return None
    value = value.strip().upper().replace(" ", "_")
    return {"OPEN": "ACTIVE", "CLOSE": "CLOSED"}.get(value, value)


def transform(raw_df, run_date):
    status = F.upper(F.regexp_replace(F.trim(F.col("status")), " ", "_"))
    df = (raw_df
          .withColumn("open_date", F.to_date("open_date", DATE_FORMAT))
          .withColumn("close_date", F.to_date(F.when(F.trim("close_date") != "", F.col("close_date")), DATE_FORMAT))
          .withColumn("status", F.when(status == "OPEN", "ACTIVE").when(status == "CLOSE", "CLOSED").otherwise(status))
          .withColumn("credit_limit", F.col("credit_limit").cast("decimal(18,2)"))
          .withColumn("current_balance", F.col("current_balance").cast("decimal(18,2)"))
          .withColumn("currency_code", F.upper(F.coalesce(F.col("currency_code"), F.lit("USD"))))
          .withColumn("load_date", F.lit(run_date)))
    df = dedupe_latest(df, ["account_id"], "open_date")
    return add_ingest_columns(df, HASH_COLS)


class AccountsIngestor(BaseIngestor):
    source = "accounts"

    def to_stage(self, df, run_date):
        return transform(df, run_date)


def run(spark, run_date, dry_run=False):
    return AccountsIngestor().ingest(spark, run_date, dry_run=dry_run)


if __name__ == "__main__":
    run_job(JOB_NAME, run, __doc__)
