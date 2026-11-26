"""Build the type-2 account dimension synth_core.dim_account.

Balances change daily and are deliberately excluded from the change hash;
they live in synth_core.snap_account_daily instead.
"""

from pyspark.sql import functions as F

from synthmart.common import table_names as tn
from synthmart.common.dataframe_utils import record_hash
from synthmart.common.hive_utils import insert_overwrite
from synthmart.common.job_base import run_job
from synthmart.data_engineering.build_dim_customer import disable_bucketing_checks
from synthmart.data_engineering.scd2 import apply_scd2, materialize

JOB_NAME = "build_dim_account"
INPUTS = [tn.STG_ACCOUNTS, tn.CORE_DIM_ACCOUNT]
OUTPUTS = [tn.CORE_DIM_ACCOUNT]

TRACKED_COLS = ["customer_id", "product_code", "branch_code", "open_date", "close_date",
                "status", "credit_limit", "currency_code"]


def prepare_incoming(stage_df):
    return (stage_df
            .withColumn("record_hash", record_hash(TRACKED_COLS))
            .select("account_id", *TRACKED_COLS + ["record_hash"]))


def transform(existing, stage_df, run_date):
    # dim_account has no record_hash column: recompute it on the current versions
    existing_hashed = existing.withColumn("record_hash", record_hash(TRACKED_COLS))
    merged = apply_scd2(existing_hashed, prepare_incoming(stage_df), "account_id", "account_sk", run_date)
    return merged.drop("record_hash")


def run(spark, run_date, dry_run=False):
    stage = spark.table(tn.STG_ACCOUNTS).where(F.col("load_date") == run_date)
    result = transform(spark.table(tn.CORE_DIM_ACCOUNT), stage, run_date)
    if dry_run:
        insert_overwrite(spark, result, tn.CORE_DIM_ACCOUNT, dry_run=True)
        return None
    disable_bucketing_checks(spark)
    result = materialize(spark, result, JOB_NAME)
    insert_overwrite(spark, result, tn.CORE_DIM_ACCOUNT)
    return result.count()


if __name__ == "__main__":
    run_job(JOB_NAME, run, __doc__)
