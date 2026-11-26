"""Stage bureau score deliveries: synth_raw.bureau_scores_raw -> synth_stage.bureau_scores_stg.

Deliveries arrive as Parquet partitioned by batch_id ("bureau_YYYYMMDD").
Only the most recent report per customer within a batch is kept.
"""

from pyspark.sql import functions as F

from synthmart.common import table_names as tn
from synthmart.common.dataframe_utils import dedupe_latest
from synthmart.common.hive_utils import insert_overwrite
from synthmart.common.job_base import run_job

JOB_NAME = "ingest_bureau_scores"
INPUTS = [tn.RAW_BUREAU_SCORES]
OUTPUTS = [tn.STG_BUREAU_SCORES]

MIN_SCORE, MAX_SCORE = 300, 900


def batch_id_for(run_date):
    return "bureau_" + run_date.replace("-", "")


def transform(raw_df):
    return dedupe_latest(
        raw_df
        .filter(F.col("bureau_score").between(MIN_SCORE, MAX_SCORE))
        .withColumn("score_band", F.upper(F.trim("score_band")))
        .withColumn("inquiry_count_6m", F.coalesce(F.col("inquiry_count_6m"), F.lit(0)))
        .withColumn("delinquency_flags", F.coalesce(F.col("delinquency_flags"), F.array().cast("array<string>")))
        .withColumn("report_date", F.to_date("report_date")),
        ["customer_id"], "report_date")


def run(spark, run_date, dry_run=False):
    batch_id = batch_id_for(run_date)
    raw = spark.table(tn.RAW_BUREAU_SCORES).where(F.col("batch_id") == batch_id)
    staged = transform(raw)
    insert_overwrite(spark, staged, tn.STG_BUREAU_SCORES, dry_run=dry_run)
    return None if dry_run else staged.count()


if __name__ == "__main__":
    run_job(JOB_NAME, run, __doc__)
