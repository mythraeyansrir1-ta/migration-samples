"""Stage interaction events: synth_raw.interactions_raw -> synth_stage.interactions_stg.

The raw table is partitioned by event_date (not load_date), so the run date is
the event date being processed.
"""

from pyspark.sql import functions as F

from synthmart.common import table_names as tn
from synthmart.common.constants import INTERACTION_TYPES
from synthmart.common.dataframe_utils import dedupe_latest
from synthmart.common.job_base import run_job
from synthmart.ingestion.base_ingestor import BaseIngestor

JOB_NAME = "ingest_interactions"
INPUTS = [tn.RAW_INTERACTIONS]
OUTPUTS = [tn.STG_INTERACTIONS, tn.STG_REJECTED_RECORDS]

MAX_DURATION_SECONDS = 4 * 3600


def clamp_sentiment(value):
    if value is None:
        return None
    return max(-1.0, min(1.0, float(value)))


def transform(raw_df, run_date):
    itype = F.upper(F.trim("interaction_type"))
    return dedupe_latest(
        raw_df
        .withColumn("event_ts", F.to_timestamp("event_ts"))
        .withColumn("channel", F.upper("channel"))
        .withColumn("interaction_type",
                    F.when(itype.isin(*INTERACTION_TYPES), itype).otherwise(F.lit("OTHER")))
        .withColumn("duration_seconds",
                    F.when(F.col("duration_seconds") > MAX_DURATION_SECONDS, MAX_DURATION_SECONDS)
                     .otherwise(F.col("duration_seconds")).cast("int"))
        .withColumn("sentiment_score", F.greatest(F.lit(-1.0), F.least(F.lit(1.0), F.col("sentiment_score"))))
        .withColumn("tags", F.expr("array_distinct(transform(tags, t -> lower(trim(t))))"))
        .withColumn("event_date", F.lit(run_date)),
        ["interaction_id"], "event_ts")


class InteractionsIngestor(BaseIngestor):
    source = "interactions"

    def to_stage(self, df, run_date):
        return transform(df, run_date)


def run(spark, run_date, dry_run=False):
    return InteractionsIngestor().ingest(spark, run_date, dry_run=dry_run)


if __name__ == "__main__":
    run_job(JOB_NAME, run, __doc__)
