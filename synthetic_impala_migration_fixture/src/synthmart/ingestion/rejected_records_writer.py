"""Write rejected landing rows into synth_stage.rejected_records.

Rows are stored as JSON payloads so that any source shape fits one table. The
job entry point replays files that operators drop into the quarantine folder.
"""

from pyspark.sql import functions as F

from synthmart.common import table_names as tn
from synthmart.common.hive_utils import append_into
from synthmart.common.job_base import run_job

JOB_NAME = "rejected_records_writer"
INPUTS = ["/data/landing/_quarantine"]
OUTPUTS = [tn.STG_REJECTED_RECORDS]

QUARANTINE_ROOT = "/data/landing/_quarantine"
MAX_PAYLOAD_CHARS = 8000


def to_reject_frame(df, source_name, run_date, reason):
    return (df.select(F.to_json(F.struct(*[F.col(c) for c in df.columns])).alias("record_payload"))
              .withColumn("record_payload", F.substring("record_payload", 1, MAX_PAYLOAD_CHARS))
              .withColumn("reject_reason", F.lit(reason))
              .withColumn("rejected_ts", F.current_timestamp())
              .withColumn("load_date", F.lit(run_date))
              .withColumn("source_name", F.lit(source_name)))


def write_rejects(spark, df, source_name, run_date, reason, dry_run=False):
    frame = to_reject_frame(df, source_name, run_date, reason)
    return append_into(spark, frame, tn.STG_REJECTED_RECORDS, dry_run=dry_run)


def transform(lines_df, run_date):
    """Quarantine files are '<source>\\t<payload>' text lines."""
    parts = F.split(F.col("value"), "\t")
    return (lines_df
            .select(parts.getItem(0).alias("source_name"), parts.getItem(1).alias("record_payload"))
            .withColumn("reject_reason", F.lit("manual quarantine"))
            .withColumn("rejected_ts", F.current_timestamp())
            .withColumn("load_date", F.lit(run_date)))


def run(spark, run_date, dry_run=False):
    lines = spark.read.text("%s/load_date=%s" % (QUARANTINE_ROOT, run_date))
    out = append_into(spark, transform(lines, run_date), tn.STG_REJECTED_RECORDS, dry_run=dry_run)
    return None if dry_run else out.count()


if __name__ == "__main__":
    run_job(JOB_NAME, run, __doc__)
