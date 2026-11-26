"""Channel pivot of the daily transaction summary for the last N days."""

from pyspark.sql import functions as F

from synthmart.common import table_names as tn
from synthmart.common.constants import CHANNELS
from synthmart.common.date_utils import lookback
from synthmart.common.job_base import run_job
from synthmart.common.paths import export_path

JOB_NAME = "pivot_reports"
INPUTS = [tn.MART_AGG_DAILY_TXN_SUMMARY]
OUTPUTS = ["/data/curated/exports/channel_pivot"]

DAYS = 28


def pivot_columns(channels=CHANNELS):
    """Explicit pivot values avoid an extra distinct() job on the driver."""
    return sorted(set(channels))


def transform(summary, run_date, days=DAYS):
    window = summary.filter(F.col("txn_date").between(lookback(run_date, days - 1), run_date))
    return (window.groupBy("txn_date")
            .pivot("channel", pivot_columns())
            .agg(F.sum("amount_base_sum"))
            .fillna(0)
            .orderBy("txn_date"))


def run(spark, run_date, dry_run=False):
    pivoted = transform(spark.table(tn.MART_AGG_DAILY_TXN_SUMMARY), run_date)
    if not dry_run:
        pivoted.coalesce(1).write.mode("overwrite").option("header", "true").csv(
            export_path("channel_pivot", run_date))
    return None


if __name__ == "__main__":
    run_job(JOB_NAME, run, __doc__)
