"""Detect missing daily partitions over a lookback window."""

from synthmart.common import table_names as tn
from synthmart.common.date_utils import date_range, lookback
from synthmart.common.job_base import run_job
from synthmart.common.logging_utils import get_logger

JOB_NAME = "partition_health"
INPUTS = [tn.CORE_FACT_TRANSACTION, tn.CORE_SNAP_ACCOUNT_DAILY, tn.FEAT_TXN_VELOCITY,
          tn.MART_AGG_DAILY_TXN_SUMMARY, tn.AUDIT_JOB_RUN_LOG]
OUTPUTS = []

LOG = get_logger(__name__)
LOOKBACK_DAYS = 14


def parse_show_partitions(lines):
    """'txn_date=2024-03-30' / 'a=1/b=2' -> first partition value."""
    values = []
    for line in lines:
        first = line.split("/")[0]
        if "=" in first:
            values.append(first.split("=", 1)[1])
    return values


def missing_dates(partition_values, start, end):
    present = set(partition_values)
    return [d for d in date_range(start, end) if d not in present]


def check_table(spark, table, run_date, days=LOOKBACK_DAYS):
    lines = [r[0] for r in spark.sql("SHOW PARTITIONS %s" % table).collect()]
    return missing_dates(parse_show_partitions(lines), lookback(run_date, days - 1), run_date)


def run(spark, run_date, dry_run=False):
    gaps = {}
    for table in INPUTS:
        missing = check_table(spark, table, run_date)
        if missing:
            gaps[table] = missing
            LOG.warning("%s missing partitions: %s", table, ", ".join(missing))
    return len(gaps)


if __name__ == "__main__":
    run_job(JOB_NAME, run, __doc__)
