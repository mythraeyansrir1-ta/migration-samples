"""Rebuild fact_transaction partitions touched by late-arriving batches.

A batch ingested today can carry transactions dated several days back. Those
txn_date partitions are found in the stage table and the fact is rebuilt for
each of them.
"""

from pyspark.sql import functions as F

from synthmart.common import table_names as tn
from synthmart.common.date_utils import date_range, lookback
from synthmart.common.job_base import run_job
from synthmart.common.logging_utils import get_logger
from synthmart.data_engineering import build_fact_transaction

JOB_NAME = "late_arriving_handler"
INPUTS = [tn.STG_TRANSACTIONS]
OUTPUTS = [tn.CORE_FACT_TRANSACTION]

LOG = get_logger(__name__)
LOOKBACK_DAYS = 7


def window_dates(run_date, days=LOOKBACK_DAYS):
    """Dates strictly before run_date that may receive late rows."""
    return date_range(lookback(run_date, days), lookback(run_date, 1))


def late_partitions(spark, run_date, days=LOOKBACK_DAYS):
    candidates = window_dates(run_date, days)
    rows = (spark.table(tn.STG_TRANSACTIONS)
            .where(F.col("txn_date").isin(*candidates))
            .where(F.to_date("ingest_ts") == F.lit(run_date))
            .select("txn_date").distinct()
            .collect())
    return sorted(r.txn_date for r in rows)


def run(spark, run_date, dry_run=False):
    dates = late_partitions(spark, run_date)
    LOG.info("late partitions for %s: %s", run_date, dates or "none")
    return build_fact_transaction.run_for_dates(spark, dates, dry_run=dry_run)


if __name__ == "__main__":
    run_job(JOB_NAME, run, __doc__)
