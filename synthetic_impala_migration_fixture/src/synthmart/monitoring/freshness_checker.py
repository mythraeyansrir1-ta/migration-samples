"""Check that each partitioned table has a partition for the expected date."""

from synthmart.common import table_names as tn
from synthmart.common.date_utils import parse_date
from synthmart.common.hive_utils import latest_partition
from synthmart.common.job_base import run_job
from synthmart.common.logging_utils import get_logger

JOB_NAME = "freshness_checker"
INPUTS = [tn.STG_TRANSACTIONS, tn.CORE_FACT_TRANSACTION, tn.CORE_SNAP_ACCOUNT_DAILY, tn.FEAT_STORE_WIDE,
          tn.FEAT_MODEL_SCORES, tn.MART_AGG_DAILY_TXN_SUMMARY, tn.MART_COLLECTIONS_WATCHLIST]
OUTPUTS = []

LOG = get_logger(__name__)

# allowed lag in days per table (monthly tables are checked elsewhere)
ALLOWED_LAG_DAYS = {table: 0 for table in INPUTS}
ALLOWED_LAG_DAYS[tn.STG_TRANSACTIONS] = 1


def lag_days(latest, run_date):
    if latest is None:
        return None
    return (parse_date(run_date) - parse_date(latest)).days


def evaluate(latest_by_table, run_date, allowed=None):
    allowed = allowed or ALLOWED_LAG_DAYS
    stale = {}
    for table, latest in sorted(latest_by_table.items()):
        lag = lag_days(latest, run_date)
        if lag is None or lag > allowed.get(table, 0):
            stale[table] = lag
    return stale


def run(spark, run_date, dry_run=False):
    latest = {table: latest_partition(spark, table) for table in INPUTS}
    stale = evaluate(latest, run_date)
    for table, lag in stale.items():
        LOG.warning("%s is stale (lag=%s days)", table, lag)
    return len(stale)


if __name__ == "__main__":
    run_job(JOB_NAME, run, __doc__)
