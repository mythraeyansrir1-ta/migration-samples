"""Build all marts for a business date in dependency order, then refresh Impala.

Entry point for the Oozie marts workflow (dags/wf_marts_impala.xml).
"""

from synthmart.analytics import (application_funnel, collections_watchlist, customer_360_builder,
                                 daily_txn_summary, merchant_rankings, portfolio_summary,
                                 product_performance)
from synthmart.common import table_names as tn
from synthmart.common.date_utils import is_month_end
from synthmart.common.impala_utils import refresh_tables
from synthmart.common.job_base import run_job
from synthmart.common.logging_utils import get_logger

JOB_NAME = "run_marts"
LOG = get_logger(__name__)

DAILY = [daily_txn_summary, portfolio_summary, collections_watchlist, customer_360_builder]
MONTHLY = [merchant_rankings, product_performance, application_funnel]

REFRESH_AFTER = [tn.MART_AGG_DAILY_TXN_SUMMARY, tn.MART_RISK_PORTFOLIO_SUMMARY,
                 tn.MART_COLLECTIONS_WATCHLIST, tn.MART_MERCHANT_RANKINGS]


def plan(run_date, force_monthly=False):
    steps = list(DAILY)
    if force_monthly or is_month_end(run_date):
        steps.extend(MONTHLY)
    return steps


def run(spark, run_date, dry_run=False):
    for module in plan(run_date):
        LOG.info("mart step %s", module.JOB_NAME)
        module.run(spark, run_date, dry_run=dry_run)
    refresh_tables(REFRESH_AFTER, dry_run=dry_run)
    return None


if __name__ == "__main__":
    run_job(JOB_NAME, run, __doc__)
