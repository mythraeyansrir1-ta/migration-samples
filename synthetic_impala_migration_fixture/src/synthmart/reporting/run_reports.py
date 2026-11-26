"""Reporting entry point: daily extracts every day, the monthly pack at month end."""

from synthmart.common.date_utils import is_month_end
from synthmart.common.job_base import run_job
from synthmart.common.logging_utils import get_logger
from synthmart.reporting import (csv_exporter, dashboard_extract, executive_kpis, monthly_pack,
                                 reconciliation_report)

JOB_NAME = "run_reports"
LOG = get_logger(__name__)

DAILY = [executive_kpis, csv_exporter, reconciliation_report, dashboard_extract]
MONTHLY = [monthly_pack]


def plan(run_date, force_monthly=False):
    steps = list(DAILY)
    if force_monthly or is_month_end(run_date):
        steps += MONTHLY
    return steps


def run(spark, run_date, dry_run=False):
    for module in plan(run_date):
        LOG.info("report step %s", module.JOB_NAME)
        module.run(spark, run_date, dry_run=dry_run)
    return None


if __name__ == "__main__":
    run_job(JOB_NAME, run, __doc__)
