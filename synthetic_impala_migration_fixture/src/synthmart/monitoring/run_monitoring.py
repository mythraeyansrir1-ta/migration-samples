"""Hourly monitoring entry point (dags/wf_monitoring.xml)."""

from synthmart.common.job_base import run_job
from synthmart.common.logging_utils import get_logger
from synthmart.monitoring import (alerting, dq_runner, drift_monitor, freshness_checker, job_monitor,
                                  partition_health, sla_tracker)

JOB_NAME = "run_monitoring"
LOG = get_logger(__name__)

CHECKS = [job_monitor, freshness_checker, partition_health, sla_tracker]
DAILY_ONLY = [dq_runner, drift_monitor]


def run(spark, run_date, dry_run=False, include_daily=False):
    findings = {}
    for module in CHECKS + (DAILY_ONLY if include_daily else []):
        try:
            findings[module.JOB_NAME] = module.run(spark, run_date, dry_run=dry_run)
        except Exception as err:
            LOG.error("check %s failed: %s", module.JOB_NAME, err)
            findings[module.JOB_NAME] = "ERROR"
    failing = [k for k, v in findings.items() if v == "ERROR"]
    stale = findings.get(freshness_checker.JOB_NAME)
    alert = alerting.build_alert("synthmart monitoring", alerting.severity_for(failing, stale),
                                 findings, run_date)
    alerting.send(alert, dry_run=dry_run)
    return len(failing)


if __name__ == "__main__":
    run_job(JOB_NAME, run, __doc__)
