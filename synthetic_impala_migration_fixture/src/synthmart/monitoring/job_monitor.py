"""Report failed and long-running jobs from the audit log."""

from pyspark.sql import functions as F

from synthmart.common import table_names as tn
from synthmart.common.job_base import run_job
from synthmart.common.logging_utils import get_logger

JOB_NAME = "job_monitor"
INPUTS = [tn.AUDIT_VW_LATEST_JOB_STATUS, tn.AUDIT_JOB_RUN_LOG]
OUTPUTS = []

LOG = get_logger(__name__)
LONG_RUNNING_MINUTES = 180


def duration_minutes(start_ts, end_ts):
    if start_ts is None or end_ts is None:
        return None
    return (end_ts - start_ts).total_seconds() / 60.0


def classify(status, minutes, limit=LONG_RUNNING_MINUTES):
    if status == "FAILED":
        return "FAILED"
    if status == "RUNNING":
        return "IN_PROGRESS"
    if minutes is not None and minutes > limit:
        return "SLOW"
    return "OK"


def failure_counts(run_log, run_date, days=7):
    return (run_log.filter(F.col("run_date") > F.date_format(F.date_sub(F.lit(run_date), days), "yyyy-MM-dd"))
            .filter(F.col("status") == "FAILED")
            .groupBy("job_name").agg(F.count(F.lit(1)).alias("failures_7d")))


def summarize(spark, run_date):
    latest = spark.table(tn.AUDIT_VW_LATEST_JOB_STATUS).collect()
    issues = []
    for row in latest:
        state = classify(row.status, duration_minutes(row.start_ts, row.end_ts))
        if state != "OK":
            issues.append((row.job_name, state))
    repeat = failure_counts(spark.table(tn.AUDIT_JOB_RUN_LOG), run_date).filter("failures_7d >= 3").collect()
    return issues, [(r.job_name, r.failures_7d) for r in repeat]


def run(spark, run_date, dry_run=False):
    issues, repeat = summarize(spark, run_date)
    for job, state in issues:
        LOG.warning("job %s is %s", job, state)
    for job, count in repeat:
        LOG.warning("job %s failed %d times in 7 days", job, count)
    return len(issues)


if __name__ == "__main__":
    run_job(JOB_NAME, run, __doc__)
