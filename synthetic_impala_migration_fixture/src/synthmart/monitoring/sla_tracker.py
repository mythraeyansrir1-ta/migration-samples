"""Track job completion against delivery SLAs (local time HH:MM on the day after run_date)."""

import datetime as dt

from pyspark.sql import functions as F

from synthmart.common import table_names as tn
from synthmart.common.date_utils import parse_date
from synthmart.common.job_base import run_job
from synthmart.common.logging_utils import get_logger

JOB_NAME = "sla_tracker"
INPUTS = [tn.AUDIT_JOB_RUN_LOG]
OUTPUTS = []

LOG = get_logger(__name__)

SLAS = {
    "ingest_runner": "03:00",
    "run_core_build": "05:00",
    "run_feature_build": "06:00",
    "run_scoring": "06:30",
    "run_marts": "07:30",
    "run_reports": "08:00",
}


def deadline(run_date, hhmm):
    hour, minute = [int(x) for x in hhmm.split(":")]
    day = parse_date(run_date) + dt.timedelta(days=1)
    return dt.datetime(day.year, day.month, day.day, hour, minute)


def breaches(finish_times, run_date, slas=None):
    """finish_times: {job_name: datetime or None} -> {job_name: minutes late or 'MISSING'}."""
    slas = slas or SLAS
    out = {}
    for job, hhmm in sorted(slas.items()):
        finished = finish_times.get(job)
        limit = deadline(run_date, hhmm)
        if finished is None:
            out[job] = "MISSING"
        elif finished > limit:
            out[job] = int((finished - limit).total_seconds() // 60)
    return out


def finish_times(spark, run_date):
    rows = (spark.table(tn.AUDIT_JOB_RUN_LOG)
            .filter((F.col("run_date") == run_date) & (F.col("status") == "SUCCEEDED"))
            .groupBy("job_name").agg(F.max("end_ts").alias("end_ts"))
            .collect())
    return {r.job_name: r.end_ts for r in rows}


def run(spark, run_date, dry_run=False):
    late = breaches(finish_times(spark, run_date), run_date)
    for job, minutes in late.items():
        LOG.warning("SLA breach %s: %s", job, minutes)
    return len(late)


if __name__ == "__main__":
    run_job(JOB_NAME, run, __doc__)
