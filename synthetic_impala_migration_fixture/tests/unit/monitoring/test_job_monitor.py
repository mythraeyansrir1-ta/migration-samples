import datetime as dt

import pytest

pytest.importorskip("pyspark")

from synthmart.common import table_names as tn  # noqa: E402
from synthmart.monitoring import job_monitor as jm  # noqa: E402


def test_contract():
    assert jm.INPUTS == [tn.AUDIT_VW_LATEST_JOB_STATUS, tn.AUDIT_JOB_RUN_LOG]


def test_duration_and_classify():
    start = dt.datetime(2024, 4, 1, 1, 0)
    assert jm.duration_minutes(start, start + dt.timedelta(hours=2)) == 120.0
    assert jm.duration_minutes(start, None) is None
    assert jm.classify("FAILED", 1) == "FAILED"
    assert jm.classify("RUNNING", None) == "IN_PROGRESS"
    assert jm.classify("SUCCEEDED", 500) == "SLOW"
    assert jm.classify("SUCCEEDED", 10) == "OK"


def test_failure_counts(spark, run_date):
    log = spark.createDataFrame(
        [("a", "FAILED", "2024-03-30"), ("a", "FAILED", "2024-03-31"), ("a", "FAILED", "2024-03-01"),
         ("b", "SUCCEEDED", "2024-03-31")],
        "job_name string, status string, run_date string")
    rows = {r.job_name: r.failures_7d for r in jm.failure_counts(log, run_date).collect()}
    assert rows == {"a": 2}
