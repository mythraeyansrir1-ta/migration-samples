import datetime as dt

import pytest

pytest.importorskip("pyspark")

from synthmart.monitoring import sla_tracker as sla  # noqa: E402


def test_deadline_is_next_day():
    assert sla.deadline("2024-03-31", "05:00") == dt.datetime(2024, 4, 1, 5, 0)


def test_breaches():
    slas = {"a": "03:00", "b": "05:00", "c": "06:00"}
    finished = {"a": dt.datetime(2024, 4, 1, 3, 45), "b": dt.datetime(2024, 4, 1, 4, 0)}
    assert sla.breaches(finished, "2024-03-31", slas) == {"a": 45, "c": "MISSING"}


def test_finish_times(spark, run_date, monkeypatch):
    spark.createDataFrame(
        [("run_marts", "SUCCEEDED", run_date, dt.datetime(2024, 4, 1, 7, 0)),
         ("run_marts", "SUCCEEDED", run_date, dt.datetime(2024, 4, 1, 7, 30)),
         ("run_reports", "FAILED", run_date, dt.datetime(2024, 4, 1, 8, 0))],
        "job_name string, status string, run_date string, end_ts timestamp").createOrReplaceTempView("jrl")
    monkeypatch.setattr(sla.tn, "AUDIT_JOB_RUN_LOG", "jrl")
    assert sla.finish_times(spark, run_date) == {"run_marts": dt.datetime(2024, 4, 1, 7, 30)}
