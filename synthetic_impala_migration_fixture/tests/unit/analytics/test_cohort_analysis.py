import datetime as dt

import pytest

pytest.importorskip("pyspark")

from synthmart.analytics import cohort_analysis as job  # noqa: E402


def test_outputs_are_export_paths():
    assert job.OUTPUTS == ["/data/curated/exports/cohorts"]


def test_pure_helpers():
    assert job.cohort_label("2023-11-05") == "2023-11"
    assert job.cohort_label(None) == "UNKNOWN"
    assert job.retention_share(3, 4) == 0.75
    assert job.retention_share(1, 0) == 0.0


def test_transform(spark, run_date):
    accounts = spark.createDataFrame(
        [(1, dt.date(2023, 1, 10), True), (2, dt.date(2023, 1, 20), True), (3, dt.date(2023, 2, 1), True)],
        "account_sk bigint, open_date date, is_current boolean")
    snapshot = spark.createDataFrame([(1, "ACTIVE", run_date), (3, "CLOSED", run_date)],
                                     "account_sk bigint, status string, snapshot_date string")
    rows = {r.cohort_month: r for r in job.transform(accounts, snapshot, run_date).collect()}
    assert rows["2023-01"].cohort_size == 2
    assert rows["2023-01"].retention == 0.5
    assert rows["2023-02"].active_accounts == 0
