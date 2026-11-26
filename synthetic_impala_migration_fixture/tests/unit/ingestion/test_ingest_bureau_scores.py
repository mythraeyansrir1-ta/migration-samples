import datetime as dt

import pytest

pytest.importorskip("pyspark")

from synthmart.ingestion import ingest_bureau_scores as job  # noqa: E402


def test_batch_id_for():
    assert job.batch_id_for("2024-03-31") == "bureau_20240331"


def test_transform_keeps_latest_valid_report(spark):
    raw = spark.createDataFrame(
        [("C1", 700, "b", 1, ["late_30"], "2024-03-01"),
         ("C1", 720, "b", None, None, "2024-03-20"),
         ("C2", 150, "e", 0, [], "2024-03-20")],
        "customer_id string, bureau_score int, score_band string, inquiry_count_6m int, "
        "delinquency_flags array<string>, report_date string")
    rows = job.transform(raw).collect()
    assert len(rows) == 1
    assert rows[0].bureau_score == 720
    assert rows[0].report_date == dt.date(2024, 3, 20)
    assert rows[0].inquiry_count_6m == 0
    assert rows[0].delinquency_flags == []
