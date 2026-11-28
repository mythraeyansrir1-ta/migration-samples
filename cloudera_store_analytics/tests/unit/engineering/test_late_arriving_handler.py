"""Unit tests for engineering.late_arriving_handler."""
import datetime

import pytest

from store_analytics.common.exceptions import ConfigError
from store_analytics.engineering.late_arriving_handler import (
    ARRIVAL_CLASS_COL,
    BEYOND_WINDOW,
    FUTURE,
    LATE,
    LateArrivingHandler,
    ON_TIME,
    UNDATED,
)

RUN_DATE = datetime.date(2024, 1, 15)


@pytest.fixture
def receipts(spark):
    rows = [
        ("TS01012024011500012", "2024-01-15", "2024-01-15"),
        ("TS01022024011400002", "2024-01-14", "2024-01-15"),
        ("TS01032024011000007", "2024-01-10", "2024-01-15"),
        ("TS01042024010100003", "2024-01-01", "2024-01-15"),
        ("TS01092024011600001", "2024-01-16", "2024-01-15"),
        ("TS01122024011500099", None, "2024-01-15"),
    ]
    return spark.createDataFrame(rows, "txn_id STRING, business_dt STRING, ingest_dt STRING")


def test_window_from_config(job_config):
    handler = LateArrivingHandler(None, job_config)
    assert handler.window_days == 7
    assert handler.window_start(RUN_DATE) == datetime.date(2024, 1, 8)
    assert LateArrivingHandler(None, job_config, window_days=3).window_start("2024-01-15") == \
        datetime.date(2024, 1, 12)


def test_invalid_window_is_rejected(job_config):
    with pytest.raises(ConfigError):
        LateArrivingHandler(None, job_config, window_days=-1)
    with pytest.raises(ConfigError):
        LateArrivingHandler(None, job_config.with_overrides({"business.late_arrival_window_days": "a week"}))


@pytest.mark.spark
def test_classify(spark, job_config, receipts):
    classified = LateArrivingHandler(spark, job_config).classify(receipts, "business_dt", RUN_DATE)
    result = dict((r["txn_id"], (r[ARRIVAL_CLASS_COL], r["arrival_lag_days"])) for r in classified.collect())
    assert result["TS01012024011500012"] == (ON_TIME, 0)
    assert result["TS01022024011400002"] == (LATE, 1)
    assert result["TS01032024011000007"] == (LATE, 5)
    assert result["TS01042024010100003"] == (BEYOND_WINDOW, 14)
    assert result["TS01092024011600001"] == (FUTURE, -1)
    assert result["TS01122024011500099"][0] == UNDATED


@pytest.mark.spark
def test_split_on_time_and_late(spark, job_config, receipts):
    on_time, late = LateArrivingHandler(spark, job_config).split_on_time_and_late(receipts, "business_dt", RUN_DATE)
    assert [r["txn_id"] for r in on_time.collect()] == ["TS01012024011500012"]
    assert sorted(r["txn_id"] for r in late.collect()) == ["TS01022024011400002", "TS01032024011000007"]
    assert on_time.columns == receipts.columns


@pytest.mark.spark
def test_beyond_and_within_window(spark, job_config, receipts):
    handler = LateArrivingHandler(spark, job_config)
    beyond = handler.beyond_window(receipts, "business_dt", RUN_DATE)
    assert sorted(r[ARRIVAL_CLASS_COL] for r in beyond.collect()) == [BEYOND_WINDOW, FUTURE, UNDATED]
    within = handler.within_window(receipts, "business_dt", RUN_DATE, window_days=2)
    assert within.count() == 2


@pytest.mark.spark
def test_affected_and_late_partitions(spark, job_config, receipts):
    handler = LateArrivingHandler(spark, job_config)
    assert handler.affected_partitions(receipts, "business_dt", RUN_DATE) == \
        ["2024-01-10", "2024-01-14", "2024-01-15"]
    assert handler.affected_partitions(receipts, "business_dt", RUN_DATE, window_days=1) == \
        ["2024-01-14", "2024-01-15"]
    assert handler.late_partitions(receipts, "business_dt", RUN_DATE) == ["2024-01-10", "2024-01-14"]


@pytest.mark.spark
def test_flag_late_arrivals_on_date_column(spark, job_config):
    df = spark.createDataFrame([(datetime.date(2024, 1, 14),), (datetime.date(2024, 1, 15),), (None,)], "d DATE")
    flagged = LateArrivingHandler(spark, job_config).flag_late_arrivals(df, "d", RUN_DATE)
    assert [r["is_late_arrival"] for r in flagged.orderBy("d").collect()] == [False, True, False]


def test_partition_predicate():
    assert LateArrivingHandler.partition_predicate("sale_dt", ["2024-01-15", datetime.date(2024, 1, 14)]) == \
        "sale_dt IN ('2024-01-14', '2024-01-15')"
    assert LateArrivingHandler.partition_predicate("sale_dt", []) == "1 = 0"


@pytest.mark.spark
def test_rewrite_frame_replaces_keys_and_drops_previous_attempt(spark, job_config):
    schema = "txn_id STRING, total STRING, ingest_dt STRING"
    existing = spark.createDataFrame([("T1", "old", "2024-01-14"), ("T2", "keep", "2024-01-14"),
                                      ("T3", "rerun", "2024-01-15")], schema)
    incoming = spark.createDataFrame([("T1", "new", "2024-01-15")], schema)
    merged = LateArrivingHandler(spark, job_config).rewrite_frame(existing, incoming, ["txn_id"],
                                                                  drop_existing_where="ingest_dt = '2024-01-15'")
    assert sorted((r["txn_id"], r["total"]) for r in merged.collect()) == [("T1", "new"), ("T2", "keep")]
    with pytest.raises(ConfigError):
        LateArrivingHandler(spark, job_config).rewrite_frame(existing, incoming, [])


@pytest.mark.spark
def test_summarize_and_metrics(spark, job_config, receipts):
    handler = LateArrivingHandler(spark, job_config)
    summary = handler.summarize(receipts, "business_dt", RUN_DATE)
    assert (summary.total, summary.on_time, summary.late, summary.beyond_window, summary.future,
            summary.undated) == (6, 1, 2, 1, 1, 1)
    assert list(summary.late_dates) == ["2024-01-01", "2024-01-10", "2024-01-14"]
    assert summary.max_lag_days == 14
    metrics = handler.summary_metrics(summary)
    assert metrics["late_arrival.late_rows"] == 2
    assert metrics["late_arrival.late_dates"] == "2024-01-01,2024-01-10,2024-01-14"


@pytest.mark.spark
def test_record_audit_writes_json_when_enabled(spark, job_config, receipts):
    written = {}

    class RecordingClient(object):
        def write_json(self, path, payload):
            written[path] = payload

    handler = LateArrivingHandler(spark, job_config)
    summary = handler.summarize(receipts, "business_dt", RUN_DATE)
    assert handler.record_audit("stage_pos_transactions", summary, hdfs_client=RecordingClient()) is None

    enabled = LateArrivingHandler(spark, job_config.with_overrides({"late_arrival.audit_enabled": True}))
    path = enabled.record_audit("stage_pos_transactions", summary, hdfs_client=RecordingClient())
    assert path.endswith("/late_arrivals/stage_pos_transactions/20240115.json")
    assert written[path]["late"] == 2
