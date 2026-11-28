"""Tests for store_analytics.ingestion.inventory_snapshot_ingest (fixed width, store completeness)."""
import datetime
import os

import pytest

from sa_testkit import sample_rows
from sa_testkit.spark_helpers import stub_job_io

from store_analytics.common import hive_utils
from store_analytics.common.constants import STATUS_PARTIAL, STATUS_SUCCESS
from store_analytics.common.table_registry import Tables
from store_analytics.ingestion import inventory_snapshot_ingest as isi
from store_analytics.ingestion.inventory_snapshot_ingest import InventorySnapshotIngestJob

LANDING = "/data/synthmart/landing/inventory_snapshot/20240115/WMS_INV_SNAP_20240115.txt"
RAW_DIR = "/data/synthmart/raw/inventory_snapshot/snapshot_dt=2024-01-15"
LINE = "S0101SKU0000101000002300000240000012000000300000242024-01-15 04:00:00STORE"


@pytest.fixture
def registered(monkeypatch):
    calls = []
    monkeypatch.setattr(hive_utils, "add_partition",
                        lambda spark, table, spec, location=None, if_not_exists=True:
                        calls.append((table, dict(spec), location)))
    return calls


@pytest.fixture
def config(job_config, fake_hdfs):
    return job_config.with_overrides({"ingestion.local_fs_root": fake_hdfs.root})


def test_layout_covers_74_characters():
    assert sum(length for _, _, length in isi.FIXED_WIDTH_LAYOUT) == isi.RECORD_LENGTH == 74
    position = 1
    for _, start, length in isi.FIXED_WIDTH_LAYOUT:
        assert start == position
        position += length


def test_parse_fixed_width_line():
    record = isi.parse_fixed_width_line(LINE + "\r\n")
    assert record["store_id"] == "S0101"
    assert record["on_hand_qty"] == 23
    assert record["on_order_qty"] == 24
    assert record["safety_stock_qty"] == 24
    assert record["snapshot_ts"] == datetime.datetime(2024, 1, 15, 4, 0)
    assert record["location_type"] == "STORE"
    raw = isi.parse_fixed_width_line(LINE, typed=False)
    assert raw["on_hand_qty"] == "0000023"
    with pytest.raises(ValueError):
        isi.parse_fixed_width_line(LINE[:-1])


def test_format_round_trip_and_negative_stock():
    record = isi.parse_fixed_width_line(LINE)
    assert isi.format_fixed_width_record(record) == LINE
    record.update(store_id="DC01", location_type="DC", on_hand_qty=-12)
    text = isi.format_fixed_width_record(record)
    assert len(text) == 74 and text[15:22] == "-000012" and text.startswith("DC01 ")
    assert isi.parse_fixed_width_line(text)["on_hand_qty"] == -12
    assert isi.available_qty({"on_hand_qty": 5, "reserved_qty": 9}) == 0


def test_sample_file_parses(sample_data_dir):
    path = os.path.join(str(sample_data_dir), "landing", "inventory_snapshot", "20240115", "WMS_INV_SNAP_20240115.txt")
    with open(path) as handle:
        records = [isi.parse_fixed_width_line(line) for line in handle if line.strip()]
    assert len(records) == 178
    assert set(r["location_type"] for r in records) == {"STORE", "DC"}


def test_snapshot_load_with_missing_store(spark, config, fake_hdfs, registered, run_date):
    text = sample_rows.landing_files("inventory_snapshot")["WMS_INV_SNAP_20240115.txt"]
    dc_line = isi.format_fixed_width_record(dict(isi.parse_fixed_width_line(LINE), store_id="DC01",
                                                 location_type="DC", on_hand_qty=5000))
    short_line = LINE[:60]
    fake_hdfs.write_file(LANDING, text + dc_line + "\n" + short_line + "\n")
    config = config.with_overrides({"feeds.inventory_snapshot.min_expected_records": 10,
                                    "feeds.inventory_snapshot.max_reject_pct": 5.0})
    job = InventorySnapshotIngestJob(spark, config, run_date)
    stores = sample_rows.dim_store_rows() + [dict(sample_rows.dim_store_rows()[0], store_id="S0110", store_sk=110)]
    stub_job_io(job, {Tables.DIM_STORE: stores})
    result = job.run()
    assert result.status == STATUS_PARTIAL, result.error  # S0110 missing = 1 of 7 active stores
    metrics = result.metrics
    assert metrics["rejects_by_reason"] == {"MALFORMED_RECORD": 1}
    assert metrics["dc_positions"] == 1
    assert metrics["missing_stores"] == 1
    assert metrics["expected_stores"] == 7
    assert metrics["stockout_positions"] >= 0
    assert registered == [(Tables.RAW_INVENTORY_SNAPSHOT, {"snapshot_dt": "2024-01-15"},
                           "hdfs://nameservice1" + RAW_DIR)]
    assert fake_hdfs.exists(RAW_DIR + "/WMS_INV_SNAP_20240115.txt")


def test_snapshot_rules(spark, config, run_date):
    job = InventorySnapshotIngestJob(spark, config, run_date)
    good = isi.parse_fixed_width_line(LINE)
    lines = [
        LINE,
        isi.format_fixed_width_record(dict(good, store_id="X0101")),
        isi.format_fixed_width_record(dict(good, location_type="DC")),
        isi.format_fixed_width_record(dict(good, snapshot_ts=datetime.datetime(2024, 1, 10, 4, 0))),
        isi.format_fixed_width_record(dict(good, on_hand_qty=-3)),
        LINE[:20] + "00A0024" + LINE[27:],
    ]
    from pyspark.sql import functions as F
    path = "/tmp/unused"
    frame = spark.createDataFrame([(l,) for l in lines], "value string")
    columns = [F.trim(F.substring(F.col("value"), s, n)).alias(name) for name, s, n in isi.FIXED_WIDTH_LAYOUT]
    frame = frame.select(*(columns + [F.lit(None).cast("string").alias("_corrupt_record"),
                                      F.lit(path).alias("_source_file")]))
    valid, rejects = job.validate_records(frame, None)
    assert valid.count() == 2  # negative book stock is allowed
    assert sorted(r["reject_reason"] for r in rejects.collect()) == sorted([
        "INVALID_LOCATION", "LOCATION_TYPE_MISMATCH", "SNAPSHOT_DATE_MISMATCH", "INVALID_ON_ORDER_QTY"])
