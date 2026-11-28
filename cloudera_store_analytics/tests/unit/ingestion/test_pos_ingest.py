"""Tests for store_analytics.ingestion.pos_ingest (headers + lines, FakeHdfs landing)."""
import datetime
import json

import pytest

from sa_testkit import sample_rows
from sa_testkit.spark_helpers import stub_job_io

from store_analytics.common import hive_utils
from store_analytics.common.constants import STATUS_FAILED, STATUS_PARTIAL, STATUS_SUCCESS
from store_analytics.common.exceptions import PartitionNotFoundError
from store_analytics.common.table_registry import Tables
from store_analytics.ingestion import pos_ingest
from store_analytics.ingestion.pos_ingest import PosLineItemsIngestJob, PosTransactionsIngestJob

LANDING = "/data/synthmart/landing/%s/20240115/%s"
CONTROL = "/data/synthmart/control/%s/20240115/%s"


@pytest.fixture
def registered(monkeypatch):
    calls = []

    def fake_add_partition(spark, table, spec, location=None, if_not_exists=True):
        calls.append((table, dict(spec), location))
        return "ALTER TABLE %s ADD PARTITION" % table

    monkeypatch.setattr(hive_utils, "add_partition", fake_add_partition)
    return calls


@pytest.fixture
def config(job_config, fake_hdfs):
    return job_config.with_overrides({"ingestion.local_fs_root": fake_hdfs.root})


def land_feed(fake_hdfs, feed, files=None, control=True):
    files = files if files is not None else sample_rows.landing_files(feed)
    for name, text in files.items():
        fake_hdfs.write_file(LANDING % (feed, name), text)
    if control:
        fake_hdfs.write_file(CONTROL % (feed, sample_rows.control_file_name(feed)),
                             sample_rows.control_file_content(feed))
    return files


# ---------------------------------------------------------------------------------------------
# pure helpers
# ---------------------------------------------------------------------------------------------
def test_header_amounts_consistent():
    assert pos_ingest.header_amounts_consistent("274.34", "10.39", "13.33", "277.28")
    assert not pos_ingest.header_amounts_consistent("274.34", "10.39", "13.33", "280.00")
    assert not pos_ingest.header_amounts_consistent("abc", "0", "0", "0")


def test_line_amount_consistent_and_rounding_defect():
    assert pos_ingest.line_amount_consistent("3", "28.73", "86.19")
    assert not pos_ingest.line_amount_consistent("1", "28.73", "29.73")


def test_txn_id_parts():
    assert pos_ingest.txn_id_parts("TS01012024011500012") == ("S0101", datetime.date(2024, 1, 15), 12)
    assert pos_ingest.txn_id_parts("X123") is None
    assert pos_ingest.txn_id_parts("TS0101202413990001") is None


def test_late_window():
    assert pos_ingest.late_window(datetime.date(2024, 1, 15), 7) == (datetime.date(2024, 1, 8),
                                                                     datetime.date(2024, 1, 15))


# ---------------------------------------------------------------------------------------------
# headers
# ---------------------------------------------------------------------------------------------
def test_lineage_is_static():
    assert PosTransactionsIngestJob.output_tables == (Tables.RAW_POS_TRANSACTIONS,)
    assert PosLineItemsIngestJob.input_tables == (Tables.RAW_POS_TRANSACTIONS,)
    assert PosTransactionsIngestJob.job_name == "ingest_pos_transactions"


def test_pos_transactions_end_to_end(spark, config, fake_hdfs, registered, run_date):
    files = land_feed(fake_hdfs, "pos_transactions")
    job = PosTransactionsIngestJob(spark, config, run_date)
    result = job.run()
    assert result.status in (STATUS_SUCCESS, STATUS_PARTIAL), result.error
    metrics = result.metrics
    assert metrics["records_read"] == 11
    assert metrics["records_rejected"] == 0
    assert metrics["records_loaded"] == 11
    assert metrics["duplicate_txn_ids"] >= 1
    raw_dir = "/data/synthmart/raw/pos_transactions/ingest_dt=2024-01-15"
    for name in files:
        assert fake_hdfs.exists("%s/%s" % (raw_dir, name))
        assert fake_hdfs.exists("/data/synthmart/archive/pos_transactions/20240115/%s" % name)
        assert not fake_hdfs.exists(LANDING % ("pos_transactions", name))
    assert fake_hdfs.exists(raw_dir + "/_SUCCESS")
    assert registered == [(Tables.RAW_POS_TRANSACTIONS, {"ingest_dt": "2024-01-15"},
                           "hdfs://nameservice1" + raw_dir)]
    stats = json.loads(fake_hdfs.read_file("/data/synthmart/control/pos_transactions/20240115/_INGEST_STATS.json"))
    assert stats["records_loaded"] == 11
    assert stats["md5_verified"] is True
    assert stats["publish_mode"] == "move"


def test_pos_transactions_rejects_bad_amounts(spark, config, fake_hdfs, registered, run_date):
    files = sample_rows.landing_files("pos_transactions")
    name = sorted(files)[0]
    lines = files[name].splitlines()
    fields = lines[1].split("|")
    fields[13] = "999.99"  # total_amt no longer subtotal - discount + tax
    lines.append("|".join(fields).replace(fields[0], fields[0][:-2] + "99"))
    files[name] = "\n".join(lines) + "\n"
    land_feed(fake_hdfs, "pos_transactions", files, control=False)
    config = config.with_overrides({"feeds.pos_transactions.control_file": False,
                                    "feeds.pos_transactions.max_reject_pct": 50.0})
    result = PosTransactionsIngestJob(spark, config, run_date).run()
    assert result.status != STATUS_FAILED, result.error
    assert result.metrics["records_rejected"] == 1
    assert result.metrics["rejects_by_reason"] == {"AMOUNT_MISMATCH": 1}
    reject_files = fake_hdfs.files_under("/data/synthmart/reject/pos_transactions/20240115/records")
    assert any(path.endswith(".json") for path in reject_files)


def test_control_count_mismatch_blocks_load(spark, config, fake_hdfs, registered, run_date):
    land_feed(fake_hdfs, "pos_transactions")
    ctl = CONTROL % ("pos_transactions", "POS_TXN_20240115.ctl")
    text = fake_hdfs.read_file(ctl).split("|")
    text[2] = "999"
    fake_hdfs.write_file(ctl, "|".join(text))
    result = PosTransactionsIngestJob(spark, config, run_date).run()
    assert result.status == STATUS_FAILED
    assert "RECORD_COUNT_MISMATCH" in result.error
    assert registered == []
    # nothing was moved: the source team re-delivers into the same landing directory
    assert fake_hdfs.files_under("/data/synthmart/landing/pos_transactions/20240115")


def test_force_loads_despite_control_mismatch(spark, config, fake_hdfs, registered, run_date):
    land_feed(fake_hdfs, "pos_transactions")
    ctl = CONTROL % ("pos_transactions", "POS_TXN_20240115.ctl")
    parts = fake_hdfs.read_file(ctl).split("|")
    parts[3] = "0" * 32
    fake_hdfs.write_file(ctl, "|".join(parts))
    result = PosTransactionsIngestJob(spark, config, run_date, params={"force": "true"}).run()
    assert result.status in (STATUS_SUCCESS, STATUS_PARTIAL), result.error
    assert len(registered) == 1


def test_dry_run_moves_nothing(spark, config, fake_hdfs, registered, run_date):
    files = land_feed(fake_hdfs, "pos_transactions")
    result = PosTransactionsIngestJob(spark, config, run_date, dry_run=True).run()
    assert result.status in (STATUS_SUCCESS, STATUS_PARTIAL), result.error
    assert registered == []
    for name in files:
        assert fake_hdfs.exists(LANDING % ("pos_transactions", name))


# ---------------------------------------------------------------------------------------------
# lines
# ---------------------------------------------------------------------------------------------
def test_pos_lines_require_header_ingest(spark, config, fake_hdfs, registered, run_date):
    land_feed(fake_hdfs, "pos_line_items")
    result = PosLineItemsIngestJob(spark, config, run_date).run()
    assert result.status == STATUS_FAILED
    with pytest.raises(PartitionNotFoundError):
        PosLineItemsIngestJob(spark, config, run_date).pre_checks()


def test_pos_lines_orphans_and_math(spark, config, fake_hdfs, registered, run_date):
    land_feed(fake_hdfs, "pos_line_items")
    fake_hdfs.write_file("/data/synthmart/control/pos_transactions/20240115/_INGEST_STATS.json", "{}")
    job = PosLineItemsIngestJob(spark, config, run_date)
    headers = [r for r in sample_rows.raw_pos_transactions_rows() if r["ingest_dt"] == "2024-01-15"]
    dropped = headers[0]["txn_id"]
    headers = [r for r in headers if r["txn_id"] != dropped]
    stub_job_io(job, {Tables.RAW_POS_TRANSACTIONS: headers})
    result = job.run()
    assert result.status in (STATUS_SUCCESS, STATUS_PARTIAL), result.error
    metrics = result.metrics
    assert metrics["records_rejected"] == 0
    assert metrics["orphan_txns"] == 1
    assert metrics["orphan_lines"] >= 1
    assert "line_math_mismatches" in metrics
    assert len(registered) == 1


def test_pos_lines_reject_rules(spark, config, fake_hdfs, run_date):
    job = PosLineItemsIngestJob(spark, config, run_date)
    schema = job.raw_schema()
    good = ["TS01012024011500001", "1", "S0101", "2024-01-15", "SKU0000128", "073000000896", "3", "28.73",
            "86.19", "0.00", None, "STD", "N"]
    bad_sku = list(good)
    bad_sku[4] = "SKU12"
    bad_qty = list(good)
    bad_qty[6] = "0"
    wrong_sign = list(good)
    wrong_sign[12] = "Y"
    from pyspark.sql import functions as F
    frame = spark.createDataFrame([tuple(r) for r in (good, bad_sku, bad_qty, wrong_sign)], schema)
    frame = frame.withColumn("_corrupt_record", F.lit(None).cast("string")).withColumn(
        "_source_file", F.lit("file:/x/POS_LINE_S0101_20240115.csv"))
    valid, rejects = job.validate_records(frame, None)
    assert valid.count() == 1
    reasons = sorted(r["reject_reason"] for r in rejects.collect())
    assert reasons == ["INVALID_QTY", "INVALID_SKU_ID", "RETURN_FLAG_QTY_SIGN"]
