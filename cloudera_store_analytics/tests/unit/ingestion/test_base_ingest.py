"""Tests for base_ingest (template, predicates, publishing), raw_partition_register and ingest_orchestrator."""
import collections
import datetime
import json

import pytest

from sa_testkit import sample_rows

from store_analytics.common import hive_utils
from store_analytics.common.constants import STATUS_FAILED, STATUS_PARTIAL, STATUS_SKIPPED, STATUS_SUCCESS
from store_analytics.common.job_base import JobResult
from store_analytics.common.table_registry import Tables
from store_analytics.ingestion import base_ingest
from store_analytics.ingestion.base_ingest import IngestStats
from store_analytics.ingestion.ingest_orchestrator import (
    IngestOrchestrator,
    IngestRunSummary,
    FeedOutcome,
    dependency_order,
    load_job_class,
)
from store_analytics.ingestion.merch_supply_ingest import ReturnsIngestJob
from store_analytics.ingestion.promotions_ingest import PromotionsIngestJob
from store_analytics.ingestion.raw_partition_register import (
    RawPartitionRegistrar,
    RegisterRawPartitionsJob,
    dates_back,
    parse_partition_dir,
)

LANDING = "/data/synthmart/landing/returns/20240115/"
RAW_DIR = "/data/synthmart/raw/returns/ingest_dt=2024-01-15"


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


def land_returns(fake_hdfs, extra_lines=()):
    files = sample_rows.landing_files("returns")
    name = sorted(files)[0]
    text = files[name] + "".join(line + "\n" for line in extra_lines)
    fake_hdfs.write_file(LANDING + name, text)
    return name


# ---------------------------------------------------------------------------------------------
# predicates
# ---------------------------------------------------------------------------------------------
def test_column_predicates(spark):
    frame = spark.createDataFrame([
        ("SKU0000101", "12", "2024-01-15", "2024-01-15 10:00:00", "Y", "2024-01-15T09:17:41.000Z"),
        ("SKU1", "x", "2024-13-45", "15/01/2024", "maybe", "2024-01-15 09:17"),
        (None, None, None, None, None, None),
        ("  ", "-3", "", "", "", ""),
    ], "sku string, qty string, d string, ts string, flag string, iso string")
    from pyspark.sql import functions as F
    checks = frame.select(
        base_ingest.is_blank("sku").alias("blank"),
        base_ingest.invalid_pattern("sku", r"SKU\d{7}").alias("bad_sku"),
        base_ingest.invalid_pattern("sku", r"SKU\d{7}", optional=True).alias("bad_sku_opt"),
        base_ingest.invalid_int("qty", optional=True, allow_negative=False).alias("bad_qty"),
        base_ingest.invalid_number("qty", optional=True).alias("bad_num"),
        base_ingest.invalid_date("d", optional=True).alias("bad_date"),
        base_ingest.invalid_timestamp("ts", optional=True).alias("bad_ts"),
        base_ingest.invalid_flag("flag").alias("bad_flag"),
        base_ingest.invalid_iso_timestamp("iso", optional=True).alias("bad_iso"),
        F.date_format(base_ingest.iso_to_timestamp("iso"), "yyyy-MM-dd HH:mm:ss").alias("parsed"),
    ).collect()
    assert [r["blank"] for r in checks] == [False, False, True, True]
    assert [r["bad_sku"] for r in checks] == [False, True, True, True]
    assert [r["bad_sku_opt"] for r in checks] == [False, True, False, False]
    assert [r["bad_qty"] for r in checks] == [False, True, False, True]
    assert [r["bad_num"] for r in checks] == [False, True, False, False]
    assert [r["bad_date"] for r in checks][:3] == [False, True, False]
    assert [r["bad_ts"] for r in checks][:3] == [False, True, False]
    assert [r["bad_flag"] for r in checks] == [False, True, False, False]
    assert [r["bad_iso"] for r in checks] == [False, True, False, False]
    assert checks[0]["parsed"] == "2024-01-15 09:17:41"


def test_ingest_stats_serialisation():
    stats = IngestStats("returns", "RETURNS", datetime.date(2024, 1, 15), "run-1")
    stats.records_read, stats.records_valid, stats.records_rejected = 200, 199, 1
    stats.control_md5 = stats.computed_md5 = "a" * 32
    payload = stats.finish().to_dict()
    assert payload["reject_pct"] == 0.5
    assert payload["md5_verified"] is True
    assert json.loads(json.dumps(payload))["records_loaded"] == 199
    assert IngestStats("x", "X", datetime.date(2024, 1, 15), "r").reject_pct == 0.0


# ---------------------------------------------------------------------------------------------
# template behaviour (returns feed)
# ---------------------------------------------------------------------------------------------
def test_returns_load_and_rerun_replaces_files(spark, config, fake_hdfs, registered, run_date):
    name = land_returns(fake_hdfs)
    fake_hdfs.write_file(LANDING + "RETURNS_README.txt", "manual upload notes")
    first = ReturnsIngestJob(spark, config, run_date).run()
    assert first.status in (STATUS_SUCCESS, STATUS_PARTIAL), first.error
    assert first.metrics["records_loaded"] == 4
    assert first.metrics["files_unexpected"] == 1
    assert fake_hdfs.exists("/data/synthmart/reject/returns/20240115/unexpected/RETURNS_README.txt")
    assert fake_hdfs.exists(RAW_DIR + "/" + name)
    assert "high_value_no_receipt_returns" in first.metrics
    # re-delivery of the same day: the earlier file in raw is replaced, not duplicated
    land_returns(fake_hdfs)
    second = ReturnsIngestJob(spark, config, run_date).run()
    assert second.status in (STATUS_SUCCESS, STATUS_PARTIAL), second.error
    assert [p for p in fake_hdfs.files_under(RAW_DIR) if not p.endswith("_SUCCESS")] == [RAW_DIR + "/" + name]
    assert len(registered) == 2


def test_reject_rate_limit_stops_before_publishing(spark, config, fake_hdfs, registered, run_date):
    bad = "RTN0008801XX|||S0101|SKU0000128|1|28.73|DAMAGED|2024-01-15 10:00:00|STORE|NEW|Y"
    name = land_returns(fake_hdfs, extra_lines=[bad, bad.replace("DAMAGED", "BROKEN")])
    result = ReturnsIngestJob(spark, config, run_date).run()
    assert result.status == STATUS_FAILED
    assert "INGEST_REJECT_RATE" in result.error
    assert fake_hdfs.exists(LANDING + name)
    assert registered == []
    rejects = fake_hdfs.files_under("/data/synthmart/reject/returns/20240115/records")
    text = "".join(fake_hdfs.read_file(p) for p in rejects if p.endswith(".json"))
    assert "INVALID_RETURN_ID" in text


def test_registration_failure_is_reported(spark, config, fake_hdfs, monkeypatch, run_date):
    land_returns(fake_hdfs)

    def broken(*args, **kwargs):
        raise RuntimeError("metastore unavailable")

    monkeypatch.setattr(hive_utils, "add_partition", broken)
    result = ReturnsIngestJob(spark, config, run_date).run()
    assert result.status == STATUS_FAILED
    assert "register_partitions" in result.error


def test_missing_and_optional_feeds(spark, config, fake_hdfs, run_date):
    assert ReturnsIngestJob(spark, config, run_date).run().status == STATUS_FAILED
    assert ReturnsIngestJob(spark, config, run_date, params={"allow_empty": "true"}).run().status == STATUS_SKIPPED
    assert PromotionsIngestJob(spark, config, run_date).run().status == STATUS_SKIPPED


def test_spark_path_mapping(spark, job_config, run_date):
    job = ReturnsIngestJob(spark, job_config, run_date)
    assert job.spark_path("/data/x") == "hdfs://nameservice1/data/x"
    local = ReturnsIngestJob(spark, job_config, run_date, params={"local_fs_root": "/tmp/mirror"})
    assert local.spark_path("/data/x") == "file:///tmp/mirror/data/x"


# ---------------------------------------------------------------------------------------------
# raw partition registrar
# ---------------------------------------------------------------------------------------------
def test_parse_partition_dir_and_dates():
    assert parse_partition_dir("/data/x/ingest_dt=2024-01-15/") == ("ingest_dt", "2024-01-15")
    assert parse_partition_dir("_temporary") is None
    assert dates_back(datetime.date(2024, 1, 15), 2) == ["2024-01-15", "2024-01-14"]


def test_registrar_adds_only_missing(job_config, fake_hdfs, monkeypatch, registered):
    fake_hdfs.write_file("/data/synthmart/raw/returns/ingest_dt=2024-01-15/RETURNS_20240115.dat", "x")
    fake_hdfs.write_file("/data/synthmart/raw/returns/ingest_dt=2024-01-14/RETURNS_20240114.dat", "x")
    fake_hdfs.write_file("/data/synthmart/raw/returns/ingest_dt=2024-01-13/_SUCCESS", "")
    fake_hdfs.write_file("/data/synthmart/raw/clickstream/ingest_dt=2024-01-15/ingest_hour=07/a.json", "{}")
    fake_hdfs.write_file("/data/synthmart/raw/clickstream/ingest_dt=2024-01-15/ingest_hour=08/b.json", "{}")
    known = {
        Tables.RAW_RETURNS: [collections.OrderedDict([("ingest_dt", "2024-01-14")])],
        Tables.RAW_CLICKSTREAM_EVENTS: [collections.OrderedDict([("ingest_dt", "2024-01-15"), ("ingest_hour", "07")])],
    }
    monkeypatch.setattr(hive_utils, "list_table_partitions", lambda spark, table: known.get(table, []))
    registrar = RawPartitionRegistrar(None, job_config)
    summary = registrar.run(["returns", "clickstream"], dates_back(datetime.date(2024, 1, 15), 3))
    assert summary["returns"] == {"missing": 1, "added": 1, "failed": 0, "msck": False}
    assert summary["clickstream"]["added"] == 1
    assert (Tables.RAW_RETURNS, {"ingest_dt": "2024-01-15"},
            "hdfs://nameservice1/data/synthmart/raw/returns/ingest_dt=2024-01-15") in registered
    assert (Tables.RAW_CLICKSTREAM_EVENTS, {"ingest_dt": "2024-01-15", "ingest_hour": "08"},
            "hdfs://nameservice1/data/synthmart/raw/clickstream/ingest_dt=2024-01-15/ingest_hour=08") in registered


def test_register_job_metrics(spark, job_config, fake_hdfs, monkeypatch, registered, run_date):
    fake_hdfs.write_file("/data/synthmart/raw/shipments/ingest_dt=2024-01-15/SHIPMENTS_20240115.csv", "x")
    monkeypatch.setattr(hive_utils, "list_table_partitions", lambda spark, table: [])
    result = RegisterRawPartitionsJob(spark, job_config, run_date, params={"feeds": "shipments,returns"}).run()
    assert result.status == STATUS_SUCCESS, result.error
    assert result.metrics["partitions_added"] == 1
    assert result.metrics["feeds_checked"] == 2
    bad = RegisterRawPartitionsJob(spark, job_config, run_date, params={"feeds": "pos_headers"}).run()
    assert bad.status == STATUS_FAILED


# ---------------------------------------------------------------------------------------------
# orchestrator
# ---------------------------------------------------------------------------------------------
def test_dependency_order():
    waves = dependency_order(["pos_line_items", "returns", "pos_transactions"],
                             {"pos_line_items": ("pos_transactions",)})
    assert waves == [["returns", "pos_transactions"], ["pos_line_items"]]


def test_load_job_class():
    assert load_job_class("returns") is ReturnsIngestJob
    with pytest.raises(Exception):
        load_job_class("pos_headers")


def _fake_loader(statuses, seen):
    def loader(feed):
        class _Job(object):
            def __init__(self, spark, config, run_date, dry_run=False, params=None):
                self.params = params

            def run(self):
                seen.append((feed, dict(self.params or {})))
                status = statuses.get(feed, STATUS_SUCCESS)
                return JobResult("ingest_%s" % feed, "run-%s" % feed, status, None, None,
                                 {"records_loaded": 10, "records_rejected": 1},
                                 "boom" if status == STATUS_FAILED else None)
        return _Job
    return loader


def test_orchestrator_skips_dependents_of_failed_feeds(job_config):
    seen = []
    orchestrator = IngestOrchestrator(None, job_config, "2024-01-15", job_loader=_fake_loader(
        {"pos_transactions": STATUS_FAILED}, seen), params={"*": {"force": "false"}, "returns": {"x": "1"}})
    summary = orchestrator.run(["pos_transactions", "pos_line_items", "returns"], parallelism=3)
    assert summary.outcomes["pos_line_items"].status == STATUS_SKIPPED
    assert summary.failed == ["pos_transactions"]
    assert summary.status == STATUS_PARTIAL
    assert summary.total("records_loaded") == 20
    assert ("returns", {"force": "false", "x": "1"}) in seen
    assert "pos_line_items" in summary.format_table()
    assert summary.to_dict()["feeds"]["returns"]["status"] == STATUS_SUCCESS


def test_orchestrator_defaults_and_unknown(job_config):
    seen = []
    summary = IngestOrchestrator(None, job_config, datetime.date(2024, 1, 15),
                                 job_loader=_fake_loader({}, seen)).run(parallelism=1)
    assert [feed for feed, _ in seen][:2] == ["pos_transactions", "ecom_orders"] or len(seen) == 11
    assert summary.status == STATUS_SUCCESS
    with pytest.raises(Exception):
        IngestOrchestrator(None, job_config, "2024-01-15").run(["nope"])


def test_run_summary_status_rollup():
    summary = IngestRunSummary(datetime.date(2024, 1, 15))
    summary.add(FeedOutcome("a", STATUS_SKIPPED, None, 0.0, {}, None))
    assert summary.status == STATUS_SKIPPED
    summary.add(FeedOutcome("b", STATUS_FAILED, None, 0.0, {}, "x"))
    assert summary.status == STATUS_FAILED
