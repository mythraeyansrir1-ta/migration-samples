"""Tests for store_analytics.ingestion.clickstream_ingest (hourly batches, bot counts, gz input)."""
import json

import pytest

from sa_testkit import sample_rows

from store_analytics.common import hive_utils
from store_analytics.common.constants import STATUS_PARTIAL, STATUS_SKIPPED, STATUS_SUCCESS
from store_analytics.common.table_registry import Tables
from store_analytics.ingestion import clickstream_ingest
from store_analytics.ingestion.clickstream_ingest import ClickstreamIngestJob

LANDING = "/data/synthmart/landing/clickstream/20240115/"
STATS = "/data/synthmart/control/clickstream/20240115/_INGEST_STATS.json"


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


def land_hours(fake_hdfs, hours, gzip_files=False, bot_hour=None):
    files = sample_rows.landing_files("clickstream")
    for name, text in files.items():
        hour = name[-7:-5]
        if hour not in hours:
            continue
        if hour == bot_hour:
            events = [json.loads(line) for line in text.splitlines()]
            for event in events:
                event["user_agent"] = "SynthCrawler/2.1 (+https://crawler.example/bot)"
            text = "\n".join(json.dumps(e) for e in events) + "\n"
        if gzip_files:
            fake_hdfs.write_gzip(LANDING + name + ".gz", text)
        else:
            fake_hdfs.write_file(LANDING + name, text)
    return files


@pytest.mark.parametrize("value, expected", [
    ("7", ["07"]), (7, ["07"]), ("7,9", ["07", "09"]), ("20-21", ["20", "21"]), ("all", None), (None, None),
])
def test_parse_hours(value, expected):
    assert clickstream_ingest.parse_hours(value) == expected


def test_parse_hours_out_of_range():
    with pytest.raises(ValueError):
        clickstream_ingest.parse_hours("24")


def test_single_hour_gzip_delivery(spark, config, fake_hdfs, registered, run_date):
    land_hours(fake_hdfs, ("07", "08"), gzip_files=True)
    result = ClickstreamIngestJob(spark, config, run_date, params={"hour": "07"}).run()
    assert result.status in (STATUS_SUCCESS, STATUS_PARTIAL), result.error
    assert result.metrics["records_loaded"] == 7
    assert result.metrics["batches"] == 1
    assert registered == [(Tables.RAW_CLICKSTREAM_EVENTS, {"ingest_dt": "2024-01-15", "ingest_hour": "07"},
                           "hdfs://nameservice1/data/synthmart/raw/clickstream/ingest_dt=2024-01-15/ingest_hour=07")]
    assert fake_hdfs.exists("/data/synthmart/raw/clickstream/ingest_dt=2024-01-15/ingest_hour=07/"
                            "CLICKSTREAM_20240115_07.json.gz")
    # hour 08 untouched, no archive copy for clickstream
    assert fake_hdfs.exists(LANDING + "CLICKSTREAM_20240115_08.json.gz")
    assert not fake_hdfs.files_under("/data/synthmart/archive/clickstream") if fake_hdfs.isdir(
        "/data/synthmart/archive/clickstream") else True
    stats = json.loads(fake_hdfs.read_file(STATS))
    assert list(stats["hours"]) == ["07"] and stats["records_loaded"] == 7


def test_catch_up_loads_all_waiting_hours(spark, config, fake_hdfs, registered, run_date):
    land_hours(fake_hdfs, ("20", "21"), bot_hour="21")
    result = ClickstreamIngestJob(spark, config, run_date).run()
    assert result.status == STATUS_PARTIAL, result.error  # hour 21 is all crawler traffic
    assert result.metrics["batches"] == 2
    assert result.metrics["bot_events"] == 4
    assert result.metrics["bot_event_pct"] == 100.0
    assert sorted(spec["ingest_hour"] for _, spec, _ in registered) == ["20", "21"]
    stats = json.loads(fake_hdfs.read_file(STATS))
    assert sorted(stats["hours"]) == ["20", "21"]
    assert stats["records_loaded"] == 5


def test_missing_hour_skips(spark, config, fake_hdfs, registered, run_date):
    land_hours(fake_hdfs, ("07",))
    assert ClickstreamIngestJob(spark, config, run_date).run().status in (STATUS_SUCCESS, STATUS_PARTIAL)
    assert ClickstreamIngestJob(spark, config, run_date, params={"allow_empty": "true"}).run().status == STATUS_SKIPPED


def test_event_rules(spark, config, run_date):
    job = ClickstreamIngestJob(spark, config, run_date)
    base = json.loads(sample_rows.landing_files("clickstream")["CLICKSTREAM_20240115_07.json"].splitlines()[0])

    def event(**changes):
        record = dict(base)
        record.update(changes)
        return json.dumps(record)

    lines = [
        event(),
        event(event_id="nothex"),
        event(event_type="hover"),
        event(event_type="product_view", sku_id=None),
        event(event_type="purchase", order_id=None),
        event(anonymous_id="visitor-1"),
    ]
    from pyspark.sql import functions as F
    frame = (spark.read.schema(job._schema_with_corrupt()).json(spark.sparkContext.parallelize(lines))
             .withColumn("_source_file", F.lit("x")))
    valid, rejects = job.validate_records(frame, None)
    assert valid.count() == 1
    assert sorted(r["reject_reason"] for r in rejects.collect()) == sorted([
        "INVALID_EVENT_ID", "INVALID_EVENT_TYPE", "SKU_EVENT_WITHOUT_SKU", "PURCHASE_WITHOUT_ORDER",
        "INVALID_ANONYMOUS_ID"])
