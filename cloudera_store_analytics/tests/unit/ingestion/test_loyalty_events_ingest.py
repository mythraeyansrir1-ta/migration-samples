"""Tests for store_analytics.ingestion.loyalty_events_ingest (Avro reader fallback, .avsc evolution, sign rules)."""
import copy
import json
import os

import pytest

from sa_testkit import sample_rows

from store_analytics.common import hive_utils
from store_analytics.common.constants import STATUS_FAILED, STATUS_PARTIAL, STATUS_SUCCESS
from store_analytics.common.exceptions import JobExecutionError, SchemaMismatchError
from store_analytics.common.schema_registry import ddl_columns
from store_analytics.common.table_registry import Tables
from store_analytics.ingestion import loyalty_events_ingest as lei
from store_analytics.ingestion.loyalty_events_ingest import LoyaltyEventsIngestJob

LANDING = "/data/synthmart/landing/loyalty_events/20240115/"
AVSC = "/apps/synthmart/schemas/loyalty_event.avsc"
RAW_DIR = "/data/synthmart/raw/loyalty_events/ingest_dt=2024-01-15"


@pytest.fixture
def avsc(sample_data_dir):
    with open(os.path.join(str(sample_data_dir), "schemas", "loyalty_event.avsc")) as handle:
        return json.load(handle)


@pytest.fixture
def registered(monkeypatch):
    calls = []
    monkeypatch.setattr(hive_utils, "add_partition",
                        lambda spark, table, spec, location=None, if_not_exists=True: calls.append((table, spec)))
    return calls


@pytest.fixture
def config(job_config, fake_hdfs):
    return job_config.with_overrides({"ingestion.local_fs_root": fake_hdfs.root})


def test_avro_field_types(avsc):
    types = lei.avro_field_types(avsc)
    assert types["event_type"] == "string"  # enum
    assert types["points"] == "bigint"
    assert types["txn_id"] == "string"      # ["null", "string"]


def test_deployed_schema_matches_raw_table(avsc):
    assert lei.compare_avro_schema(ddl_columns(Tables.RAW_LOYALTY_EVENTS), avsc) == []


def test_schema_changes_detected(avsc):
    changed = copy.deepcopy(avsc)
    changed["fields"] = [f for f in changed["fields"] if f["name"] != "reason_cd"]
    changed["fields"].append({"name": "campaign_id", "type": ["null", "string"], "default": None})
    for field in changed["fields"]:
        if field["name"] == "points":
            field["type"] = "double"
    kinds = sorted((c["change_type"], c["column_name"]) for c in
                   lei.compare_avro_schema(ddl_columns(Tables.RAW_LOYALTY_EVENTS), changed))
    assert kinds == [("ADDED", "campaign_id"), ("REMOVED", "reason_cd"), ("TYPE_CHANGED", "points")]
    with pytest.raises(SchemaMismatchError):
        lei.avro_field_types({"type": "enum"})


@pytest.mark.parametrize("args, ok", [
    (("EARN", 10), True), (("EARN", -1), False), (("REDEEM", -500), True), (("REDEEM", 5), False),
    (("EXPIRE", 0), True), (("ADJUST", 0), False), (("TIER_CHANGE", 0, "BASIC", "SILVER"), True),
    (("TIER_CHANGE", 0, "GOLD", "GOLD"), False), (("BONUS", 1), False), (("EARN", None), False),
])
def test_points_sign_valid(args, ok):
    assert lei.points_sign_valid(*args) is ok


def test_json_sample_is_converted_to_avro(spark, config, fake_hdfs, registered, run_date, avsc):
    fake_hdfs.write_file(AVSC, json.dumps(avsc))
    for name, text in sample_rows.landing_files("loyalty_events").items():
        fake_hdfs.write_file(LANDING + name, text)
    job = LoyaltyEventsIngestJob(spark, config, run_date)
    written = []

    def fake_write(frame, uri):
        written.append(uri)
        frame.write.mode("overwrite").json(uri)  # no Avro package on the test runner

    job.write_avro = fake_write
    result = job.run()
    assert result.status in (STATUS_SUCCESS, STATUS_PARTIAL), result.error
    assert result.metrics["publish_mode"] == "rewrite"
    assert result.metrics["records_loaded"] == 9
    assert result.metrics["schema_changes"] == 0
    assert result.metrics["events_earn"] >= 1
    assert written and written[0].startswith("file://")
    assert [p for p in fake_hdfs.files_under(RAW_DIR) if "LOYALTY_EVENTS_valid_20240115" in p]
    assert fake_hdfs.exists("/data/synthmart/archive/loyalty_events/20240115/LOYALTY_EVENTS_20240115.json")
    assert registered == [(Tables.RAW_LOYALTY_EVENTS, {"ingest_dt": "2024-01-15"})]


def test_breaking_schema_change_blocks_load(spark, config, fake_hdfs, registered, run_date, avsc):
    broken = copy.deepcopy(avsc)
    broken["fields"] = [f for f in broken["fields"] if f["name"] != "points"]
    fake_hdfs.write_file(AVSC, json.dumps(broken))
    for name, text in sample_rows.landing_files("loyalty_events").items():
        fake_hdfs.write_file(LANDING + name, text)
    result = LoyaltyEventsIngestJob(spark, config, run_date).run()
    assert result.status == STATUS_FAILED
    assert "REMOVED points" in result.error
    allowed = LoyaltyEventsIngestJob(spark, config, run_date, params={"allow_schema_drift": "true"})
    assert len(allowed.check_avro_schema()) == 1


def test_avro_reader_falls_back(spark, config, run_date, monkeypatch):
    job = LoyaltyEventsIngestJob(spark, config, run_date)
    tried = []

    class _Reader(object):
        def format(self, fmt):
            tried.append(fmt)
            return self

        def load(self, paths):
            raise RuntimeError("Failed to find data source: %s" % tried[-1])

    class _Spark(object):
        read = _Reader()

    job.spark = _Spark()
    with pytest.raises(RuntimeError):
        job._read_avro(["file:/x/LOYALTY_EVENTS_20240115.avro"])
    assert tried == ["com.databricks.spark.avro", "avro"]
    with pytest.raises(JobExecutionError):
        job.write_avro(_FailingFrame(), "file:/tmp/x")


class _FailingFrame(object):
    @property
    def write(self):
        class _Writer(object):
            def mode(self, mode):
                return self

            def format(self, fmt):
                return self

            def save(self, uri):
                raise RuntimeError("no avro")
        return _Writer()


def test_ledger_rules(spark, config, run_date):
    job = LoyaltyEventsIngestJob(spark, config, run_date)
    base = json.loads(list(sample_rows.landing_files("loyalty_events").values())[0].splitlines()[0])

    def event(**changes):
        record = dict(base)
        record.update(changes)
        return json.dumps(record)

    lines = [
        event(event_type="EARN", points=100, txn_id="TS01012024011500001"),
        event(event_type="EARN", points=-5, txn_id="TS01012024011500001"),
        event(event_type="REDEEM", points=200),
        event(event_type="TIER_CHANGE", points=0, tier_before="GOLD", tier_after="GOLD"),
        event(event_type="EARN", points=100, txn_id=None, reason_cd="PURCHASE"),
        event(event_type="EARN", points=100, txn_id=None, reason_cd="SIGNUP"),
        event(loyalty_id="L12"),
    ]
    from pyspark.sql import functions as F
    frame = (spark.read.schema(job._schema_with_corrupt()).json(spark.sparkContext.parallelize(lines))
             .withColumn("_source_file", F.lit("x")))
    valid, rejects = job.validate_records(frame, None)
    assert valid.count() == 2
    assert sorted(r["reject_reason"] for r in rejects.collect()) == sorted([
        "POINTS_SIGN", "POINTS_SIGN", "INVALID_TIER_CHANGE", "EARN_WITHOUT_TXN", "INVALID_LOYALTY_ID"])
