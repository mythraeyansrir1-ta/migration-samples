"""Tests for store_analytics.ingestion.feed_registry and config/feeds.yaml."""
import datetime
import os

import pytest

from sa_testkit import sample_rows

from store_analytics.common.constants import FEED_NAMES
from store_analytics.common.exceptions import ConfigError
from store_analytics.common.schema_registry import RAW_FEED_TABLES
from store_analytics.ingestion import feed_registry
from store_analytics.ingestion.feed_registry import FeedSpec, JdbcExtractSpec


@pytest.fixture
def specs(job_config):
    return feed_registry.load_feed_specs(job_config)


def test_all_twelve_feeds_configured(specs):
    assert list(specs) == list(FEED_NAMES)
    for name, spec in specs.items():
        assert spec.feed_code == feed_registry.FEED_CODES[name]
        assert spec.raw_table == RAW_FEED_TABLES[name]


def test_patterns_match_interface_defaults(specs):
    for name, spec in specs.items():
        assert spec.file_pattern == feed_registry.DEFAULT_FILE_PATTERNS[name], name


def test_patterns_match_sample_landing_files(specs, sample_data_dir):
    landing = os.path.join(str(sample_data_dir), "landing")
    for feed in os.listdir(landing):
        for name in os.listdir(os.path.join(landing, feed, "20240115")):
            assert specs[feed].matches(name), (feed, name)
            assert feed_registry.feed_for_file(name, specs).name == feed


def test_patterns_match_testkit_landing_files(specs):
    for feed in FEED_NAMES:
        for name in sample_rows.landing_files(feed):
            assert specs[feed].matches(name), (feed, name)
        assert specs[feed].control_file_name("2024-01-15") == sample_rows.control_file_name(feed)


def test_pattern_rejects_similar_names(specs):
    assert not specs["pos_transactions"].matches("POS_TXN_0101_20240115.csv")
    assert not specs["pos_transactions"].matches("POS_TXN_S0101_20240115.csv.tmp")
    assert specs["pos_transactions"].matches("/data/x/POS_TXN_S0101_20240115.csv.gz")
    assert not specs["clickstream"].matches("CLICKSTREAM_20240115.json")
    assert specs["ecom_orders"].matches("ECOM_ORDERS_20240115_07.json")


def test_control_feeds(specs, job_config):
    expected = ["customer_master", "pos_line_items", "pos_transactions"]
    assert sorted(n for n, s in specs.items() if s.control_file) == expected
    assert sorted(feed_registry.feeds_with_control_files(job_config)) == expected


def test_file_date_hour_store():
    assert FeedSpec.file_date("POS_TXN_S0101_20240115.csv") == datetime.date(2024, 1, 15)
    assert FeedSpec.file_date("CLICKSTREAM_20240115_09.json.gz") == datetime.date(2024, 1, 15)
    assert FeedSpec.file_hour("CLICKSTREAM_20240115_09.json.gz") == "09"
    assert FeedSpec.file_hour("RETURNS_20240115.dat") is None
    assert FeedSpec.file_date("RETURNS_20241399.dat") is None
    assert FeedSpec.store_from_file_name("POS_LINE_S0102_20240115.csv") == "S0102"


def test_partition_specs(specs):
    assert dict(specs["returns"].partition_spec("20240115")) == {"ingest_dt": "2024-01-15"}
    assert list(specs["clickstream"].partition_spec(datetime.date(2024, 1, 15), hour=7).items()) == [
        ("ingest_dt", "2024-01-15"), ("ingest_hour", "07")]
    assert dict(specs["inventory_snapshot"].partition_spec("2024-01-15")) == {"snapshot_dt": "2024-01-15"}
    with pytest.raises(ValueError):
        specs["clickstream"].partition_spec("2024-01-15")


def test_publish_mode_resolution(specs):
    assert specs["ecom_orders"].resolve_publish_mode(0) == "move"
    assert specs["ecom_orders"].resolve_publish_mode(3) == "rewrite"
    assert specs["pos_transactions"].resolve_publish_mode(3) == "move"


def test_defaults_fill_minimal_entry():
    spec = FeedSpec.from_dict("returns", {"file_format": "delimited", "delimiter": "|", "has_header": "yes"})
    spec.validate()
    assert spec.feed_code == "RETURNS"
    assert spec.has_header is True
    assert spec.raw_table == "synth_raw.returns_raw"
    assert spec.get("high_value_refund_amt", 99) == 99


@pytest.mark.parametrize("override, message", [
    ({"file_format": "xml"}, "file_format"),
    ({"feed_code": "pos_txn"}, "upper case"),
    ({"feed_code": "POS_HDR"}, "interface agreement"),
    ({"delimiter": None, "file_format": "delimited"}, "delimiter"),
    ({"file_pattern": "POS_TXN_(["}, "compile"),
    ({"max_reject_pct": 150}, "percentage"),
    ({"partition_scheme": "weekly"}, "partition_scheme"),
])
def test_validate_rejects_bad_definitions(job_config, override, message):
    data = dict(job_config.get("feeds.pos_transactions"))
    data.update(override)
    if override.get("delimiter", "x") is None:
        data.pop("delimiter")
    with pytest.raises(ConfigError) as err:
        FeedSpec.from_dict("pos_transactions", data).validate()
    assert message in str(err.value)


def test_get_feed_spec_unknown(job_config):
    with pytest.raises(ConfigError):
        feed_registry.get_feed_spec("pos_headers", job_config)
    assert feed_registry.get_feed_spec(" POS_TRANSACTIONS ", job_config).name == "pos_transactions"


def test_load_without_feeds_section_fails():
    with pytest.raises(ConfigError):
        feed_registry.load_feed_specs({})


def test_jdbc_extract_specs(job_config):
    extracts = feed_registry.load_jdbc_extract_specs(job_config)
    assert list(extracts) == ["store_master", "supplier_master", "fx_rates", "crm_customer_full"]
    crm = extracts["crm_customer_full"]
    assert crm.is_partitioned_read and crm.num_partitions == 24
    assert crm.target_path == "/data/synthmart/raw/customer_master"
    assert extracts["fx_rates"].get("max_daily_move_pct") == 10.0
    assert feed_registry.get_jdbc_extract_spec("store_master", job_config).target_table == "synth_stage.stg_store"


def test_jdbc_extract_validation():
    with pytest.raises(ConfigError):
        JdbcExtractSpec.from_dict("x", {"source": "mainframe", "source_table": "a.b",
                                        "target_table": "synth_stage.x"}).validate()
    with pytest.raises(ConfigError):
        JdbcExtractSpec.from_dict("x", {"source": "erp", "source_table": "a.b", "target_table": "synth_stage.x",
                                        "target_path": "/data/x"}).validate()
    with pytest.raises(ConfigError):
        JdbcExtractSpec.from_dict("x", {"source": "crm", "source_table": "a.b", "target_path": "/data/x",
                                        "partition_column": "ID", "num_partitions": 4}).validate()
