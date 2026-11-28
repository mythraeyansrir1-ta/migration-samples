"""Unit tests for engineering.dedup_engine."""
import sys
import types

import pytest

from store_analytics.common.exceptions import ConfigError
from store_analytics.engineering import dedup_engine
from store_analytics.engineering.dedup_engine import (
    ExactDedupStrategy,
    FuzzyCustomerDedupStrategy,
    HashDedupStrategy,
    LatestRecordStrategy,
    deduplicate_with_strategy,
    duplicate_key_stats,
    get_strategy,
    strategy_from_config,
)

pytestmark = pytest.mark.spark

ORDERS_SCHEMA = "order_id STRING, ingest_dt STRING, order_status STRING, amount DOUBLE, load_ts STRING"


@pytest.fixture
def orders(spark):
    rows = [
        ("W5100040001", "2024-01-14", "PLACED", 96.98, "a"),
        ("W5100040001", "2024-01-15", "SHIPPED", 96.98, "b"),
        ("W5100040002", "2024-01-15", "SHIPPED", 23.47, "c"),
        ("W5100040003", "2024-01-15", "CANCELLED", 35.99, "d"),
        ("W5100040003", "2024-01-15", "CANCELLED", 35.99, "e"),
    ]
    return spark.createDataFrame(rows, ORDERS_SCHEMA)


def _by_key(df, key):
    return dict((row[key], row.asDict()) for row in df.collect())


def test_latest_record_keeps_newest_version_and_counts_copies(orders):
    strategy = LatestRecordStrategy(["order_id"], ["ingest_dt"], count_col="copies")
    deduped, dup_count = deduplicate_with_strategy(orders, strategy)
    rows = _by_key(deduped, "order_id")
    assert dup_count == 2
    assert rows["W5100040001"]["order_status"] == "SHIPPED"
    assert rows["W5100040001"]["copies"] == 2
    assert rows["W5100040002"]["copies"] == 1
    assert "_dedup_rank" not in deduped.columns


def test_latest_record_keep_first_and_reversed_order(orders):
    first = LatestRecordStrategy(["order_id"], ["ingest_dt"], keep="first").apply(orders)
    assert _by_key(first, "order_id")["W5100040001"]["order_status"] == "PLACED"
    reversed_last = LatestRecordStrategy(["order_id"], ["-ingest_dt"]).apply(orders)
    assert _by_key(reversed_last, "order_id")["W5100040001"]["order_status"] == "PLACED"


def test_latest_record_validates_columns_and_arguments(orders):
    with pytest.raises(ConfigError):
        LatestRecordStrategy([], ["ingest_dt"])
    with pytest.raises(ConfigError):
        LatestRecordStrategy(["order_id"], ["ingest_dt"], keep="middle")
    with pytest.raises(Exception) as excinfo:
        LatestRecordStrategy(["missing_key"], ["ingest_dt"]).apply(orders)
    assert "missing_key" in str(excinfo.value)


def test_duplicates_returns_the_losers(orders):
    losers = LatestRecordStrategy(["order_id"], ["ingest_dt", "load_ts"]).duplicates(orders)
    assert sorted(r["load_ts"] for r in losers.collect()) == ["a", "d"]


def test_hash_strategy_ignores_volatile_columns(orders):
    # identical payloads except load_ts -> one survivor for W5100040003
    deduped, dup_count = deduplicate_with_strategy(orders, HashDedupStrategy())
    assert dup_count == 1
    assert deduped.filter("order_id = 'W5100040003'").count() == 1


def test_hash_strategy_on_selected_columns_with_count(orders):
    strategy = HashDedupStrategy(hash_cols=["order_id"], order_cols=["ingest_dt"], keep="last", count_col="n")
    rows = _by_key(strategy.apply(orders), "order_id")
    assert rows["W5100040001"]["n"] == 2
    assert rows["W5100040001"]["ingest_dt"] == "2024-01-15"


def test_hash_strategy_uses_existing_hash_column(spark):
    df = spark.createDataFrame([("T1", "h1"), ("T1", "h1"), ("T2", "h2")], "txn_id STRING, record_hash STRING")
    deduped, dup_count = deduplicate_with_strategy(df, HashDedupStrategy(hash_col="record_hash"))
    assert dup_count == 1 and deduped.count() == 2


def test_hash_strategy_handles_complex_columns(spark):
    df = spark.createDataFrame([("e1", ["a", "b"], {"k": "v"}), ("e2", ["a", "b"], {"k": "v"})],
                               "event_id STRING, skus ARRAY<STRING>, props MAP<STRING,STRING>")
    deduped = HashDedupStrategy(hash_cols=["skus", "props"]).apply(df)
    assert deduped.count() == 1


def test_exact_strategy(orders):
    deduped, dup_count = deduplicate_with_strategy(orders.drop("load_ts"), ExactDedupStrategy())
    assert dup_count == 1
    assert ExactDedupStrategy(["order_id"]).apply(orders).count() == 3


def test_none_strategy_and_count_false(orders):
    same, dups = deduplicate_with_strategy(orders, None)
    assert same is orders and dups == 0
    _, unknown = deduplicate_with_strategy(orders, ExactDedupStrategy(), count=False)
    assert unknown is None
    with pytest.raises(ConfigError):
        deduplicate_with_strategy(orders, "latest")


def test_get_strategy_and_config(orders):
    assert isinstance(get_strategy("latest_record", key_cols="order_id", order_cols="ingest_dt"),
                      LatestRecordStrategy)
    with pytest.raises(ConfigError):
        get_strategy("magic")
    with pytest.raises(ConfigError):
        get_strategy("hash", unknown_option=1)
    strategy = strategy_from_config({"strategy": "latest", "key_cols": ["order_id"], "order_cols": ["ingest_dt"]})
    assert strategy.describe()["key_cols"] == ["order_id"]
    assert strategy_from_config({"strategy": "none"}) is None
    default = ExactDedupStrategy()
    assert strategy_from_config(None, default=default) is default


def test_duplicate_key_stats(orders):
    stats, samples = duplicate_key_stats(orders, ["order_id"], sample_size=1)
    assert stats.input_rows == 5
    assert stats.output_rows == 3
    assert stats.duplicate_rows == 2
    assert stats.duplicate_keys == 2
    assert stats.max_copies == 2
    assert len(samples) == 1 and samples[0]["copies"] == 2


def test_fuzzy_strategy_delegates_to_legacy_module(spark, monkeypatch):
    calls = {}

    def fake_fuzzy(rdd, key_fields, threshold):
        calls["args"] = (key_fields, threshold)
        survivors = [r.asDict() for r in rdd.collect() if r["customer_ref"] != "CRM40021099"]
        survivors[0]["dedup_cluster_size"] = 2  # extra annotation fields are dropped
        return spark.sparkContext.parallelize(survivors)

    module = types.ModuleType(dedup_engine.LEGACY_FUZZY_MODULE)
    module.fuzzy_dedup_customers_rdd = fake_fuzzy
    module.jaro_winkler = lambda a, b: 0.95 if a[:3] == b[:3] else 0.1
    monkeypatch.setitem(sys.modules, dedup_engine.LEGACY_FUZZY_MODULE, module)

    df = spark.createDataFrame([("CRM40021001", "Ava", "Testerson", "10047"),
                                ("CRM40021099", "Ava", "Teserson", "10047")],
                               "customer_ref STRING, first_name STRING, last_name STRING, postal_cd STRING")
    strategy = FuzzyCustomerDedupStrategy(threshold=0.9, spark=spark)
    deduped, dup_count = deduplicate_with_strategy(df, strategy)
    assert dup_count == 1
    assert deduped.columns == df.columns
    assert calls["args"] == (("first_name", "last_name", "postal_cd"), 0.9)
    assert strategy.similarity("Testerson", "Teserson") == 0.95


def test_fuzzy_strategy_errors(spark, monkeypatch):
    with pytest.raises(ConfigError):
        FuzzyCustomerDedupStrategy(threshold=1.5)
    monkeypatch.setitem(sys.modules, dedup_engine.LEGACY_FUZZY_MODULE, None)
    df = spark.createDataFrame([("Ava", "Testerson", "10047")], "first_name STRING, last_name STRING, postal_cd STRING")
    with pytest.raises(ConfigError):
        FuzzyCustomerDedupStrategy(spark=spark).apply(df)
