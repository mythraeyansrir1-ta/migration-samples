"""Tests for store_analytics.common.partition_utils."""
import datetime
from collections import OrderedDict

import pytest

from store_analytics.common import hive_utils
from store_analytics.common import partition_utils as pu

RUN_DATE = datetime.date(2024, 1, 15)


def test_partition_filter_expr():
    assert pu.partition_filter_expr("business_dt", RUN_DATE) == "business_dt = '2024-01-15'"
    assert pu.partition_filter_expr("fiscal_period_id", "FY2023P12") == "fiscal_period_id = 'FY2023P12'"
    assert pu.partition_filter_expr("ingest_hour", 3) == "ingest_hour = '3'"
    assert pu.partition_filter_expr("store_id", "O'Brien") == "store_id = 'O\\'Brien'"


@pytest.mark.parametrize("column", ["", "1col", "a-b", "x; DROP TABLE y", None])
def test_invalid_column_names_rejected(column):
    with pytest.raises(ValueError):
        pu.partition_filter_expr(column, "2024-01-15")


def test_partition_filter_expr_rejects_none_value():
    with pytest.raises(ValueError):
        pu.partition_filter_expr("business_dt", None)


def test_partition_range_expr():
    assert pu.partition_range_expr("sale_dt", "2024-01-01", RUN_DATE) == \
        "sale_dt >= '2024-01-01' AND sale_dt <= '2024-01-15'"
    assert pu.partition_range_expr("sale_dt", None, "2024-01-15") == "sale_dt <= '2024-01-15'"
    assert pu.partition_range_expr("sale_dt", "2024-01-01", None) == "sale_dt >= '2024-01-01'"
    with pytest.raises(ValueError):
        pu.partition_range_expr("sale_dt", None, None)
    with pytest.raises(ValueError):
        pu.partition_range_expr("sale_dt", "2024-02-01", "2024-01-01")


def test_partition_in_expr_sorted_and_unique():
    expr = pu.partition_in_expr("sale_dt", ["2024-01-14", RUN_DATE, "2024-01-14"])
    assert expr == "sale_dt IN ('2024-01-14', '2024-01-15')"
    with pytest.raises(ValueError):
        pu.partition_in_expr("sale_dt", [])


def test_partition_values_for_range():
    assert pu.partition_values_for_range("2024-01-14", RUN_DATE) == ["2024-01-14", "2024-01-15"]
    assert pu.partition_values_for_range("20240130", "20240202", "%Y-%m") == ["2024-01", "2024-02"]
    assert pu.partition_values_for_range(RUN_DATE, RUN_DATE, "%Y%m%d") == ["20240115"]
    with pytest.raises(ValueError):
        pu.partition_values_for_range("2024-01-16", RUN_DATE)


def test_coerce_date_variants():
    assert pu.coerce_date("2024-01-15") == RUN_DATE
    assert pu.coerce_date("20240115") == RUN_DATE
    assert pu.coerce_date(datetime.datetime(2024, 1, 15, 23, 59)) == RUN_DATE
    assert pu.coerce_date("2024-01-15 10:11:12") == RUN_DATE
    with pytest.raises(ValueError):
        pu.coerce_date("15/01/2024")


def test_parse_partition_path():
    path = "/data/synthmart/raw/clickstream/ingest_dt=2024-01-15/ingest_hour=03/part-00000.json.gz"
    assert pu.parse_partition_path(path) == OrderedDict([("ingest_dt", "2024-01-15"), ("ingest_hour", "03")])
    assert list(pu.parse_partition_path("ingest_dt=2024-01-15/ingest_hour=03")) == ["ingest_dt", "ingest_hour"]
    qualified = "hdfs://nameservice1/data/synthmart/raw/inventory_snapshot/snapshot_dt=2024-01-15"
    assert pu.parse_partition_path(qualified) == {"snapshot_dt": "2024-01-15"}
    assert pu.parse_partition_path("load_ts=2024-01-15 01%3A12%3A44") == {"load_ts": "2024-01-15 01:12:44"}
    assert pu.parse_partition_path("") == {}
    assert pu.parse_partition_path("/no/partitions/here") == {}


def test_build_partition_path_roundtrip_with_escaping():
    spec = OrderedDict([("snapshot_month", "2024-01"), ("label", "a/b:c")])
    path = pu.build_partition_path(spec)
    assert path == "snapshot_month=2024-01/label=a%2Fb%3Ac"
    assert pu.parse_partition_path(path) == spec
    assert pu.build_partition_path([("sale_dt", RUN_DATE)]) == "sale_dt=2024-01-15"
    with pytest.raises(ValueError):
        pu.build_partition_path({})


def test_expected_partitions_daily_weekly_monthly():
    assert pu.expected_partitions("2024-01-13", "2024-01-15") == ["2024-01-13", "2024-01-14", "2024-01-15"]
    # weeks start on Sunday: 2024-01-07, 2024-01-14, 2024-01-21
    assert pu.expected_partitions("2024-01-10", "2024-01-21", frequency="weekly") == \
        ["2024-01-07", "2024-01-14", "2024-01-21"]
    assert pu.expected_partitions("2024-01-14", "2024-01-14", frequency="weekly") == ["2024-01-14"]
    assert pu.expected_partitions("2023-11-30", "2024-01-15", frequency="monthly") == \
        ["2023-11", "2023-12", "2024-01"]
    with pytest.raises(ValueError):
        pu.expected_partitions("2024-01-01", "2024-01-02", frequency="hourly")


def test_missing_partitions():
    expected = pu.expected_partitions("2024-01-10", "2024-01-15")
    existing = ["2024-01-10", "2024-01-12", {"business_dt": "2024-01-13"}, datetime.date(2024, 1, 15)]
    assert pu.missing_partitions(existing, expected) == ["2024-01-11", "2024-01-14"]
    assert pu.missing_partitions([], ["a", "a", "b"]) == ["a", "b"]
    multi = [OrderedDict([("ingest_dt", "2024-01-15"), ("ingest_hour", "01")])]
    wanted = [OrderedDict([("ingest_dt", "2024-01-15"), ("ingest_hour", h)]) for h in ("00", "01")]
    assert pu.missing_partitions(multi, wanted) == ["ingest_dt=2024-01-15/ingest_hour=00"]


def test_chunk_values():
    assert pu.chunk_values(range(5), 2) == [[0, 1], [2, 3], [4]]
    assert pu.chunk_values([], 3) == []
    with pytest.raises(ValueError):
        pu.chunk_values([1], 0)


def test_latest_partition_from_metastore(monkeypatch):
    partitions = [{"sale_dt": "2024-01-13"}, {"sale_dt": "__HIVE_DEFAULT_PARTITION__"}, {"sale_dt": "2024-01-15"},
                  {"sale_dt": "2024-01-14"}]
    monkeypatch.setattr(hive_utils, "list_table_partitions", lambda spark, table: partitions)
    assert pu.latest_partition(object(), "synth_core.fact_sales_line", "sale_dt") == "2024-01-15"


def test_latest_partition_empty_table(monkeypatch):
    monkeypatch.setattr(hive_utils, "list_table_partitions", lambda spark, table: [])
    assert pu.latest_partition(object(), "synth_core.fact_sales_line", "sale_dt") is None


@pytest.mark.spark
def test_latest_partition_falls_back_to_data_scan(spark, monkeypatch):
    def broken(spark_session, table):
        raise RuntimeError("SHOW PARTITIONS is not allowed on a view")

    monkeypatch.setattr(hive_utils, "list_table_partitions", broken)
    spark.createDataFrame([("a", "2024-01-14"), ("b", "2024-01-15")], "k STRING, snapshot_dt STRING") \
        .createOrReplaceTempView("tmp_latest_partition_view")
    try:
        assert pu.latest_partition(spark, "tmp_latest_partition_view", "snapshot_dt") == "2024-01-15"
    finally:
        spark.catalog.dropTempView("tmp_latest_partition_view")


class _StubConf(object):
    def __init__(self, values=None):
        self.values = dict(values or {})

    def get(self, key):
        if key not in self.values:
            raise KeyError(key)
        return self.values[key]

    def set(self, key, value):
        self.values[key] = value


class _StubSpark(object):
    def __init__(self, values=None):
        self.conf = _StubConf(values)


def test_enable_dynamic_partition_overwrite_returns_previous():
    stub = _StubSpark({pu.PARTITION_OVERWRITE_MODE_KEY: "STATIC"})
    assert pu.enable_dynamic_partition_overwrite(stub) == "STATIC"
    assert stub.conf.values[pu.PARTITION_OVERWRITE_MODE_KEY] == "dynamic"
    unset = _StubSpark()
    assert pu.enable_dynamic_partition_overwrite(unset) is None
    assert unset.conf.values[pu.PARTITION_OVERWRITE_MODE_KEY] == "dynamic"
