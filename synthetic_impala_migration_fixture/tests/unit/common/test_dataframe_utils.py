import datetime as dt

import pytest

pytest.importorskip("pyspark")

from synthmart.common import dataframe_utils as du  # noqa: E402
from synthmart.common import table_names as tn  # noqa: E402
from synthmart.common.catalog_columns import column_names  # noqa: E402


def test_dedupe_latest_keeps_newest(spark):
    df = spark.createDataFrame(
        [("A1", "2024-03-30", 1), ("A1", "2024-03-31", 2), ("A2", "2024-03-29", 3)],
        ["account_id", "load_date", "v"])
    out = {r.account_id: r.v for r in du.dedupe_latest(df, ["account_id"], "load_date").collect()}
    assert out == {"A1": 2, "A2": 3}


def test_record_hash_is_stable_and_null_safe(spark):
    df = spark.createDataFrame([("a", None), ("a", None), ("a", "b")], "x string, y string")
    hashes = [r.h for r in df.select(du.record_hash(["x", "y"]).alias("h")).collect()]
    assert hashes[0] == hashes[1] != hashes[2]
    assert len(hashes[0]) == 64


def test_add_ingest_columns(spark):
    df = du.add_ingest_columns(spark.createDataFrame([("a",)], ["x"]), cols_for_hash=["x"])
    assert set(df.columns) == {"x", "ingest_ts", "record_hash"}


def test_cast_to_catalog_and_column_helpers(spark):
    df = spark.createDataFrame([("T1", "12.30", "2024-03-31 10:00:00", "extra")],
                               ["txn_id", "amount", "txn_ts", "not_in_catalog"])
    typed = du.cast_to_catalog(df, tn.STG_TRANSACTIONS)
    types = dict(typed.dtypes)
    assert types["amount"] == "decimal(18,2)"
    assert types["txn_ts"] == "timestamp"
    assert types["not_in_catalog"] == "string"
    row = typed.first()
    assert row.txn_ts == dt.datetime(2024, 3, 31, 10, 0)
    missing = du.missing_columns(typed, tn.STG_TRANSACTIONS)
    assert "txn_date" in missing and "amount" not in missing


def test_select_catalog_columns_orders_output(spark):
    cols = column_names(tn.CORE_DIM_BRANCH)
    df = spark.createDataFrame([(1, "BR01", "Branch 01", "NORTH", "2001-01-01")], list(reversed(cols)))
    assert du.select_catalog_columns(df, tn.CORE_DIM_BRANCH).columns == cols


def test_null_safe_join_matches_nulls(spark):
    left = spark.createDataFrame([("A", None, 1), ("B", "x", 2)], "k1 string, k2 string, v int")
    right = spark.createDataFrame([("A", None, "hit"), ("B", "y", "miss")], "k1 string, k2 string, label string")
    out = {r.v: r.label for r in du.null_safe_join(left, right, ["k1", "k2"]).collect()}
    assert out == {1: "hit", 2: None}
