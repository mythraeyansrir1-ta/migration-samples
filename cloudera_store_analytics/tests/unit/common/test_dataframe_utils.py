"""Tests for store_analytics.common.dataframe_utils (local Spark)."""
import datetime
import hashlib
from decimal import Decimal

import pytest

from store_analytics.common import dataframe_utils as du
from store_analytics.common.exceptions import SchemaMismatchError

pytestmark = pytest.mark.spark

pyspark = pytest.importorskip("pyspark")
from pyspark.sql import functions as F  # noqa: E402


def _rows(df, *columns):
    return [tuple(r[c] for c in columns) for r in df.collect()]


def test_to_snake_case():
    assert du.to_snake_case("TxnID") == "txn_id"
    assert du.to_snake_case("Order Ts") == "order_ts"
    assert du.to_snake_case("HTTPStatus") == "http_status"
    assert du.to_snake_case("  unit-price ($) ") == "unit_price"
    assert du.to_snake_case("2nd_line") == "c_2nd_line"
    assert du.to_snake_case("***") == "col"


def test_standardize_column_names_handles_collisions(spark):
    df = spark.createDataFrame([(1, 2, 3)], ["StoreID", "store id", "Net.Amt"])
    assert du.standardize_column_names(df).columns == ["store_id", "store_id_2", "net_amt"]


def test_rename_columns(spark):
    df = spark.createDataFrame([(1, "a")], "txnid INT, storeid STRING")
    assert du.rename_columns(df, {"txnid": "txn_id"}).columns == ["txn_id", "storeid"]
    with pytest.raises(SchemaMismatchError):
        du.rename_columns(df, {"missing": "x"})


def test_trim_string_columns(spark):
    df = spark.createDataFrame([("  S0101 ", " R01 ", 5), ("   ", "R02", 6)], "store_id STRING, register_id STRING, qty INT")
    trimmed = du.trim_string_columns(df)
    assert _rows(trimmed, "store_id", "register_id", "qty") == [("S0101", "R01", 5), ("", "R02", 6)]
    only_store = du.trim_string_columns(df, columns=["store_id", "qty"], empty_as_null=True)
    assert _rows(only_store, "store_id", "register_id") == [("S0101", " R01 "), (None, "R02")]
    assert only_store.columns == df.columns


def test_cast_columns_keeps_order_and_nulls_bad_values(spark):
    df = spark.createDataFrame([("10.505", "3", "x"), ("oops", "4", "y")], "amt STRING, qty STRING, tag STRING")
    cast = du.cast_columns(df, {"amt": "decimal(18,2)", "qty": "int"})
    assert cast.columns == ["amt", "qty", "tag"]
    assert dict(cast.dtypes)["amt"] == "decimal(18,2)"
    assert _rows(cast, "amt", "qty") == [(Decimal("10.51"), 3), (None, 4)]
    with pytest.raises(SchemaMismatchError):
        du.cast_columns(df, {"nope": "int"})


def test_deduplicate_keep_last_and_first(spark):
    rows = [("T1", 1, "2024-01-15 10:00:00", "a"),
            ("T1", 1, "2024-01-15 11:00:00", "b"),
            ("T1", 1, None, "c"),
            ("T2", 1, "2024-01-15 09:00:00", "d")]
    df = spark.createDataFrame(rows, "txn_id STRING, line_nbr INT, load_ts STRING, val STRING")
    last = du.deduplicate(df, ["txn_id", "line_nbr"], ["load_ts"], keep="last")
    assert sorted(_rows(last, "txn_id", "val")) == [("T1", "b"), ("T2", "d")]
    first = du.deduplicate(df, ["txn_id", "line_nbr"], ["load_ts"], keep="first")
    assert sorted(_rows(first, "txn_id", "val")) == [("T1", "a"), ("T2", "d")]
    explicit = du.deduplicate(df, ["txn_id"], [F.col("val").desc()])
    assert sorted(_rows(explicit, "txn_id", "val")) == [("T1", "c"), ("T2", "d")]
    assert du.deduplicate(df, ["txn_id"], []).count() == 2
    assert "_sa_rn" not in last.columns
    with pytest.raises(ValueError):
        du.deduplicate(df, ["txn_id"], ["load_ts"], keep="middle")
    with pytest.raises(ValueError):
        du.deduplicate(df, [], ["load_ts"])


def test_add_audit_columns(spark):
    df = spark.createDataFrame([(1,)], "id INT")
    fixed = du.add_audit_columns(df, load_ts=datetime.datetime(2024, 1, 16, 2, 0, 0))
    assert fixed.collect()[0]["load_ts"] == datetime.datetime(2024, 1, 16, 2, 0, 0)
    from_string = du.add_audit_columns(df, load_ts="2024-01-16 03:15:00")
    assert from_string.collect()[0]["load_ts"] == datetime.datetime(2024, 1, 16, 3, 15, 0)
    current = du.add_audit_columns(fixed)
    assert current.columns == ["id", "load_ts"]
    assert dict(current.dtypes)["load_ts"] == "timestamp"


def test_add_record_hash_is_null_safe_and_stable(spark):
    df = spark.createDataFrame([("a", None), ("a", ""), ("a", "b")], "c1 STRING, c2 STRING")
    hashed = du.add_record_hash(df, ["c1", "c2"])
    values = [r["record_hash"] for r in hashed.collect()]
    assert len(set(values)) == 3
    assert values[2] == hashlib.sha256(b"a||b").hexdigest()
    assert values[0] == hashlib.sha256(b"a||\\N").hexdigest()
    with pytest.raises(SchemaMismatchError):
        du.add_record_hash(df, ["c3"])


def test_add_record_hash_with_complex_types(spark):
    df = spark.createDataFrame([("S0101", {"color": "red"}, ["x", "y"])],
                               "store_id STRING, attributes MAP<STRING,STRING>, tags ARRAY<STRING>")
    hashed = du.add_record_hash(df, ["store_id", "attributes", "tags"], out_col="scd_hash")
    value = hashed.collect()[0]["scd_hash"]
    assert len(value) == 64
    assert value == hashlib.sha256(b'S0101||{"color":"red"}||["x","y"]').hexdigest()


def test_union_all_by_name_fills_missing_columns(spark):
    pos = spark.createDataFrame([("T1", "STORE", Decimal("10.00"))], "txn_id STRING, channel STRING, net_amt DECIMAL(18,2)")
    web = spark.createDataFrame([("W1", "WEB", "anon-1")], "txn_id STRING, channel STRING, anonymous_id STRING")
    union = du.union_all_by_name([pos, None, web])
    assert union.columns == ["txn_id", "channel", "net_amt", "anonymous_id"]
    assert dict(union.dtypes)["net_amt"] == "decimal(18,2)"
    assert sorted(_rows(union, "txn_id", "net_amt", "anonymous_id")) == [
        ("T1", Decimal("10.00"), None), ("W1", None, "anon-1")]
    with pytest.raises(ValueError):
        du.union_all_by_name([None])


def test_align_to_columns(spark):
    df = spark.createDataFrame([(1, "a")], "id INT, name STRING")
    aligned = du.align_to_columns(df, ["name", "id", "qty"], types={"qty": "int"})
    assert aligned.columns == ["name", "id", "qty"]
    assert dict(aligned.dtypes)["qty"] == "int"


def test_split_valid_invalid_treats_null_as_invalid(spark):
    df = spark.createDataFrame([(1, 5), (2, -1), (3, None)], "id INT, qty INT")
    valid, invalid = du.split_valid_invalid(df, "qty > 0")
    assert _rows(valid, "id") == [(1,)]
    assert sorted(_rows(invalid, "id")) == [(2,), (3,)]
    valid, invalid = du.split_valid_invalid(df, F.col("qty").isNotNull())
    assert valid.count() == 2 and invalid.count() == 1


def test_with_partition_col_moves_partition_last(spark):
    df = spark.createDataFrame([(datetime.datetime(2024, 1, 15, 23, 59), "T1")], "txn_ts TIMESTAMP, txn_id STRING")
    out = du.with_partition_col(df, "txn_ts", "business_dt")
    assert out.columns == ["txn_ts", "txn_id", "business_dt"]
    assert out.collect()[0]["business_dt"] == "2024-01-15"
    monthly = du.with_partition_col(df, "txn_ts", "snapshot_month", fmt="yyyy-MM")
    assert monthly.collect()[0]["snapshot_month"] == "2024-01"
    same = spark.createDataFrame([("2024-01-15 10:00:00", 1)], "business_dt STRING, x INT")
    rewritten = du.with_partition_col(same, "business_dt", "business_dt")
    assert rewritten.columns == ["x", "business_dt"]
    assert rewritten.collect()[0]["business_dt"] == "2024-01-15"
    with pytest.raises(SchemaMismatchError):
        du.with_partition_col(df, "nope", "business_dt")


def test_coalesce_by_estimated_size(spark):
    df = spark.range(0, 1000).repartition(8)
    assert du.coalesce_by_estimated_size(df, target_mb=1, est_row_bytes=100, row_count=1000).rdd.getNumPartitions() == 1
    big = du.coalesce_by_estimated_size(df, target_mb=1, est_row_bytes=1024 * 1024 * 3, row_count=1000)
    assert big.rdd.getNumPartitions() == 8   # never repartitioned upwards
    counted = du.coalesce_by_estimated_size(df, target_mb=1, est_row_bytes=1000)
    assert counted.rdd.getNumPartitions() == 1


def test_assert_columns(spark):
    df = spark.createDataFrame([(1, 2)], "a INT, b INT")
    assert du.assert_columns(df, ["a", "b"]) is True
    with pytest.raises(SchemaMismatchError) as info:
        du.assert_columns(df, ["a", "c", "d"])
    assert "c, d" in str(info.value)
    assert [d["column_name"] for d in info.value.differences] == ["c", "d"]


def test_to_decimal_rounds_half_up(spark):
    df = spark.createDataFrame([(2.675, "1.005"), (-2.675, "7")], "d DOUBLE, s STRING")
    out = df.select(du.to_decimal("d").alias("d2"), du.to_decimal(F.col("s"), 18, 2).alias("s2"),
                    du.to_decimal("d", 10, 4).alias("d4"))
    assert dict(out.dtypes)["d2"] == "decimal(18,2)"
    assert _rows(out, "d2", "s2", "d4") == [(Decimal("2.68"), Decimal("1.01"), Decimal("2.6750")),
                                            (Decimal("-2.68"), Decimal("7.00"), Decimal("-2.6750"))]


def test_safe_divide(spark):
    df = spark.createDataFrame([(10.0, 4.0), (1.0, 0.0), (1.0, None)], "num DOUBLE, den DOUBLE")
    out = df.select(du.safe_divide("num", "den").alias("ratio"))
    assert [r["ratio"] for r in out.collect()] == [2.5, None, None]


def test_explode_with_index(spark):
    df = spark.createDataFrame([("W1", ["SKU0000101", "SKU0000102"]), ("W2", [])], "order_id STRING, items ARRAY<STRING>")
    exploded = du.explode_with_index(df, "items", "sku_id", "item_pos")
    assert exploded.columns == ["order_id", "item_pos", "sku_id"]
    assert _rows(exploded, "order_id", "item_pos", "sku_id") == [("W1", 0, "SKU0000101"), ("W1", 1, "SKU0000102")]
    outer = du.explode_with_index(df, "items", "sku_id", "item_pos", outer=True)
    assert sorted(_rows(outer, "order_id", "sku_id"), key=lambda r: (r[0], r[1] or "")) == [
        ("W1", "SKU0000101"), ("W1", "SKU0000102"), ("W2", None)]
    with pytest.raises(SchemaMismatchError):
        du.explode_with_index(df, "lines", "x", "pos")


def test_null_ratio_and_value_counts(spark):
    df = spark.createDataFrame([("A",), (None,), ("A",), ("B",)], "tier STRING")
    assert du.null_ratio(df, "tier") == 0.25
    assert du.null_ratio(df.filter("1 = 0"), "tier") == 0.0
    assert du.value_counts(df, "tier") == [("A", 2), (None, 1), ("B", 1)]
    assert du.value_counts(df, "tier", limit=1) == [("A", 2)]
