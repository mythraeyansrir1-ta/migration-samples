"""Tests for engineering.core.surrogate_keys."""
import pytest

from store_analytics.common.exceptions import DataQualityError, SchemaMismatchError
from store_analytics.common.table_registry import Tables
from store_analytics.engineering.core import surrogate_keys as sk
from store_analytics.engineering.core.surrogate_keys import UNKNOWN_SK

from sa_testkit.builders import dim_customer_df, dim_product_df, dim_store_df
from sa_testkit.spark_helpers import create_df, rows_as_dicts

pytestmark = pytest.mark.spark


def test_unknown_sk_is_minus_one():
    assert UNKNOWN_SK == -1


def test_max_surrogate_key_ignores_unknown_members(spark):
    frame = create_df(spark, [{"k": -1}, {"k": -2}, {"k": 7}, {"k": None}], "k BIGINT")
    assert sk.max_surrogate_key(frame, "k") == 7
    assert sk.max_surrogate_key(create_df(spark, [{"k": -1}], "k BIGINT"), "k") == 0
    assert sk.max_surrogate_key(None, "k") == 0
    with pytest.raises(SchemaMismatchError):
        sk.max_surrogate_key(frame, "missing")


@pytest.mark.parametrize("method", ["window", "zip"])
def test_assign_surrogate_keys_is_deterministic(spark, method):
    frame = create_df(spark, [{"id": "S0104"}, {"id": "S0101"}, {"id": "S0103"}], "id STRING")
    numbered = sk.assign_surrogate_keys(frame, ["id"], "store_sk", start_after=10, method=method)
    assert numbered.columns[0] == "store_sk"
    assert dict((r["id"], r["store_sk"]) for r in rows_as_dicts(numbered)) == {"S0101": 11, "S0103": 12, "S0104": 13}


def test_assign_surrogate_keys_validates_arguments(spark):
    frame = create_df(spark, [{"id": "a"}], "id STRING")
    with pytest.raises(ValueError):
        sk.assign_surrogate_keys(frame, [], "x_sk")
    with pytest.raises(ValueError):
        sk.assign_surrogate_keys(frame, ["id"], "x_sk", method="hash")
    with pytest.raises(ValueError):
        sk.assign_surrogate_keys(frame, ["id"], "x_sk", start_after=-3)


def test_stable_surrogate_keys_keeps_existing_and_numbers_new(spark):
    existing = dim_store_df(spark)
    incoming = create_df(spark, [{"store_id": "S0101"}, {"store_id": "S0900"}, {"store_id": "S0150"},
                                 {"store_id": "S0149"}], "store_id STRING")
    keyed, new_count = sk.stable_surrogate_keys(incoming, existing, ["store_id"], "store_sk")
    keys = dict((r["store_id"], r["store_sk"]) for r in rows_as_dicts(keyed))
    assert new_count == 2
    assert keys == {"S0101": 1, "S0900": 13, "S0149": 14, "S0150": 15}
    first, count = sk.stable_surrogate_keys(incoming, None, ["store_id"], "store_sk")
    assert count == 4 and sorted(r["store_sk"] for r in rows_as_dicts(first)) == [1, 2, 3, 4]


def test_lookup_without_as_of_uses_current_version(spark):
    facts = create_df(spark, [{"line": 1, "sku_id": "SKU0000124"}, {"line": 2, "sku_id": "SKU9999999"},
                              {"line": 3, "sku_id": None}], "line INT, sku_id STRING")
    looked_up = sk.lookup_surrogate_key(facts, dim_product_df(spark), ["sku_id"], ["sku_id"], "product_sk")
    keys = dict((r["line"], r["product_sk"]) for r in rows_as_dicts(looked_up))
    assert keys == {1: 13, 2: UNKNOWN_SK, 3: UNKNOWN_SK}
    assert looked_up.columns == ["line", "sku_id", "product_sk"]


def test_lookup_as_of_picks_the_version_valid_at_the_sale(spark):
    facts = create_df(spark, [
        {"line": 1, "sku_id": "SKU0000124", "sale_ts": "2023-11-01 10:00:00"},
        {"line": 2, "sku_id": "SKU0000124", "sale_ts": "2024-01-15 10:00:00"},
        # before the launch of the SKU (back-dated catalog entry): earliest version
        {"line": 3, "sku_id": "SKU0000124", "sale_ts": "2020-01-01 10:00:00"},
        {"line": 4, "sku_id": "SKU0000101", "sale_ts": "2024-01-15 10:00:00"},
    ], "line INT, sku_id STRING, sale_ts TIMESTAMP")
    looked_up = sk.lookup_surrogate_key(facts, dim_product_df(spark), ["sku_id"], ["sku_id"], "product_sk",
                                        out_col="psk", as_of_col="sale_ts")
    keys = dict((r["line"], r["psk"]) for r in rows_as_dicts(looked_up))
    assert keys == {1: 8, 2: 13, 3: 8, 4: 1}
    assert looked_up.count() == 4
    assert not [c for c in looked_up.columns if c.startswith("_sa_")]


def test_lookup_as_of_survives_overlapping_versions(spark):
    customers = dim_customer_df(spark)
    overlap = customers.where("customer_sk = 10").withColumn("customer_sk", customers["customer_sk"] + 100)
    facts = create_df(spark, [{"txn": "T1", "loyalty_id": "L000100608", "sale_ts": "2024-01-15 09:00:00"},
                              {"txn": "T2", "loyalty_id": "L000100608", "sale_ts": "2023-10-01 09:00:00"}],
                      "txn STRING, loyalty_id STRING, sale_ts TIMESTAMP")
    looked_up = sk.lookup_surrogate_key(facts, customers.union(overlap), ["loyalty_id"], ["loyalty_id"],
                                        "customer_sk", as_of_col="sale_ts", broadcast=True)
    keys = dict((r["txn"], r["customer_sk"]) for r in rows_as_dicts(looked_up))
    assert looked_up.count() == 2
    assert keys["T2"] == 8
    assert keys["T1"] in (10, 110)


def test_lookup_rejects_mismatched_keys(spark):
    facts = create_df(spark, [{"a": "x"}], "a STRING")
    with pytest.raises(ValueError):
        sk.lookup_surrogate_key(facts, facts, ["a"], [], "a_sk")


def test_ensure_unknown_member_adds_exactly_one_row(spark):
    stores = dim_store_df(spark)
    with_unknown = sk.ensure_unknown_member(stores, "store_sk", {"store_name": "Unknown store"})
    twice = sk.ensure_unknown_member(with_unknown, "store_sk")
    unknown = [r for r in rows_as_dicts(twice) if r["store_sk"] == UNKNOWN_SK]
    assert len(unknown) == 1
    assert unknown[0]["is_active"] is False and unknown[0]["store_id"] is None
    named = [r for r in rows_as_dicts(with_unknown) if r["store_sk"] == UNKNOWN_SK][0]
    assert named["store_name"] == "Unknown store"
    assert twice.count() == stores.count() + 1


def test_report_and_validation(spark):
    products = dim_product_df(spark)
    report = sk.validate_surrogate_keys(products, "product_sk", key_cols=["sku_id"], current_only=True,
                                        table_name=Tables.DIM_PRODUCT)
    assert report["duplicate_keys"] == 0 and report["max_sk"] == 13 and report["rows"] == 13
    duplicated = products.union(products.where("product_sk = 1"))
    with pytest.raises(DataQualityError) as err:
        sk.validate_surrogate_keys(duplicated, "product_sk", key_cols=["sku_id"], current_only=True)
    assert "duplicated product_sk" in str(err.value)
    nulls = create_df(spark, [{"k": None, "id": "a"}, {"k": 1, "id": "b"}], "k BIGINT, id STRING")
    assert sk.surrogate_key_report(nulls, "k")["null_sk"] == 1
