import pytest

pytest.importorskip("pyspark")

from synthmart.data_engineering import surrogate_keys as sk  # noqa: E402


def test_next_key_start():
    assert sk.next_key_start(None) == 1
    assert sk.next_key_start(41) == 42


def test_assign_stable_keys_reuses_issued_keys(spark):
    existing = spark.createDataFrame([("P1", 10), ("P2", 11)], "code string, key bigint")
    incoming = spark.createDataFrame([("P2", "x"), ("P3", "y"), ("P0", "z")], "code string, name string")
    keys = {r.code: r.key for r in sk.assign_stable_keys(existing, incoming, "code", "key").collect()}
    assert keys == {"P2": 11, "P0": 12, "P3": 13}


def test_assign_fast_keys_adds_column(spark):
    df = spark.createDataFrame([("a",), ("b",)], "v string")
    out = sk.assign_fast_keys(df, "k", offset=100)
    assert all(r.k >= 100 for r in out.collect())
