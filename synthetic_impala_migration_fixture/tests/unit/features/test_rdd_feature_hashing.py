import pytest

pytest.importorskip("pyspark")

from synthmart.features import rdd_feature_hashing as h  # noqa: E402


def test_hash_tokens_is_stable():
    assert h.bucket_of("fee", 64) == h.bucket_of("fee", 64)
    sparse = h.hash_tokens(["fee", "fee", "card"], 64)
    assert sum(sparse.values()) == 3
    assert sparse[h.bucket_of("fee", 64)] >= 2
    assert h.hash_tokens(None) == {}


def test_hashed_frame(spark):
    df = spark.createDataFrame([(1, ["fee", "card"]), (2, [])], "customer_sk BIGINT, tags ARRAY<STRING>")
    out = h.hashed_frame(spark, df, "customer_sk", "tags", n_buckets=8)
    assert len(out.columns) == 9
    rows = {r.customer_sk: r for r in out.collect()}
    assert sum(rows[1][1:]) == 2.0
    assert sum(rows[2][1:]) == 0.0
