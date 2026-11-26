"""Hashing-trick encoding of high-cardinality token lists using the RDD API.

Kept on RDDs because it pre-dates pyspark.ml.feature.FeatureHasher (Spark 2.3)
and the scoring code depends on its exact bucket layout.
"""

import zlib

DEFAULT_BUCKETS = 64


def bucket_of(token, n_buckets=DEFAULT_BUCKETS):
    return zlib.crc32(token.encode("utf-8")) % n_buckets


def hash_tokens(tokens, n_buckets=DEFAULT_BUCKETS):
    """Return a sparse {bucket: count} dict for a token list (pure)."""
    out = {}
    for token in tokens or []:
        b = bucket_of(token, n_buckets)
        out[b] = out.get(b, 0) + 1
    return out


def _hash_partition(rows, key, column, n_buckets):
    for row in rows:
        yield (row[key], hash_tokens(row[column], n_buckets))


def hash_column(df, key, column, n_buckets=DEFAULT_BUCKETS):
    """RDD of (key, {bucket: count}) via mapPartitions."""
    return df.select(key, column).rdd.mapPartitions(
        lambda rows: _hash_partition(rows, key, column, n_buckets))


def to_dense_rows(hashed_rdd, n_buckets=DEFAULT_BUCKETS):
    def densify(pair):
        key, sparse = pair
        return (key,) + tuple(float(sparse.get(i, 0)) for i in range(n_buckets))
    return hashed_rdd.map(densify)


def hashed_frame(spark, df, key, column, n_buckets=DEFAULT_BUCKETS, prefix="h"):
    cols = [key] + ["%s%02d" % (prefix, i) for i in range(n_buckets)]
    return spark.createDataFrame(to_dense_rows(hash_column(df, key, column, n_buckets), n_buckets), cols)
