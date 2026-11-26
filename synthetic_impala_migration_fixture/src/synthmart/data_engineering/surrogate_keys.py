"""Surrogate key assignment for dimensions."""

from pyspark.sql import Window
from pyspark.sql import functions as F


def next_key_start(max_existing):
    return (max_existing or 0) + 1


def assign_stable_keys(existing, incoming, key_col, sk_col):
    """Reuse keys already issued for a business key; new keys continue after the max."""
    issued = existing.select(key_col, sk_col).distinct()
    max_sk = existing.agg(F.max(sk_col)).collect()[0][0]
    joined = incoming.join(issued, key_col, "left")
    fresh = (joined.filter(F.col(sk_col).isNull()).drop(sk_col)
             .withColumn(sk_col, (F.row_number().over(Window.orderBy(key_col))
                                  + F.lit(next_key_start(max_sk) - 1)).cast("bigint")))
    return joined.filter(F.col(sk_col).isNotNull()).unionByName(fresh)


def assign_fast_keys(df, sk_col, offset=0):
    """Keys for full-rebuild type-1 dimensions without a global sort."""
    return df.withColumn(sk_col, (F.monotonically_increasing_id() + F.lit(offset)).cast("bigint"))
