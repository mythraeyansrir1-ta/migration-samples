"""DataFrame helpers used by staging, core and feature jobs."""

from pyspark.sql import Window
from pyspark.sql import functions as F

from synthmart.common.catalog_columns import column_names, column_type


def dedupe_latest(df, key_cols, order_col):
    """Keep the newest row per key using ROW_NUMBER over a window."""
    w = Window.partitionBy(*key_cols).orderBy(F.col(order_col).desc())
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


def record_hash(cols):
    return F.sha2(F.concat_ws("||", *[F.coalesce(F.col(c).cast("string"), F.lit("")) for c in cols]), 256)


def add_ingest_columns(df, cols_for_hash=None):
    out = df.withColumn("ingest_ts", F.current_timestamp())
    if cols_for_hash:
        out = out.withColumn("record_hash", record_hash(cols_for_hash))
    return out


def cast_to_catalog(df, table):
    """Cast every column present in ``df`` to the type declared in the catalog."""
    exprs = []
    for name in df.columns:
        try:
            exprs.append(F.col(name).cast(column_type(table, name).lower()).alias(name))
        except KeyError:
            exprs.append(F.col(name))
    return df.select(*exprs)


def select_catalog_columns(df, table, include_partitions=True):
    return df.select(*column_names(table, include_partitions=include_partitions))


def missing_columns(df, table, include_partitions=True):
    return [c for c in column_names(table, include_partitions) if c not in df.columns]


def null_safe_join(left, right, keys, how="left"):
    cond = [left[k].eqNullSafe(right[k]) for k in keys]
    joined = left.join(right, cond, how)
    for k in keys:
        joined = joined.drop(right[k])
    return joined
