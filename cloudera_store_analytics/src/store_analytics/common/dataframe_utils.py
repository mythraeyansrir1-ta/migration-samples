"""DataFrame helpers shared by ingestion, staging, core and feature jobs.

Written against the Spark 2.4 API on CDH 6.3: no ``DataFrame.transform``, no
``unionByName(allowMissingColumns=...)``, no ``F.percentile_approx``.  Helpers either return a
new DataFrame / Column or compute a small aggregate on the driver - none of them collect
row-level data.
"""
import datetime
import logging
import math
import re
from collections import OrderedDict
from functools import reduce

from pyspark.sql import Column, Window
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, DecimalType, MapType, StringType, StructType

from store_analytics.common.exceptions import SchemaMismatchError

LOG = logging.getLogger(__name__)

#: Placeholder for NULL inside record hashes so (NULL, 'a') and ('', 'a') hash differently.
NULL_HASH_TOKEN = "\\N"
HASH_SEPARATOR = "||"
LOAD_TS_COLUMN = "load_ts"
_ROW_NUMBER_COL = "_sa_rn"


def _col(name):
    """Column reference that tolerates dots/spaces in names (raw landing headers)."""
    if isinstance(name, Column):
        return name
    if re.match(r"^[A-Za-z_][A-Za-z0-9_]*$", name):
        return F.col(name)
    return F.col("`%s`" % name.replace("`", "``"))


def to_snake_case(name):
    """``TxnID`` -> ``txn_id``, ``Order Ts`` -> ``order_ts``, ``HTTPStatus`` -> ``http_status``."""
    text = str(name).strip()
    text = re.sub(r"([A-Z]+)([A-Z][a-z])", r"\1_\2", text)
    text = re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", text)
    text = re.sub(r"[^0-9A-Za-z]+", "_", text)
    text = re.sub(r"_+", "_", text).strip("_").lower()
    if not text:
        text = "col"
    if text[0].isdigit():
        text = "c_" + text
    return text


def standardize_column_names(df):
    """Rename every column to lower snake_case; collisions get ``_2``, ``_3`` suffixes."""
    used = set()
    names = []
    for original in df.columns:
        base = to_snake_case(original)
        name, suffix = base, 1
        while name in used:
            suffix += 1
            name = "%s_%d" % (base, suffix)
        used.add(name)
        names.append(name)
    renamed = [(o, n) for o, n in zip(df.columns, names) if o != n]
    if renamed:
        LOG.debug("Standardized column names: %s", ", ".join("%s->%s" % pair for pair in renamed))
    return df.toDF(*names)


def rename_columns(df, mapping):
    """Rename columns per ``{old: new}``; unknown old names raise :class:`SchemaMismatchError`."""
    missing = [old for old in mapping if old not in df.columns]
    if missing:
        raise SchemaMismatchError("cannot rename missing column(s): %s" % ", ".join(missing))
    return df.select(*[_col(c).alias(mapping.get(c, c)) for c in df.columns])


def trim_string_columns(df, columns=None, empty_as_null=False):
    """Trim whitespace on string columns (all of them, or only ``columns``).

    ``empty_as_null`` additionally turns empty strings into NULL - the delimited POS and
    returns files pad optional fields with blanks.
    """
    string_cols = set(f.name for f in df.schema.fields if isinstance(f.dataType, StringType))
    targets = string_cols if columns is None else set(c for c in columns if c in string_cols)
    exprs = []
    for name in df.columns:
        if name in targets:
            trimmed = F.trim(_col(name))
            if empty_as_null:
                trimmed = F.when(trimmed == "", F.lit(None).cast("string")).otherwise(trimmed)
            exprs.append(trimmed.alias(name))
        else:
            exprs.append(_col(name))
    return df.select(*exprs)


def cast_columns(df, type_map):
    """Cast columns per ``{column: spark_type}`` keeping the column order.

    Types are DDL strings (``"decimal(18,2)"``) or DataType objects.  Invalid values become
    NULL (Spark 2.4 cast semantics); callers count NULLs to detect bad input.
    """
    missing = [c for c in type_map if c not in df.columns]
    if missing:
        raise SchemaMismatchError("cannot cast missing column(s): %s" % ", ".join(missing))
    return df.select(*[_col(c).cast(type_map[c]).alias(c) if c in type_map else _col(c) for c in df.columns])


def deduplicate(df, key_cols, order_cols, keep="last"):
    """Keep one row per key: the last (or first) by ``order_cols``.

    String order columns sort descending for ``keep="last"`` and ascending for
    ``keep="first"``, NULLs last either way.  Column objects are used as given (they may
    already carry an explicit direction).  Without order columns an arbitrary row is kept.
    """
    if keep not in ("first", "last"):
        raise ValueError("keep must be 'first' or 'last', got %r" % (keep,))
    keys = list(key_cols)
    if not keys:
        raise ValueError("deduplicate needs at least one key column")
    if not order_cols:
        return df.dropDuplicates(keys)
    orders = []
    for order in order_cols:
        if isinstance(order, Column):
            orders.append(order)
        elif keep == "last":
            orders.append(_col(order).desc_nulls_last())
        else:
            orders.append(_col(order).asc_nulls_last())
    window = Window.partitionBy(*[_col(k) for k in keys]).orderBy(*orders)
    return (df.withColumn(_ROW_NUMBER_COL, F.row_number().over(window))
              .filter(F.col(_ROW_NUMBER_COL) == 1)
              .drop(_ROW_NUMBER_COL))


def add_audit_columns(df, load_ts=None):
    """Add/replace ``load_ts`` (``current_timestamp()`` unless a timestamp is given)."""
    if load_ts is None:
        value = F.current_timestamp()
    elif isinstance(load_ts, datetime.datetime):
        value = F.lit(load_ts.strftime("%Y-%m-%d %H:%M:%S.%f")).cast("timestamp")
    else:
        value = F.lit(str(load_ts)).cast("timestamp")
    return df.withColumn(LOAD_TS_COLUMN, value)


def add_record_hash(df, cols, out_col="record_hash"):
    """SHA-256 over ``cols`` (NULL-safe, complex types serialised as JSON) into ``out_col``.

    Used for change detection (SCD hashes, CDC record hashes): the separator and NULL token
    must never change, or every row of every dimension looks modified on the next run.
    """
    missing = [c for c in cols if c not in df.columns]
    if missing:
        raise SchemaMismatchError("cannot hash missing column(s): %s" % ", ".join(missing))
    types = dict((f.name, f.dataType) for f in df.schema.fields)
    parts = []
    for name in cols:
        if isinstance(types[name], (StructType, ArrayType, MapType)):
            as_text = F.to_json(_col(name))
        else:
            as_text = _col(name).cast("string")
        parts.append(F.coalesce(as_text, F.lit(NULL_HASH_TOKEN)))
    return df.withColumn(out_col, F.sha2(F.concat_ws(HASH_SEPARATOR, *parts), 256))


def union_all_by_name(dfs):
    """Union DataFrames by column name, adding NULL columns where a frame lacks one.

    The result has the columns of the first frame followed by columns that only appear
    in later frames; a column's type is taken from its first occurrence.
    """
    frames = [d for d in dfs if d is not None]
    if not frames:
        raise ValueError("union_all_by_name needs at least one DataFrame")
    columns = OrderedDict()
    for frame in frames:
        for field in frame.schema.fields:
            columns.setdefault(field.name, field.dataType)
    aligned = []
    for frame in frames:
        present = set(frame.columns)
        aligned.append(frame.select(*[
            _col(name) if name in present else F.lit(None).cast(dtype).alias(name)
            for name, dtype in columns.items()
        ]))
    return reduce(lambda left, right: left.unionByName(right), aligned)


def align_to_columns(df, columns, types=None):
    """Select ``columns`` in that order, adding NULLs (cast per ``types``) for missing ones."""
    present = set(df.columns)
    exprs = []
    for name in columns:
        if name in present:
            exprs.append(_col(name))
        else:
            dtype = (types or {}).get(name, "string")
            exprs.append(F.lit(None).cast(dtype).alias(name))
    return df.select(*exprs)


def split_valid_invalid(df, condition):
    """Split on ``condition`` (Column or SQL string); rows where it is NULL count as invalid."""
    cond = F.expr(condition) if isinstance(condition, str) else condition
    flag = F.coalesce(cond, F.lit(False))
    return df.filter(flag), df.filter(~flag)


def with_partition_col(df, src_col, partition_col, fmt="yyyy-MM-dd"):
    """Derive a string partition column from a date/timestamp column and move it last.

    ``insertInto`` is positional and partition columns come last in Hive tables, so the
    derived column is always the final column (``src_col`` may equal ``partition_col``).
    """
    if src_col not in df.columns:
        raise SchemaMismatchError("partition source column %s not found" % src_col)
    tmp = "_sa_partition_value"
    derived = df.withColumn(tmp, F.date_format(_col(src_col), fmt))
    if partition_col in derived.columns:
        derived = derived.drop(partition_col)
    return derived.withColumnRenamed(tmp, partition_col)


def coalesce_by_estimated_size(df, target_mb=256, est_row_bytes=200, row_count=None):
    """Reduce the partition count so output files land near ``target_mb`` each.

    Avoids the small-files problem on HDFS (NameNode heap) for daily partitions.  Pass
    ``row_count`` when it is already known; otherwise the frame is counted, which runs a
    Spark job.  The frame is never repartitioned upwards.
    """
    if row_count is None:
        LOG.debug("coalesce_by_estimated_size: counting rows to size the output")
        row_count = df.count()
    target_bytes = float(target_mb) * 1024 * 1024
    wanted = max(1, int(math.ceil(row_count * float(est_row_bytes) / target_bytes)))
    current = df.rdd.getNumPartitions()
    if wanted < current:
        LOG.info("Coalescing %d -> %d partitions (~%d rows, target %s MB/file)", current, wanted, row_count,
                 target_mb)
        return df.coalesce(wanted)
    return df


def assert_columns(df, required):
    """Raise :class:`SchemaMismatchError` listing every required column missing from ``df``."""
    missing = [c for c in required if c not in df.columns]
    if missing:
        raise SchemaMismatchError("missing required column(s): %s" % ", ".join(missing),
                                  differences=[{"column_name": c, "change_type": "REMOVED"} for c in missing])
    return True


def to_decimal(col, precision=18, scale=2):
    """Column cast to ``DECIMAL(precision, scale)``, rounded half-up first (no truncation)."""
    source = _col(col) if isinstance(col, str) else col
    return F.round(source.cast(DecimalType(38, 10)), scale).cast(DecimalType(precision, scale))


def safe_divide(num, den):
    """``num / den`` as a Column, NULL when the denominator is NULL or zero."""
    numerator = _col(num) if isinstance(num, str) else num
    denominator = _col(den) if isinstance(den, str) else den
    return F.when(denominator.isNull() | (denominator == 0), F.lit(None)).otherwise(numerator / denominator)


def explode_with_index(df, array_col, alias, index_alias, outer=False):
    """Explode ``array_col`` into ``alias`` plus its 0-based position ``index_alias``.

    The array column itself is dropped.  ``outer=True`` keeps rows with empty or NULL
    arrays (``posexplode_outer``), e.g. web orders that failed item parsing.
    """
    if array_col not in df.columns:
        raise SchemaMismatchError("array column %s not found" % array_col)
    explode_fn = F.posexplode_outer if outer else F.posexplode
    others = [_col(c) for c in df.columns if c != array_col]
    return df.select(*(others + [explode_fn(_col(array_col)).alias(index_alias, alias)]))


def null_ratio(df, column):
    """Fraction of NULLs in ``column`` (0.0 for an empty frame)."""
    row = df.agg(F.count(F.lit(1)).alias("total"), F.count(_col(column)).alias("non_null")).collect()[0]
    total = row["total"] or 0
    if not total:
        return 0.0
    return float(total - row["non_null"]) / total


def value_counts(df, column, limit=20):
    """Most frequent values of ``column`` as ``[(value, count)]`` - for log lines and alerts."""
    rows = (df.groupBy(_col(column).alias("value")).count()
              .orderBy(F.col("count").desc(), F.col("value").asc_nulls_first())
              .limit(int(limit)).collect())
    return [(row["value"], row["count"]) for row in rows]
