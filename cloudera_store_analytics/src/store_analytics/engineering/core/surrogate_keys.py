"""
Surrogate key handling for the synth_core dimensions and the fact builders.

Conventions (docs/data_model.md, "Keys"):

* every dimension has a BIGINT ``<entity>_sk`` (``date_sk`` is the INT ``yyyymmdd``);
* keys are dense, start at 1 and are never re-used: a rebuild keeps the keys already
  handed out and numbers new members after the current maximum (``start_after``);
* ``-1`` (:data:`UNKNOWN_SK`) is the "unknown member": facts whose natural key is missing
  or not (yet) in the dimension get ``-1`` instead of NULL so inner joins in Impala do
  not silently drop sales.  The dimensions carry an explicit ``-1`` row where the BI
  layer needs a label for it (dim_product, dim_customer, dim_store).

Keys are assigned with ``row_number()`` over a global window.  That pulls the *new*
members through a single task, which is fine for dimension deltas (thousands of rows a
day) but not for a first load of 40M customers -- use ``method="zip"`` there, which goes
through ``RDD.zipWithIndex`` and keeps the parallelism (RDE-1311).
"""
import logging

from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.sql.types import LongType, StructField, StructType

from store_analytics.common.constants import UNKNOWN_SK
from store_analytics.common.exceptions import DataQualityError, SchemaMismatchError

LOG = logging.getLogger(__name__)

__all__ = [
    "UNKNOWN_SK",
    "assign_surrogate_keys",
    "max_surrogate_key",
    "lookup_surrogate_key",
    "stable_surrogate_keys",
    "ensure_unknown_member",
    "surrogate_key_report",
    "validate_surrogate_keys",
]

_FACT_ROW_ID = "_sa_fact_row_id"
_MATCH_RANK = "_sa_match_rank"
_DIM_PREFIX = "_sa_dim_"
_ASSIGN_METHODS = ("window", "zip")


def _as_list(cols):
    if cols is None:
        return []
    if isinstance(cols, str):
        return [cols]
    return list(cols)


def _require(df, columns, what):
    missing = [c for c in columns if c not in df.columns]
    if missing:
        raise SchemaMismatchError("%s is missing column(s) %s (has %s)" % (what, ", ".join(missing),
                                                                          ", ".join(df.columns)))


def spark_of(df):
    """SparkSession behind ``df`` (``df.sparkSession`` only exists from Spark 3.3 on)."""
    session = getattr(df, "sparkSession", None)
    if session is None:
        session = df.sql_ctx.sparkSession
    return session


def max_surrogate_key(df, sk_col):
    """Highest surrogate key in ``df`` (0 for an empty frame or only unknown members).

    Negative keys (the unknown member and the legacy ``-2`` "not applicable" rows from the
    2019 loads) are ignored, so new keys always continue after the last real member.
    """
    if df is None:
        return 0
    _require(df, [sk_col], "max_surrogate_key input")
    row = df.where(F.col(sk_col) > 0).agg(F.max(F.col(sk_col)).alias("max_sk")).collect()[0]
    value = row["max_sk"]
    return int(value) if value is not None else 0


def assign_surrogate_keys(df, key_cols, sk_col, start_after=0, method="window", order_cols=None):
    """Add ``sk_col`` numbered ``start_after + 1 .. start_after + n`` to ``df``.

    The numbering is deterministic: rows are ordered by ``order_cols`` (default: the natural
    key columns), so re-running a failed load hands out the same keys.  An existing
    ``sk_col`` column is replaced.  ``method="zip"`` numbers through ``zipWithIndex`` for
    large first loads (see module docstring).
    """
    keys = _as_list(key_cols)
    if not keys:
        raise ValueError("assign_surrogate_keys needs at least one key column")
    if method not in _ASSIGN_METHODS:
        raise ValueError("method must be one of %s, got %r" % (_ASSIGN_METHODS, method))
    _require(df, keys, "assign_surrogate_keys input")
    offset = int(start_after or 0)
    if offset < 0:
        raise ValueError("start_after must not be negative (got %d)" % offset)
    order = _as_list(order_cols) or keys
    base = df.drop(sk_col) if sk_col in df.columns else df

    if method == "window":
        window = Window.orderBy(*[F.col(c).asc_nulls_last() for c in order])
        numbered = base.withColumn(sk_col, (F.row_number().over(window) + F.lit(offset)).cast("bigint"))
        return numbered.select(*([sk_col] + [c for c in base.columns]))

    # zipWithIndex keeps the partitioning; sort first so the numbering is reproducible
    ordered = base.orderBy(*[F.col(c).asc_nulls_last() for c in order])
    schema = StructType([StructField(sk_col, LongType(), False)] + list(base.schema.fields))
    spark = spark_of(base)
    rdd = ordered.rdd.zipWithIndex().map(lambda pair: (pair[1] + 1 + offset,) + tuple(pair[0]))
    return spark.createDataFrame(rdd, schema)


def stable_surrogate_keys(incoming_df, existing_df, key_cols, sk_col, method="window"):
    """Re-use the keys of ``existing_df`` for known members and number new ones after the max.

    Used by the SCD1 dimensions (store, supplier, promotion), which are rebuilt in full every
    day but must never renumber a member.  Returns ``(df_with_sk, new_member_count)``; the
    count is computed on the (small) set of new members only.
    """
    keys = _as_list(key_cols)
    _require(incoming_df, keys, "incoming dimension rows")
    base = incoming_df.drop(sk_col) if sk_col in incoming_df.columns else incoming_df
    if existing_df is None:
        numbered = assign_surrogate_keys(base, keys, sk_col, start_after=0, method=method)
        return numbered, numbered.count()

    _require(existing_df, keys + [sk_col], "existing dimension")
    known = (existing_df.where(F.col(sk_col) > 0)
             .groupBy(*keys).agg(F.max(F.col(sk_col)).alias(sk_col)))
    joined = base.join(known, on=keys, how="left")
    matched = joined.where(F.col(sk_col).isNotNull())
    new_members = joined.where(F.col(sk_col).isNull()).drop(sk_col)
    start_after = max_surrogate_key(existing_df, sk_col)
    numbered_new = assign_surrogate_keys(new_members, keys, sk_col, start_after=start_after, method=method)
    new_count = numbered_new.count()
    if new_count:
        LOG.info("Assigned %d new %s value(s) after %d", new_count, sk_col, start_after)
    columns = [sk_col] + [c for c in base.columns]
    return matched.select(*columns).unionByName(numbered_new.select(*columns)), new_count


def lookup_surrogate_key(fact_df, dim_df, fact_key_cols, dim_key_cols, sk_col, out_col=None, default=UNKNOWN_SK,
                         as_of_col=None, effective_start_col="effective_start_ts", effective_end_col="effective_end_ts",
                         broadcast=False):
    """Attach ``dim_df.<sk_col>`` to every row of ``fact_df`` (as ``out_col``, default ``sk_col``).

    * Rows whose natural key is NULL or has no match get ``default`` (``UNKNOWN_SK``).
    * With ``as_of_col`` the lookup is SCD2-aware: the dimension version whose
      ``[effective_start_col, effective_end_col]`` contains the fact's ``as_of_col`` wins.
      When the dimension has overlapping versions (a known artefact of the 2021 customer
      re-key, RDE-1203) the latest-starting version is taken, so the row count of
      ``fact_df`` never changes.  Facts that pre-date the first version of their key
      (back-dated catalog entries) fall back to the earliest version.
    * Without ``as_of_col`` the dimension is reduced to one row per key first (the current
      version where ``is_current`` exists, else the highest key).

    ``broadcast=True`` hints a broadcast of the (filtered) dimension - right for store,
    promotion and supplier, wrong for dim_customer.
    """
    fact_keys = _as_list(fact_key_cols)
    dim_keys = _as_list(dim_key_cols)
    if len(fact_keys) != len(dim_keys) or not fact_keys:
        raise ValueError("fact_key_cols and dim_key_cols must be non-empty and of equal length")
    out_col = out_col or sk_col
    _require(fact_df, fact_keys + ([as_of_col] if as_of_col else []), "fact frame")
    _require(dim_df, dim_keys + [sk_col], "dimension frame")

    renamed = dict((c, _DIM_PREFIX + c) for c in dim_keys + [sk_col])
    dim_cols = [F.col(c).alias(renamed[c]) for c in dim_keys + [sk_col]]
    if as_of_col:
        _require(dim_df, [effective_start_col, effective_end_col], "SCD2 dimension frame")
        dim_cols += [F.col(effective_start_col).alias(_DIM_PREFIX + "start"),
                     F.col(effective_end_col).alias(_DIM_PREFIX + "end")]
        dim = dim_df.where(F.col(sk_col).isNotNull()).select(*dim_cols)
    else:
        dim = _one_row_per_key(dim_df, dim_keys, sk_col).select(*dim_cols)
    if broadcast:
        dim = F.broadcast(dim)

    fact_cols = list(fact_df.columns)
    base = fact_df.drop(out_col) if out_col in fact_cols and out_col not in fact_keys else fact_df
    key_condition = None
    for fact_key, dim_key in zip(fact_keys, dim_keys):
        clause = F.col(fact_key) == F.col(renamed[dim_key])
        key_condition = clause if key_condition is None else key_condition & clause

    if not as_of_col:
        joined = base.join(dim, key_condition, "left")
        result = joined.withColumn(out_col, F.coalesce(F.col(renamed[sk_col]), F.lit(default)).cast("bigint"))
        return result.drop(*[_DIM_PREFIX + c for c in dim_keys + [sk_col]])

    # SCD2: rank candidate versions per fact row, in-range first, latest start first
    with_id = base.withColumn(_FACT_ROW_ID, F.monotonically_increasing_id())
    joined = with_id.join(dim, key_condition, "left")
    in_range = ((F.col(as_of_col) >= F.col(_DIM_PREFIX + "start")) &
                (F.col(as_of_col) <= F.col(_DIM_PREFIX + "end")))
    window = Window.partitionBy(_FACT_ROW_ID).orderBy(
        F.when(in_range, F.lit(0)).when(F.col(renamed[sk_col]).isNotNull(), F.lit(1)).otherwise(F.lit(2)),
        F.when(in_range, F.col(_DIM_PREFIX + "start")).desc_nulls_last(),
        F.col(_DIM_PREFIX + "start").asc_nulls_last())
    ranked = joined.withColumn(_MATCH_RANK, F.row_number().over(window)).where(F.col(_MATCH_RANK) == 1)
    before_first = F.col(as_of_col) < F.col(_DIM_PREFIX + "start")
    chosen = (F.when(in_range, F.col(renamed[sk_col]))
              .when(before_first, F.col(renamed[sk_col]))
              .otherwise(F.lit(None)))
    result = ranked.withColumn(out_col, F.coalesce(chosen, F.lit(default)).cast("bigint"))
    drop_cols = [_FACT_ROW_ID, _MATCH_RANK, _DIM_PREFIX + "start", _DIM_PREFIX + "end"] + \
                [_DIM_PREFIX + c for c in dim_keys + [sk_col]]
    return result.drop(*drop_cols)


def _one_row_per_key(dim_df, dim_keys, sk_col):
    """Current version per key (``is_current``) or, for SCD1 dimensions, the highest key."""
    candidates = dim_df.where(F.col(sk_col).isNotNull())
    if "is_current" in dim_df.columns:
        candidates = candidates.where(F.coalesce(F.col("is_current"), F.lit(False)))
    window = Window.partitionBy(*dim_keys).orderBy(F.col(sk_col).desc())
    return (candidates.withColumn(_MATCH_RANK, F.row_number().over(window))
            .where(F.col(_MATCH_RANK) == 1).drop(_MATCH_RANK))


def ensure_unknown_member(dim_df, sk_col, defaults=None):
    """Return ``dim_df`` with exactly one ``sk_col = -1`` row.

    ``defaults`` gives values for the unknown row (``{"product_name": "Unknown product"}``);
    columns not listed are NULL, booleans named ``is_current`` default to TRUE and
    ``is_deleted`` / ``is_active`` style flags to FALSE so the row passes the view filters
    (v_product_current keeps the unknown member on purpose).
    """
    _require(dim_df, [sk_col], "dimension frame")
    defaults = dict(defaults or {})
    exprs = []
    for field in dim_df.schema.fields:
        name = field.name
        if name == sk_col:
            value = F.lit(UNKNOWN_SK)
        elif name in defaults:
            value = F.lit(defaults[name])
        elif name == "is_current":
            value = F.lit(True)
        elif name in ("is_deleted", "is_active", "is_comparable", "active_flag"):
            value = F.lit(False)
        elif name == "load_ts":
            value = F.current_timestamp()
        else:
            value = F.lit(None)
        exprs.append(value.cast(field.dataType).alias(name))
    spark = spark_of(dim_df)
    unknown = spark.range(1).select(*exprs)
    others = dim_df.where(F.col(sk_col).isNull() | (F.col(sk_col) != UNKNOWN_SK))
    return others.unionByName(unknown)


def surrogate_key_report(df, sk_col, key_cols=None, current_only=False):
    """Counts used by the dimension jobs' metrics and DQ guards.

    ``{"rows", "null_sk", "duplicate_sk", "unknown_members", "max_sk", "duplicate_keys"}``;
    ``duplicate_keys`` (more than one row per natural key, among current rows when
    ``current_only``) is only computed when ``key_cols`` is given.
    """
    _require(df, [sk_col], "dimension frame")
    stats = df.agg(
        F.count(F.lit(1)).alias("rows"),
        F.sum(F.when(F.col(sk_col).isNull(), 1).otherwise(0)).alias("null_sk"),
        F.sum(F.when(F.col(sk_col) == UNKNOWN_SK, 1).otherwise(0)).alias("unknown_members"),
        F.max(F.col(sk_col)).alias("max_sk"),
    ).collect()[0]
    duplicate_sk = (df.where(F.col(sk_col).isNotNull()).groupBy(sk_col).count()
                    .where(F.col("count") > 1).count())
    report = {
        "rows": int(stats["rows"] or 0),
        "null_sk": int(stats["null_sk"] or 0),
        "unknown_members": int(stats["unknown_members"] or 0),
        "max_sk": int(stats["max_sk"]) if stats["max_sk"] is not None else 0,
        "duplicate_sk": int(duplicate_sk),
    }
    keys = _as_list(key_cols)
    if keys:
        scope = df.where(F.col(sk_col) != UNKNOWN_SK)
        if current_only and "is_current" in df.columns:
            scope = scope.where(F.col("is_current"))
        report["duplicate_keys"] = int(scope.groupBy(*keys).count().where(F.col("count") > 1).count())
    return report


def validate_surrogate_keys(df, sk_col, key_cols=None, current_only=False, table_name=None):
    """Raise :class:`DataQualityError` on NULL or duplicate keys; returns the report otherwise."""
    report = surrogate_key_report(df, sk_col, key_cols=key_cols, current_only=current_only)
    problems = []
    if report["null_sk"]:
        problems.append("%d row(s) without %s" % (report["null_sk"], sk_col))
    if report["duplicate_sk"]:
        problems.append("%d duplicated %s value(s)" % (report["duplicate_sk"], sk_col))
    if report.get("duplicate_keys"):
        problems.append("%d natural key(s) with more than one %srow" % (report["duplicate_keys"],
                                                                       "current " if current_only else ""))
    if report["unknown_members"] > 1:
        problems.append("%d unknown-member rows" % report["unknown_members"])
    if problems:
        raise DataQualityError("surrogate key check failed for %s: %s" % (table_name or sk_col, "; ".join(problems)),
                               rule_id="SK_%s" % sk_col.upper(), details=report)
    return report
