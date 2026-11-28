"""
De-duplication strategies shared by the staging and core jobs.

Every feed has its own flavour of duplicates:

* POS registers re-send a whole receipt after a network drop (same txn_id, same content) -
  keep one copy and remember how many arrived (``dup_count`` on stg_pos_transactions);
* e-commerce orders are re-delivered with a newer status - keep the latest version per
  order_id;
* the clickstream SDK retries a batch with fresh event ids - identical payloads, different
  ids, so only a content hash finds them;
* CRM sometimes creates the same member twice with slightly different spelling - only a
  fuzzy comparison finds those (legacy RDD implementation, used by the monthly CRM clean-up).

Usage::

    from store_analytics.engineering.dedup_engine import deduplicate_with_strategy, get_strategy

    strategy = get_strategy("latest", key_cols=["order_id"], order_cols=["ingest_dt", "order_ts"])
    deduped, dup_count = deduplicate_with_strategy(orders_df, strategy)

Strategies can also come from configuration (``staging.<feed>.dedup``)::

    staging:
      ecom_orders:
        dedup: {strategy: latest, key_cols: [order_id], order_cols: [ingest_dt, order_ts]}

``dup_count`` is the number of rows removed.  It costs two count() passes, so callers that
already know the input size pass ``input_count`` (staging persists the cleansed frame and
counts it once anyway).
"""
import collections
import importlib
import logging

from pyspark.sql import Window
from pyspark.sql import functions as F

from store_analytics.common.dataframe_utils import HASH_SEPARATOR, NULL_HASH_TOKEN, assert_columns
from store_analytics.common.exceptions import ConfigError

LOG = logging.getLogger(__name__)

RANK_COL = "_dedup_rank"
GROUP_SIZE_COL = "_dedup_group_size"
HASH_COL = "_dedup_hash"

LEGACY_FUZZY_MODULE = "store_analytics.legacy.rdd_customer_dedup"
DEFAULT_FUZZY_KEY_FIELDS = ("first_name", "last_name", "postal_cd")
DEFAULT_FUZZY_THRESHOLD = 0.88

DedupStats = collections.namedtuple("DedupStats", "input_rows output_rows duplicate_rows duplicate_keys max_copies")


def _as_list(value):
    if value is None:
        return []
    if isinstance(value, str):
        return [part.strip() for part in value.split(",") if part.strip()]
    return list(value)


def _order_column(order, keep):
    """``"col"`` -> descending (keep last) / ascending (keep first), NULLs last; ``"-col"`` flips."""
    if not isinstance(order, str):
        return order
    name = order.strip()
    descending = keep == "last"
    if name.startswith("-"):
        name, descending = name[1:], not descending
    column = F.col(name)
    return column.desc_nulls_last() if descending else column.asc_nulls_last()


class DedupStrategy(object):
    """Base class: ``apply(df)`` returns the de-duplicated frame.

    ``annotate(df)`` returns every row with ``_dedup_rank`` (1 = survivor) and
    ``_dedup_group_size`` so callers can route the losers somewhere (reject files, audit)
    instead of dropping them.
    """

    name = "base"

    def required_columns(self):
        return []

    def validate(self, df):
        assert_columns(df, self.required_columns())

    def annotate(self, df):
        raise NotImplementedError("%s does not support annotate()" % type(self).__name__)

    def apply(self, df):
        annotated = self.annotate(df)
        return annotated.filter(F.col(RANK_COL) == 1).drop(RANK_COL, GROUP_SIZE_COL)

    def duplicates(self, df):
        """The rows ``apply`` would remove (rank > 1)."""
        return self.annotate(df).filter(F.col(RANK_COL) > 1)

    def describe(self):
        return {"strategy": self.name}

    def __repr__(self):
        return "<%s %s>" % (type(self).__name__, self.describe())


class LatestRecordStrategy(DedupStrategy):
    """Keep one row per ``key_cols``: the latest (or first) by ``order_cols``.

    ``count_col`` adds the number of copies per key to the surviving row (POS ``dup_count``).
    Order columns are names (``"-name"`` reverses the direction) or Column expressions.
    """

    name = "latest"

    def __init__(self, key_cols, order_cols, keep="last", count_col=None):
        self.key_cols = _as_list(key_cols)
        self.order_cols = _as_list(order_cols) if not isinstance(order_cols, (list, tuple)) else list(order_cols)
        if not self.key_cols:
            raise ConfigError("LatestRecordStrategy needs key_cols")
        if keep not in ("first", "last"):
            raise ConfigError("keep must be 'first' or 'last', got %r" % (keep,))
        self.keep = keep
        self.count_col = count_col

    def required_columns(self):
        names = [o.lstrip("-") for o in self.order_cols if isinstance(o, str)]
        return self.key_cols + names

    def annotate(self, df):
        self.validate(df)
        keys = [F.col(k) for k in self.key_cols]
        orders = [_order_column(o, self.keep) for o in self.order_cols] or [F.lit(1)]
        ranked = Window.partitionBy(*keys).orderBy(*orders)
        group = Window.partitionBy(*keys)
        return (df.withColumn(RANK_COL, F.row_number().over(ranked))
                  .withColumn(GROUP_SIZE_COL, F.count(F.lit(1)).over(group)))

    def apply(self, df):
        annotated = self.annotate(df)
        if self.count_col:
            annotated = annotated.withColumn(self.count_col, F.col(GROUP_SIZE_COL).cast("int"))
        return annotated.filter(F.col(RANK_COL) == 1).drop(RANK_COL, GROUP_SIZE_COL)

    def describe(self):
        return {"strategy": self.name, "key_cols": self.key_cols, "keep": self.keep,
                "order_cols": [o if isinstance(o, str) else str(o) for o in self.order_cols],
                "count_col": self.count_col}


class HashDedupStrategy(DedupStrategy):
    """Drop rows whose content hash over ``hash_cols`` was already seen.

    Without ``hash_cols`` every column except the volatile ones (``load_ts`` and the
    ``exclude_cols``) is hashed.  When ``hash_col`` names an existing column (the
    ``record_hash`` delivered by POS) it is used as is.  ``order_cols`` decides which copy
    survives (default: an arbitrary one, which is fine for identical payloads).
    """

    name = "hash"

    def __init__(self, hash_cols=None, hash_col=None, exclude_cols=("load_ts",), order_cols=None, keep="first",
                 count_col=None):
        self.hash_cols = _as_list(hash_cols)
        self.hash_col = hash_col
        self.exclude_cols = set(_as_list(exclude_cols))
        self.order_cols = list(order_cols or [])
        self.keep = keep
        self.count_col = count_col

    def required_columns(self):
        if self.hash_col:
            return [self.hash_col]
        return list(self.hash_cols)

    def _hash_expression(self, df):
        columns = self.hash_cols or [c for c in df.columns if c not in self.exclude_cols]
        types = dict((f.name, f.dataType.simpleString()) for f in df.schema.fields)
        parts = []
        for name in columns:
            complex_type = types.get(name, "").startswith(("struct", "array", "map"))
            text = F.to_json(F.col(name)) if complex_type else F.col(name).cast("string")
            parts.append(F.coalesce(text, F.lit(NULL_HASH_TOKEN)))
        return F.sha2(F.concat_ws(HASH_SEPARATOR, *parts), 256)

    def annotate(self, df):
        self.validate(df)
        if self.hash_col and self.hash_col in df.columns:
            hashed = df.withColumn(HASH_COL, F.col(self.hash_col))
        else:
            hashed = df.withColumn(HASH_COL, self._hash_expression(df))
        orders = [_order_column(o, self.keep) for o in self.order_cols] or [F.lit(1)]
        ranked = Window.partitionBy(F.col(HASH_COL)).orderBy(*orders)
        group = Window.partitionBy(F.col(HASH_COL))
        return (hashed.withColumn(RANK_COL, F.row_number().over(ranked))
                      .withColumn(GROUP_SIZE_COL, F.count(F.lit(1)).over(group))
                      .drop(HASH_COL))

    def apply(self, df):
        if not self.order_cols and not self.count_col:
            # identical payloads: dropDuplicates is a plain aggregate, cheaper than a window
            self.validate(df)
            if self.hash_col and self.hash_col in df.columns:
                return df.dropDuplicates([self.hash_col])
            hashed = df.withColumn(HASH_COL, self._hash_expression(df))
            return hashed.dropDuplicates([HASH_COL]).drop(HASH_COL)
        annotated = self.annotate(df)
        if self.count_col:
            annotated = annotated.withColumn(self.count_col, F.col(GROUP_SIZE_COL).cast("int"))
        return annotated.filter(F.col(RANK_COL) == 1).drop(RANK_COL, GROUP_SIZE_COL)

    def describe(self):
        return {"strategy": self.name, "hash_cols": self.hash_cols or "all", "hash_col": self.hash_col,
                "exclude_cols": sorted(self.exclude_cols)}


class ExactDedupStrategy(DedupStrategy):
    """``dropDuplicates(cols)`` - for reference extracts that may contain repeated lines."""

    name = "exact"

    def __init__(self, cols=None):
        self.cols = _as_list(cols)

    def required_columns(self):
        return list(self.cols)

    def apply(self, df):
        self.validate(df)
        return df.dropDuplicates(self.cols) if self.cols else df.dropDuplicates()

    def annotate(self, df):
        cols = self.cols or df.columns
        return LatestRecordStrategy(cols, []).annotate(df)

    def describe(self):
        return {"strategy": self.name, "cols": self.cols or "all"}


class FuzzyCustomerDedupStrategy(DedupStrategy):
    """Fuzzy member matching on name + postal code (Jaro-Winkler, legacy RDD code).

    Wraps ``legacy.rdd_customer_dedup.fuzzy_dedup_customers_rdd`` written for the 2019 CRM
    migration.  It is O(n^2) inside each postal code block, so it is only used by the
    monthly CRM clean-up and in notebooks, never in the daily staging path.  The module is
    imported lazily: the legacy package is not shipped in every deployment zip.
    """

    name = "fuzzy_customer"

    def __init__(self, key_fields=DEFAULT_FUZZY_KEY_FIELDS, threshold=DEFAULT_FUZZY_THRESHOLD, spark=None):
        self.key_fields = tuple(_as_list(key_fields)) or DEFAULT_FUZZY_KEY_FIELDS
        threshold = float(threshold)
        if not 0.0 < threshold <= 1.0:
            raise ConfigError("fuzzy threshold must be in (0, 1], got %s" % threshold)
        self.threshold = threshold
        self.spark = spark

    def required_columns(self):
        return list(self.key_fields)

    @staticmethod
    def _legacy_module():
        try:
            return importlib.import_module(LEGACY_FUZZY_MODULE)
        except ImportError as exc:
            raise ConfigError("fuzzy customer de-duplication needs %s, which is not deployed (%s)"
                              % (LEGACY_FUZZY_MODULE, exc))

    def similarity(self, a, b):
        """Jaro-Winkler similarity of two strings (delegates to the legacy implementation)."""
        return self._legacy_module().jaro_winkler(a or "", b or "")

    def apply(self, df):
        self.validate(df)
        module = self._legacy_module()
        spark = self.spark or df.sql_ctx.sparkSession  # DataFrame.sparkSession only exists from 3.3
        schema = df.schema
        names = schema.fieldNames()
        survivors = module.fuzzy_dedup_customers_rdd(df.rdd, key_fields=self.key_fields, threshold=self.threshold)

        def to_tuple(record):
            if hasattr(record, "asDict"):
                record = record.asDict(recursive=False)
            if isinstance(record, dict):
                return tuple(record.get(name) for name in names)
            return tuple(record)

        return spark.createDataFrame(survivors.map(to_tuple), schema)

    def describe(self):
        return {"strategy": self.name, "key_fields": list(self.key_fields), "threshold": self.threshold}


STRATEGIES = collections.OrderedDict([
    ("latest", LatestRecordStrategy),
    ("latest_record", LatestRecordStrategy),
    ("hash", HashDedupStrategy),
    ("content_hash", HashDedupStrategy),
    ("exact", ExactDedupStrategy),
    ("fuzzy_customer", FuzzyCustomerDedupStrategy),
])


def get_strategy(name, **kwargs):
    """Instantiate a strategy by name (``latest``, ``hash``, ``exact``, ``fuzzy_customer``)."""
    key = str(name or "").strip().lower()
    if key not in STRATEGIES:
        raise ConfigError("unknown dedup strategy %r (known: %s)" % (name, ", ".join(STRATEGIES)))
    try:
        return STRATEGIES[key](**kwargs)
    except TypeError as exc:
        raise ConfigError("bad arguments for dedup strategy %r: %s" % (name, exc))


def strategy_from_config(spec, default=None):
    """Build a strategy from a config mapping ``{strategy: latest, key_cols: [...], ...}``.

    Returns ``default`` when ``spec`` is empty; ``{strategy: none}`` disables de-duplication
    (returns None).
    """
    if not spec:
        return default
    if hasattr(spec, "as_dict"):
        spec = spec.as_dict()
    options = dict(spec)
    name = options.pop("strategy", None) or options.pop("name", None)
    if str(name).lower() in ("none", "off", "false"):
        return None
    return get_strategy(name, **options)


def deduplicate_with_strategy(df, strategy, input_count=None, count=True):
    """Apply ``strategy`` and return ``(deduplicated_df, dup_count)``.

    ``dup_count`` is ``input rows - output rows``; with ``count=False`` it is None and no
    Spark job runs here.  ``strategy=None`` returns the frame unchanged with 0 duplicates.
    """
    if strategy is None:
        return df, 0
    if isinstance(strategy, str):
        raise ConfigError("pass a strategy object, e.g. get_strategy(%r, ...)" % strategy)
    deduped = strategy.apply(df)
    if not count:
        return deduped, None
    before = df.count() if input_count is None else int(input_count)
    after = deduped.count()
    dup_count = before - after
    if dup_count < 0:
        # fuzzy strategies may not return a subset if the legacy code splits merged records
        LOG.warning("%r returned more rows (%d) than it received (%d)", strategy, after, before)
    elif dup_count:
        LOG.info("%r removed %d duplicate row(s) of %d", strategy, dup_count, before)
    return deduped, dup_count


def duplicate_key_stats(df, key_cols, sample_size=5):
    """Profile duplicates per key: :class:`DedupStats` plus a few sample keys for the log.

    One aggregation pass plus a small collect of at most ``sample_size`` keys.
    """
    keys = _as_list(key_cols)
    assert_columns(df, keys)
    grouped = df.groupBy(*keys).agg(F.count(F.lit(1)).alias("copies"))
    totals = grouped.agg(
        F.sum("copies").alias("input_rows"),
        F.count(F.lit(1)).alias("distinct_keys"),
        F.sum(F.when(F.col("copies") > 1, 1).otherwise(0)).alias("duplicate_keys"),
        F.max("copies").alias("max_copies"),
    ).collect()[0]
    input_rows = int(totals["input_rows"] or 0)
    distinct_keys = int(totals["distinct_keys"] or 0)
    stats = DedupStats(input_rows, distinct_keys, input_rows - distinct_keys,
                       int(totals["duplicate_keys"] or 0), int(totals["max_copies"] or 0))
    samples = []
    if stats.duplicate_keys and sample_size:
        rows = (grouped.filter(F.col("copies") > 1).orderBy(F.col("copies").desc())
                       .limit(int(sample_size)).collect())
        samples = [dict((k, row[k]) for k in keys + ["copies"]) for row in rows]
    return stats, samples
