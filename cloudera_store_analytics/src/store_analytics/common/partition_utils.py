"""Helpers for Hive-style partitions: filter expressions, directory names, ranges and gaps.

All partition columns in the warehouse are STRING columns holding ISO dates
(``business_dt='2024-01-15'``), months (``snapshot_month='2024-01'``), fiscal period ids
(``fiscal_period_id='FY2023P12'``) or hours (``ingest_hour='03'``).  Because the values
sort lexicographically in the same order as chronologically, range predicates and
retention cut-offs can be expressed as plain string comparisons, which lets the
metastore prune partitions without touching data.

The string helpers are pure Python (used by the Oozie shell actions and the scripts);
only :func:`latest_partition` and :func:`enable_dynamic_partition_overwrite` need a
SparkSession.
"""
import datetime
import logging
import re
from collections import OrderedDict

try:  # Python 3
    from urllib.parse import unquote
except ImportError:  # pragma: no cover - Python 2 edge node tooling
    from urllib import unquote

from store_analytics.common.constants import DATE_FMT, MONTH_ID_FMT

LOG = logging.getLogger(__name__)

HIVE_DEFAULT_PARTITION = "__HIVE_DEFAULT_PARTITION__"
PARTITION_OVERWRITE_MODE_KEY = "spark.sql.sources.partitionOverwriteMode"

_IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
# characters Hive escapes in partition directory names (FileUtils.escapePathName)
_HIVE_ESCAPED_CHARS = frozenset('"#%\'*/:=?\\\x7f{[]^')
_FREQUENCIES = ("daily", "weekly", "monthly")


def check_column_name(column):
    """Validate a partition column name; returns it unchanged."""
    if not column or not _IDENTIFIER_RE.match(str(column)):
        raise ValueError("invalid partition column name: %r" % (column,))
    return column


def coerce_date(value):
    """Accept ``date``, ``datetime``, ``YYYY-MM-DD`` or ``YYYYMMDD`` and return a ``date``."""
    if isinstance(value, datetime.datetime):
        return value.date()
    if isinstance(value, datetime.date):
        return value
    if value is None:
        raise ValueError("date value is required")
    text = str(value).strip()
    try:
        if len(text) >= 10 and text[4] == "-":
            return datetime.datetime.strptime(text[:10], "%Y-%m-%d").date()
        return datetime.datetime.strptime(text, "%Y%m%d").date()
    except ValueError:
        raise ValueError("unparseable date: %r" % (value,))


def format_partition_value(value, fmt=DATE_FMT):
    """Render a partition value as the string stored in the metastore."""
    if value is None:
        raise ValueError("partition value must not be None")
    if isinstance(value, datetime.datetime):
        return value.strftime(fmt)
    if isinstance(value, datetime.date):
        return value.strftime(fmt)
    if isinstance(value, bool):
        return "true" if value else "false"
    return str(value)


def quote_partition_value(value):
    """Quote a value as a HiveQL/Impala string literal."""
    text = str(value).replace("\\", "\\\\").replace("'", "\\'")
    return "'%s'" % text


def partition_filter_expr(col, value):
    """``col = 'value'`` predicate; dates are rendered as ``YYYY-MM-DD``."""
    check_column_name(col)
    return "%s = %s" % (col, quote_partition_value(format_partition_value(value)))


def partition_range_expr(col, start, end):
    """Inclusive range predicate ``col >= 'start' AND col <= 'end'``.

    Either bound may be ``None`` for an open range.  ``>=``/``<=`` is used instead of
    ``BETWEEN`` because Impala 3.2 did not prune partitions for ``BETWEEN`` on string
    partition columns (RDE-1544).
    """
    check_column_name(col)
    clauses = []
    if start is not None:
        clauses.append("%s >= %s" % (col, quote_partition_value(format_partition_value(start))))
    if end is not None:
        clauses.append("%s <= %s" % (col, quote_partition_value(format_partition_value(end))))
    if not clauses:
        raise ValueError("partition_range_expr needs at least one bound")
    if start is not None and end is not None and format_partition_value(start) > format_partition_value(end):
        raise ValueError("start %r is after end %r" % (start, end))
    return " AND ".join(clauses)


def partition_in_expr(col, values):
    """``col IN ('a', 'b')`` for an explicit list of partitions (replays, late arrivals)."""
    check_column_name(col)
    rendered = sorted({format_partition_value(v) for v in values})
    if not rendered:
        raise ValueError("partition_in_expr needs at least one value")
    return "%s IN (%s)" % (col, ", ".join(quote_partition_value(v) for v in rendered))


def partition_values_for_range(start, end, fmt=DATE_FMT):
    """Formatted values for every day between ``start`` and ``end`` (inclusive).

    Formats coarser than a day (``%Y-%m``) are de-duplicated while keeping the order, so
    ``partition_values_for_range('2024-01-30', '2024-02-02', '%Y-%m')`` gives
    ``['2024-01', '2024-02']``.
    """
    first = coerce_date(start)
    last = coerce_date(end)
    if first > last:
        raise ValueError("start %s is after end %s" % (first, last))
    values = []
    seen = set()
    day = first
    while day <= last:
        value = day.strftime(fmt)
        if value not in seen:
            seen.add(value)
            values.append(value)
        day += datetime.timedelta(days=1)
    return values


def escape_partition_value(value):
    """Escape a value for use in a partition directory name, like Hive does."""
    out = []
    for ch in str(value):
        if ch in _HIVE_ESCAPED_CHARS or ord(ch) < 0x20:
            out.append("%%%02X" % ord(ch))
        else:
            out.append(ch)
    return "".join(out)


def parse_partition_path(path):
    """Extract ``{column: value}`` from a path or a ``SHOW PARTITIONS`` line.

    ``/data/synthmart/raw/clickstream/ingest_dt=2024-01-15/ingest_hour=03/part-0.json``
    gives ``OrderedDict([('ingest_dt', '2024-01-15'), ('ingest_hour', '03')])``.  Path
    segments without ``=`` (and the scheme/authority of a qualified path) are ignored and
    Hive's ``%XX`` escaping is undone.
    """
    spec = OrderedDict()
    if not path:
        return spec
    text = str(path)
    if "://" in text:
        text = text.split("://", 1)[1]
        text = text[text.find("/"):] if "/" in text else ""
    for segment in text.split("/"):
        if "=" not in segment:
            continue
        key, _, value = segment.partition("=")
        if not _IDENTIFIER_RE.match(key):
            continue
        spec[key] = unquote(value)
    return spec


def build_partition_path(spec):
    """Inverse of :func:`parse_partition_path`: ``ingest_dt=2024-01-15/ingest_hour=03``."""
    items = list(spec.items()) if isinstance(spec, dict) else [tuple(pair) for pair in spec]
    if not items:
        raise ValueError("empty partition spec")
    segments = []
    for key, value in items:
        check_column_name(key)
        segments.append("%s=%s" % (key, escape_partition_value(format_partition_value(value))))
    return "/".join(segments)


def expected_partitions(start, end, frequency="daily"):
    """Partition values a table should have between ``start`` and ``end``.

    ``daily`` -> every date, ``weekly`` -> the Sunday week start of every week that
    overlaps the range (``week_start_dt`` tables), ``monthly`` -> ``YYYY-MM`` of every
    month that overlaps it (``snapshot_month``).
    """
    if frequency not in _FREQUENCIES:
        raise ValueError("frequency must be one of %s, got %r" % (", ".join(_FREQUENCIES), frequency))
    if frequency == "daily":
        return partition_values_for_range(start, end)
    if frequency == "monthly":
        return partition_values_for_range(start, end, MONTH_ID_FMT)
    first = coerce_date(start)
    last = coerce_date(end)
    if first > last:
        raise ValueError("start %s is after end %s" % (first, last))
    # date.weekday(): Monday=0 ... Sunday=6; fiscal weeks start on Sunday
    week = first - datetime.timedelta(days=(first.weekday() + 1) % 7)
    values = []
    while week <= last:
        values.append(week.strftime(DATE_FMT))
        week += datetime.timedelta(days=7)
    return values


def _normalize_partition(item):
    if isinstance(item, dict):
        if len(item) == 1:
            return format_partition_value(list(item.values())[0])
        return build_partition_path(item)
    return format_partition_value(item)


def missing_partitions(existing, expected):
    """Values of ``expected`` absent from ``existing`` (order of ``expected`` kept).

    Both arguments accept plain values, dates or partition spec dicts (single-column
    specs compare by value, multi-column specs by their path form).
    """
    present = set(_normalize_partition(item) for item in (existing or []))
    missing = []
    for item in expected or []:
        value = _normalize_partition(item)
        if value not in present and value not in missing:
            missing.append(value)
    return missing


def chunk_values(values, size):
    """Split ``values`` into lists of at most ``size`` items (batched DDL, backfills)."""
    size = int(size)
    if size < 1:
        raise ValueError("chunk size must be >= 1")
    values = list(values)
    return [values[i:i + size] for i in range(0, len(values), size)]


def latest_partition(spark, table, partition_col):
    """Greatest value of ``partition_col`` registered for ``table`` (``None`` if empty).

    Uses ``SHOW PARTITIONS`` (metastore only).  If that fails - views, tables registered
    without partition metadata - it falls back to ``max(partition_col)`` over the data,
    which is correct but scans the column.
    """
    from store_analytics.common import hive_utils

    check_column_name(partition_col)
    try:
        partitions = hive_utils.list_table_partitions(spark, table)
    except Exception as exc:
        LOG.warning("SHOW PARTITIONS failed for %s (%s); falling back to max(%s)",
                    table, exc, partition_col)
        from pyspark.sql import functions as F

        row = spark.table(table).agg(F.max(F.col(partition_col)).alias("latest")).collect()[0]
        return None if row["latest"] is None else str(row["latest"])
    values = [p.get(partition_col) for p in partitions]
    values = [v for v in values if v not in (None, "", HIVE_DEFAULT_PARTITION)]
    if not values:
        LOG.info("No partitions registered for %s", table)
        return None
    return max(values)


def enable_dynamic_partition_overwrite(spark):
    """Make ``INSERT OVERWRITE`` replace only the partitions present in the DataFrame.

    Returns the previous value of ``spark.sql.sources.partitionOverwriteMode`` so callers
    can restore it.  Without this, Spark 2.4's default (``static``) truncates every
    partition of the table on an overwrite insert.
    """
    try:
        previous = spark.conf.get(PARTITION_OVERWRITE_MODE_KEY)
    except Exception:
        previous = None
    spark.conf.set(PARTITION_OVERWRITE_MODE_KEY, "dynamic")
    if previous and str(previous).lower() != "dynamic":
        LOG.info("partitionOverwriteMode switched from %s to dynamic", previous)
    return previous
