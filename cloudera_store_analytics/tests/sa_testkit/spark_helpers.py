"""
DataFrame helpers for tests: typed frame construction, comparisons and job I/O stubbing.

Typical job test::

    from sa_testkit.builders import frames_for
    from sa_testkit.spark_helpers import stub_job_io, assert_rows_equal

    job = FactReturnsBuildJob(spark, job_config, run_date)
    captured = stub_job_io(job, frames_for(spark, FactReturnsBuildJob.input_tables))
    job.run(raise_on_failure=True)
    assert_rows_equal(captured[Tables.FACT_RETURNS], [{"return_id": "RTN000900101", ...}],
                      order_by="return_id")

Schemas always come from ``store_analytics.common.schema_registry``.  Frames built for a
table name include the partition columns last, exactly like ``spark.table(...)``.

Values are coerced to the column type before ``createDataFrame``: ``"9.98"`` or ``9.98``
for a DECIMAL column becomes ``Decimal("9.98")``, ``"2024-01-15"`` a ``date``,
``"2024-01-15 10:15:32"`` a ``datetime``, ``"Y"``/``"N"`` a boolean, nested dicts the
struct rows.  Unknown column names raise, which catches typos in test data early.
"""
import datetime
import os
import time
from collections import OrderedDict
from decimal import Decimal, ROUND_HALF_UP

from store_analytics.common import schema_registry
from store_analytics.common.table_registry import normalize_name, partition_columns, split_name, is_known_table

# the Spark session runs in UTC (tests/conftest.py); keep Python's naive datetime conversion aligned
if os.environ.get("TZ") != "UTC" and hasattr(time, "tzset"):
    os.environ["TZ"] = "UTC"
    time.tzset()

_TRUE = ("true", "t", "y", "yes", "1")
_FALSE = ("false", "f", "n", "no", "0")
DEFAULT_TOLERANCE = Decimal("0.000001")


# -------------------------------------------------------------------------------------------
# schema resolution and value coercion
# -------------------------------------------------------------------------------------------
def _types():
    from pyspark.sql import types
    return types


def _looks_like_table_name(text):
    try:
        return is_known_table(text) and " " not in text.strip()
    except ValueError:
        return False


def resolve_schema(schema, include_partitions=True):
    """StructType from a StructType, a DDL column list or a registered table / view name."""
    types = _types()
    if isinstance(schema, types.StructType):
        return schema
    if isinstance(schema, str):
        if _looks_like_table_name(schema):
            return schema_registry.get_table_schema(schema, include_partitions=include_partitions)
        return schema_registry.parse_ddl_schema(schema)
    raise TypeError("schema must be a StructType, a DDL string or a table name, got %r" % (schema,))


def _parse_date(text):
    text = text.strip()
    for fmt in ("%Y-%m-%d", "%Y%m%d"):
        try:
            return datetime.datetime.strptime(text[:10] if fmt == "%Y-%m-%d" else text[:8], fmt).date()
        except ValueError:
            continue
    raise ValueError("cannot read %r as a date" % text)


def _parse_timestamp(text):
    cleaned = text.strip().replace("T", " ").rstrip("Z")
    for fmt in ("%Y-%m-%d %H:%M:%S.%f", "%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M", "%Y-%m-%d"):
        try:
            return datetime.datetime.strptime(cleaned, fmt)
        except ValueError:
            continue
    raise ValueError("cannot read %r as a timestamp" % text)


def coerce_value(value, data_type, path="value"):
    """Convert ``value`` to the Python type Spark expects for ``data_type`` (recursively)."""
    if value is None:
        return None
    name = type(data_type).__name__
    try:
        if name in ("StringType", "CharType", "VarcharType"):
            if isinstance(value, datetime.datetime):
                return value.strftime("%Y-%m-%d %H:%M:%S")
            if isinstance(value, datetime.date):
                return value.strftime("%Y-%m-%d")
            return value if isinstance(value, str) else str(value)
        if name in ("IntegerType", "LongType", "ShortType", "ByteType"):
            if isinstance(value, bool):
                return int(value)
            if isinstance(value, (Decimal, float)) and value != int(value):
                raise ValueError("%r is not integral" % value)
            return int(str(value).strip()) if isinstance(value, str) else int(value)
        if name in ("DoubleType", "FloatType"):
            return float(value)
        if name == "DecimalType":
            number = value if isinstance(value, Decimal) else Decimal(str(value).strip())
            return number.quantize(Decimal(1).scaleb(-data_type.scale), rounding=ROUND_HALF_UP)
        if name == "BooleanType":
            if isinstance(value, str):
                text = value.strip().lower()
                if text in _TRUE:
                    return True
                if text in _FALSE:
                    return False
                raise ValueError("%r is not a boolean" % value)
            return bool(value)
        if name == "DateType":
            if isinstance(value, datetime.datetime):
                return value.date()
            if isinstance(value, datetime.date):
                return value
            return _parse_date(str(value))
        if name in ("TimestampType", "TimestampNTZType"):
            if isinstance(value, datetime.datetime):
                return value
            if isinstance(value, datetime.date):
                return datetime.datetime(value.year, value.month, value.day)
            return _parse_timestamp(str(value))
        if name == "BinaryType":
            return bytearray(value.encode("utf-8") if isinstance(value, str) else value)
        if name == "ArrayType":
            return [coerce_value(item, data_type.elementType, "%s[%d]" % (path, i)) for i, item in enumerate(value)]
        if name == "MapType":
            return dict((coerce_value(k, data_type.keyType, path + ".key"),
                         coerce_value(v, data_type.valueType, "%s[%r]" % (path, k))) for k, v in value.items())
        if name == "StructType":
            return _coerce_struct(value, data_type, path)
    except (TypeError, ValueError, ArithmeticError) as exc:
        raise ValueError("%s: cannot convert %r to %s (%s)" % (path, value, data_type.simpleString(), exc))
    return value


def _coerce_struct(value, struct, path, strict=True):
    """dict / Row / tuple -> tuple in field order (missing dict keys become None)."""
    if hasattr(value, "asDict"):
        value = value.asDict(recursive=False)
    if isinstance(value, dict):
        unknown = [k for k in value if k not in struct.names]
        if unknown and strict:
            raise ValueError("%s: unknown field(s) %s (expected %s)" % (path, unknown, struct.names))
        return tuple(coerce_value(value.get(f.name), f.dataType, "%s.%s" % (path, f.name)) for f in struct.fields)
    values = list(value)
    if len(values) != len(struct.fields):
        raise ValueError("%s: %d values for %d fields" % (path, len(values), len(struct.fields)))
    return tuple(coerce_value(v, f.dataType, "%s.%s" % (path, f.name)) for v, f in zip(values, struct.fields))


def create_df(spark, rows, schema, include_partitions=True, strict=True):
    """Typed DataFrame from dicts / tuples / Rows.

    ``schema`` is a StructType, a DDL string or a table name from schema_registry.  Dict rows
    may omit columns (filled with None); with ``strict`` unknown keys raise ValueError.
    """
    struct = resolve_schema(schema, include_partitions=include_partitions)
    prepared = []
    for index, row in enumerate(rows or []):
        if hasattr(row, "asDict"):
            row = row.asDict(recursive=False)
        if isinstance(row, dict):
            unknown = [k for k in row if k not in struct.names]
            if unknown and strict:
                raise ValueError("row %d: unknown column(s) %s for schema %s" % (index, unknown, struct.names))
        prepared.append(_coerce_struct(row, struct, "row %d" % index, strict=strict))
    return spark.createDataFrame(prepared, struct)


def table_df(spark, table_name, rows=None, strict=True):
    """Frame shaped like ``spark.table(table_name)`` (data columns, then partition columns)."""
    return create_df(spark, rows or [], normalize_name(table_name), include_partitions=True, strict=strict)


def empty_df(spark, schema, include_partitions=True):
    return create_df(spark, [], schema, include_partitions=include_partitions)


# -------------------------------------------------------------------------------------------
# collecting and comparing
# -------------------------------------------------------------------------------------------
def _sort_key_value(value):
    if value is None:
        return (0, "")
    if isinstance(value, bool):
        return (1, int(value))
    if isinstance(value, (int, float, Decimal)):
        return (1, round(float(value), 6))
    if isinstance(value, (datetime.date, datetime.datetime)):
        return (2, value.isoformat())
    return (3, repr(value) if isinstance(value, (dict, list, tuple)) else str(value))


def _order(rows, order_by):
    if order_by is None:
        return rows
    columns = [order_by] if isinstance(order_by, str) else list(order_by)
    return sorted(rows, key=lambda r: tuple(_sort_key_value(r.get(c)) for c in columns))


def rows_as_dicts(df, order_by=None):
    """Collect to ``[dict]`` (nested Rows become dicts), sorted in Python when ``order_by`` is given."""
    return _order([row.asDict(recursive=True) for row in df.collect()], order_by)


def column_values(df, column, order_by=None):
    return [row[column] for row in rows_as_dicts(df, order_by=order_by or column)]


def _numeric(value):
    return isinstance(value, (int, float, Decimal)) and not isinstance(value, bool)


def values_equal(expected, actual, approx_decimal=True, tolerance=DEFAULT_TOLERANCE):
    """Equality used by assert_rows_equal: numeric tolerance, ISO strings vs dates, nested data."""
    if expected is None or actual is None:
        return expected is None and actual is None
    if isinstance(expected, str) and _numeric(actual):
        try:
            expected = Decimal(expected.strip())
        except ArithmeticError:
            return False
    if _numeric(expected) and _numeric(actual):
        if not approx_decimal:
            return Decimal(str(expected)) == Decimal(str(actual))
        return abs(Decimal(str(expected)) - Decimal(str(actual))) <= tolerance
    if isinstance(expected, str) and isinstance(actual, datetime.datetime):
        return _parse_timestamp(expected) == actual
    if isinstance(expected, str) and isinstance(actual, datetime.date):
        return _parse_date(expected) == actual
    if isinstance(expected, dict) and isinstance(actual, dict):
        return set(expected) == set(actual) and all(
            values_equal(expected[k], actual[k], approx_decimal, tolerance) for k in expected)
    if isinstance(expected, (list, tuple)) and isinstance(actual, (list, tuple)):
        return len(expected) == len(actual) and all(
            values_equal(e, a, approx_decimal, tolerance) for e, a in zip(expected, actual))
    return expected == actual


def _canonical_key(row, columns):
    return tuple(_sort_key_value(row.get(c)) for c in columns)


def assert_rows_equal(df, expected_rows, order_by=None, ignore_columns=(), approx_decimal=True,
                      check_columns=False, tolerance=DEFAULT_TOLERANCE):
    """Assert that ``df`` holds exactly ``expected_rows``.

    Only the keys present in the expected rows are compared (minus ``ignore_columns``), so a
    test can focus on the columns it cares about; ``check_columns`` additionally requires the
    frame to have no other columns.  Without ``order_by`` rows are matched after sorting both
    sides on the compared columns.
    """
    expected = [r.asDict(recursive=True) if hasattr(r, "asDict") else dict(r) for r in expected_rows]
    ignored = set(ignore_columns or ())
    columns = []
    for row in expected:
        for key in row:
            if key not in ignored and key not in columns:
                columns.append(key)
    missing = [c for c in columns if c not in df.columns]
    if missing:
        raise AssertionError("DataFrame lacks expected column(s) %s; it has %s" % (missing, df.columns))
    if check_columns:
        extra = [c for c in df.columns if c not in columns and c not in ignored]
        if extra:
            raise AssertionError("DataFrame has unexpected column(s) %s" % extra)
    actual = [dict((c, r.get(c)) for c in columns) for r in rows_as_dicts(df.select(*columns) if columns else df)]
    if len(actual) != len(expected):
        raise AssertionError("expected %d row(s), got %d\nexpected: %s\nactual:   %s"
                             % (len(expected), len(actual), _preview(expected), _preview(actual)))
    if order_by is not None:
        expected, actual = _order(expected, order_by), _order(actual, order_by)
    else:
        expected = sorted(expected, key=lambda r: _canonical_key(r, columns))
        actual = sorted(actual, key=lambda r: _canonical_key(r, columns))
    problems = []
    for index, (exp_row, act_row) in enumerate(zip(expected, actual)):
        for column in exp_row:
            if column in ignored:
                continue
            if not values_equal(exp_row[column], act_row.get(column), approx_decimal, tolerance):
                problems.append("row %d, %s: expected %r, got %r" % (index, column, exp_row[column], act_row.get(column)))
    if problems:
        shown = "\n  ".join(problems[:20])
        more = "" if len(problems) <= 20 else "\n  ... %d more" % (len(problems) - 20)
        raise AssertionError("%d value mismatch(es):\n  %s%s" % (len(problems), shown, more))


def _preview(rows, limit=5):
    text = ", ".join(repr(r) for r in rows[:limit])
    return text + (" ..." if len(rows) > limit else "")


def assert_schema_contains(df, columns):
    """``columns``: names, ``(name, type)`` pairs or ``{name: type}``; types compare canonically."""
    if isinstance(columns, dict):
        wanted = list(columns.items())
    else:
        wanted = [(c, None) if isinstance(c, str) else tuple(c) for c in columns]
    actual = OrderedDict((f.name.lower(), f.dataType) for f in df.schema.fields)
    problems = []
    for name, type_value in wanted:
        if name.lower() not in actual:
            problems.append("missing column %s" % name)
        elif type_value is not None:
            expected_type = schema_registry.canonical_type(type_value)
            observed_type = schema_registry.canonical_type(actual[name.lower()])
            if expected_type != observed_type:
                problems.append("%s: expected %s, got %s" % (name, expected_type, observed_type))
    if problems:
        raise AssertionError("; ".join(problems) + " (schema: %s)" % df.schema.simpleString())


def assert_matches_table_schema(df, table_name, include_partitions=True):
    """Every column of the target table must exist in ``df`` with the registry type."""
    expected = schema_registry.ddl_columns(table_name, include_partitions=include_partitions)
    assert_schema_contains(df, expected)


# -------------------------------------------------------------------------------------------
# job I/O stubbing
# -------------------------------------------------------------------------------------------
class CapturedWrites(dict):
    """``{table: DataFrame}`` of everything a stubbed job wrote, plus call history.

    ``calls`` holds ``(table, mode, partition_cols)`` per write, ``reads`` the
    ``(table, partition_filter, columns)`` per read and ``refreshed`` the Impala refreshes.
    """

    def __init__(self, *args, **kwargs):
        super(CapturedWrites, self).__init__(*args, **kwargs)
        self.calls = []
        self.reads = []
        self.refreshed = []

    def tables_written(self):
        return [call[0] for call in self.calls]

    def tables_read(self):
        return [read[0] for read in self.reads]


def _quote(value):
    if isinstance(value, (datetime.date, datetime.datetime)):
        value = value.strftime("%Y-%m-%d")
    if isinstance(value, (int, float, Decimal)) and not isinstance(value, bool):
        return str(value)
    return "'%s'" % str(value).replace("'", "\\'")


def filter_condition(partition_filter):
    """Translate the ``read_table`` filter flavours into something ``df.where`` accepts."""
    if partition_filter is None:
        return None
    if isinstance(partition_filter, str):
        return partition_filter
    if isinstance(partition_filter, dict):
        parts = []
        for column, value in partition_filter.items():
            if isinstance(value, (list, tuple, set)):
                parts.append("%s IN (%s)" % (column, ", ".join(_quote(v) for v in value)))
            else:
                parts.append("%s = %s" % (column, _quote(value)))
        return " AND ".join(parts) if parts else None
    if isinstance(partition_filter, tuple) and len(partition_filter) == 2:
        return filter_condition({partition_filter[0]: partition_filter[1]})
    return partition_filter  # a Column


def stub_job_io(job, tables, captured=None, validate_writes=False):
    """Replace the I/O methods of a ``SparkJob`` *instance*.

    * ``read_table(table_name, partition_filter=None, columns=None)`` returns the frame given
      in ``tables`` (DataFrame, list of row dicts or a zero-argument callable), filtered with
      ``df.where`` and projected like the real method; a table the job wrote earlier in the
      run is served from the captured writes.  Reading anything else raises KeyError.
    * ``write_table(df, table_name, mode="overwrite", partition_cols=None)`` stores ``df``
      in ``captured`` (``append`` unions with an earlier write of the same table); with
      ``validate_writes`` the frame must carry every column of the target table.
    * ``refresh_impala(table_name)`` only records the call.

    Returns ``captured`` (a :class:`CapturedWrites` unless a dict was passed in).
    """
    sources = dict((normalize_name(name), frame) for name, frame in (tables or {}).items())
    captured = CapturedWrites() if captured is None else captured

    def _resolve(name):
        if name in sources:
            frame = sources[name]
            if isinstance(frame, (list, tuple)):
                frame = table_df(job.spark, name, list(frame))
            elif callable(frame) and not hasattr(frame, "schema"):
                frame = frame()
            sources[name] = frame
            return frame
        if name in captured:
            return captured[name]
        raise KeyError("stub_job_io: %s read %s but the test only provided %s"
                       % (getattr(job, "job_name", job), name, sorted(sources) or "no tables"))

    def read_table(table_name, partition_filter=None, columns=None):
        name = normalize_name(table_name)
        frame = _resolve(name)
        condition = filter_condition(partition_filter)
        if condition is not None:
            frame = frame.where(condition)
        if columns:
            frame = frame.select(*list(columns))
        if hasattr(captured, "reads"):
            captured.reads.append((name, partition_filter, tuple(columns) if columns else None))
        return frame

    def write_table(df, table_name, mode="overwrite", partition_cols=None):
        name = normalize_name(table_name)
        if mode not in ("overwrite", "append"):
            raise ValueError("write mode must be overwrite or append, got %r" % (mode,))
        if validate_writes:
            assert_matches_table_schema(df, name)
        if mode == "append" and name in captured:
            df = captured[name].unionByName(df)
        captured[name] = df
        if hasattr(captured, "calls"):
            captured.calls.append((name, mode, tuple(partition_cols) if partition_cols else None))

    def refresh_impala(table_name):
        if hasattr(captured, "refreshed"):
            captured.refreshed.append(normalize_name(table_name))

    job.read_table = read_table
    job.write_table = write_table
    job.refresh_impala = refresh_impala
    return captured


# -------------------------------------------------------------------------------------------
# catalog helpers for SQL-file tests
# -------------------------------------------------------------------------------------------
def ensure_databases(spark, databases=None):
    from store_analytics.common.table_registry import DATABASES
    for database in databases or sorted(DATABASES.values()):
        spark.sql("CREATE DATABASE IF NOT EXISTS %s" % database)


def materialize_tables(spark, frames, mode="overwrite"):
    """Save frames as tables in the session warehouse so SQL files can query them.

    ``frames`` maps table names to DataFrames or row lists.  Registered partitioned tables
    are written ``partitionBy`` their partition columns; views are materialised as tables of
    the same name.  Returns the created names.
    """
    created = []
    for name, frame in frames.items():
        table = normalize_name(name)
        database, _ = split_name(table)
        spark.sql("CREATE DATABASE IF NOT EXISTS %s" % database)
        if isinstance(frame, (list, tuple)):
            frame = table_df(spark, table, list(frame))
        writer = frame.write.mode(mode).format("parquet")
        parts = [c for c in partition_columns(table) if c in frame.columns] if is_known_table(table) else []
        if parts:
            writer = writer.partitionBy(*parts)
        writer.saveAsTable(table)
        created.append(table)
    return created


def drop_tables(spark, names):
    for name in names:
        spark.sql("DROP TABLE IF EXISTS %s" % normalize_name(name))
