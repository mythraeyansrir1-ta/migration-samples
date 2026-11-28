"""JDBC access to the operational databases (Spark 2.4 ``jdbc`` data source).

Sources are configured under ``jdbc.sources`` (config/base.yaml): ``crm`` (Oracle),
``erp`` (SQL Server), ``finance`` and ``reporting`` (PostgreSQL).  Each entry names a
driver, URL, user and a *password alias* resolved at runtime by
:func:`store_analytics.common.secrets.get_password` - no credential is stored in config.
The driver jars ship in ``/apps/synthmart/lib`` and are added with ``--jars`` by
scripts/spark_submit_wrapper.sh.

Reads always go through ``dbtable`` (a table name or a parenthesised sub-query) rather
than Spark 2.4's ``query`` option because ``query`` cannot be combined with
``partitionColumn``.  Sub-query aliases are written without ``AS`` since Oracle rejects it.
"""
import datetime
import logging
import math
import re

from store_analytics.common.exceptions import ConfigError
from store_analytics.common.secrets import get_password, redact_dict, redact_text

LOG = logging.getLogger(__name__)

WRITE_MODES = ("append", "overwrite", "ignore", "error", "errorifexists")
DEFAULT_FETCHSIZE = 5000
DEFAULT_BATCHSIZE = 5000
DEFAULT_MAX_WRITE_CONNECTIONS = 8
REQUIRED_SOURCE_KEYS = ("url", "driver", "user", "password_alias")

# per-driver connection properties every job wants (agreed with the DBAs, RDE-877)
DRIVER_DEFAULT_PROPERTIES = {
    "oracle.jdbc.OracleDriver": {
        "oracle.jdbc.timezoneAsRegion": "false",
        "oracle.net.CONNECT_TIMEOUT": "20000",
    },
    "com.microsoft.sqlserver.jdbc.SQLServerDriver": {
        "applicationName": "synthmart-store-analytics",
        "loginTimeout": "30",
    },
    "org.postgresql.Driver": {
        "ApplicationName": "synthmart-store-analytics",
        "connectTimeout": "20",
        "reWriteBatchedInserts": "true",
    },
}

# optional per-source settings and the Spark option they map to
_OPTIONAL_SETTINGS = (
    ("fetchsize", "fetchsize"),
    ("batchsize", "batchsize"),
    ("query_timeout", "queryTimeout"),
    ("session_init", "sessionInitStatement"),
    ("isolation_level", "isolationLevel"),
)

_TABLE_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_$#]*(\.[A-Za-z_][A-Za-z0-9_$#]*){0,2}$")
_IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_$#]*$")
_QUERY_RE = re.compile(r"^\s*(select|with)\b", re.IGNORECASE)
_SUBQUERY_RE = re.compile(r"^\s*\(.*\)\s*[A-Za-z_][A-Za-z0-9_]*\s*$", re.DOTALL)


def _jdbc_sources(config):
    if config is None:
        raise ConfigError("JDBC access needs a configuration", key="jdbc.sources")
    section = config.get("jdbc")
    sources = section.get("sources") if section else None
    if not sources:
        raise ConfigError("no JDBC sources configured", key="jdbc.sources")
    return sources


def source_config(source_name, config):
    """Raw ``jdbc.sources.<name>`` entry; raises :class:`ConfigError` when unknown."""
    sources = _jdbc_sources(config)
    src = sources.get(source_name)
    if not src:
        raise ConfigError("unknown JDBC source %r (configured: %s)" % (source_name, ", ".join(sorted(sources))),
                          key="jdbc.sources.%s" % source_name)
    return src


def validate_table_name(table):
    """Accept ``table``, ``schema.table`` or ``db.schema.table`` identifiers only."""
    if not table or not _TABLE_RE.match(str(table)):
        raise ValueError("invalid JDBC table name: %r" % (table,))
    return str(table)


def jdbc_options(source_name, config, spark=None):
    """Spark JDBC options (url, driver, user, password, fetch/batch sizes) for a source."""
    src = source_config(source_name, config)
    missing = [key for key in REQUIRED_SOURCE_KEYS if not src.get(key)]
    if missing:
        raise ConfigError("JDBC source %s is missing %s" % (source_name, ", ".join(missing)),
                          key="jdbc.sources.%s" % source_name)
    options = {
        "url": src["url"],
        "driver": src["driver"],
        "user": src["user"],
        "password": get_password(src["password_alias"], config=config, spark=spark),
    }
    for prop, value in DRIVER_DEFAULT_PROPERTIES.get(src["driver"], {}).items():
        options.setdefault(prop, value)
    for key, option in _OPTIONAL_SETTINGS:
        if src.get(key) is not None:
            options[option] = str(src[key])
    options.setdefault("fetchsize", str(DEFAULT_FETCHSIZE))
    for prop, value in (src.get("properties") or {}).items():
        options[str(prop)] = str(value)
    return options


def mask_jdbc_url(url):
    """JDBC URL with inline ``password=`` parameters masked (safe for logs)."""
    return redact_text(url)


def build_pushdown_query(table, columns="*", where=None, alias="q"):
    """``(SELECT cols FROM table [WHERE ...]) alias`` for the ``dbtable`` option.

    ``columns`` is a list of column names (validated) or a raw select-list string written
    by a developer (e.g. ``"MIN(rate_dt) lo, MAX(rate_dt) hi"``).  ``table`` and ``alias``
    are validated identifiers; ``where`` comes from configuration.
    """
    validate_table_name(table)
    if not _IDENTIFIER_RE.match(str(alias or "")):
        raise ValueError("invalid sub-query alias: %r" % (alias,))
    if isinstance(columns, (list, tuple)):
        if not columns:
            raise ValueError("empty column list")
        for column in columns:
            if not _IDENTIFIER_RE.match(str(column)):
                raise ValueError("invalid column name: %r" % (column,))
        select_list = ", ".join(columns)
    else:
        select_list = str(columns or "*").strip()
    sql = "SELECT %s FROM %s" % (select_list, table)
    if where:
        sql += " WHERE %s" % where
    return "(%s) %s" % (sql, alias)


def _as_dbtable(table_or_query):
    text = str(table_or_query or "").strip().rstrip(";").strip()
    if not text:
        raise ValueError("table_or_query is required")
    if _QUERY_RE.match(text):
        return "(%s) q" % text
    if _SUBQUERY_RE.match(text):
        return text
    return validate_table_name(text)


def _bound(value):
    if isinstance(value, datetime.datetime):
        return value.strftime("%Y-%m-%d %H:%M:%S")
    if isinstance(value, datetime.date):
        return value.strftime("%Y-%m-%d")
    return str(value)


def read_jdbc_table(spark, source_name, table_or_query, config, partition_column=None, lower_bound=None,
                    upper_bound=None, num_partitions=None, predicates=None):
    """Read a table or a ``SELECT`` from a configured source into a DataFrame.

    Parallel reads use either a numeric/date ``partition_column`` with bounds and
    ``num_partitions`` (Spark 2.4 supports date and timestamp columns) or an explicit list
    of ``predicates`` - one partition per predicate.
    """
    options = jdbc_options(source_name, config, spark=spark)
    dbtable = _as_dbtable(table_or_query)
    if predicates:
        if partition_column:
            raise ValueError("predicates and partition_column are mutually exclusive")
        properties = dict((k, v) for k, v in options.items() if k != "url")
        LOG.info("JDBC read %s from %s with %d predicate partition(s)", dbtable[:120], source_name,
                 len(predicates))
        return spark.read.jdbc(url=options["url"], table=dbtable, predicates=list(predicates),
                               properties=properties)
    read_options = dict(options)
    read_options["dbtable"] = dbtable
    if partition_column:
        if lower_bound is None or upper_bound is None or not num_partitions:
            raise ValueError("partition_column needs lower_bound, upper_bound and num_partitions")
        read_options.update({
            "partitionColumn": partition_column,
            "lowerBound": _bound(lower_bound),
            "upperBound": _bound(upper_bound),
            "numPartitions": str(int(num_partitions)),
        })
    elif num_partitions:
        LOG.warning("num_partitions=%s ignored for %s: no partition_column given", num_partitions, dbtable[:80])
    LOG.info("JDBC read %s from %s %s", dbtable[:120], source_name,
             redact_dict({k: v for k, v in read_options.items() if k != "dbtable"}))
    return spark.read.format("jdbc").options(**read_options).load()


def _spark_of(df):
    session = getattr(df, "sparkSession", None)
    if session is None and getattr(df, "sql_ctx", None) is not None:
        session = df.sql_ctx.sparkSession
    return session


def write_jdbc_table(df, source_name, table, config, mode="append", batch_size=None, truncate=False):
    """Write ``df`` to ``table`` of a configured source; returns a summary dict.

    ``mode="overwrite"`` without ``truncate`` makes Spark drop and re-create the target,
    losing grants and indexes - the reporting tables are always overwritten with
    ``truncate=True``.  Parallelism is capped by ``max_write_connections`` (Spark coalesces
    to ``numPartitions``).
    """
    if mode not in WRITE_MODES:
        raise ValueError("mode must be one of %s, got %r" % (", ".join(WRITE_MODES), mode))
    validate_table_name(table)
    src = source_config(source_name, config)
    options = jdbc_options(source_name, config, spark=_spark_of(df))
    batch = int(batch_size or src.get("batchsize") or DEFAULT_BATCHSIZE)
    connections = int(src.get("max_write_connections") or DEFAULT_MAX_WRITE_CONNECTIONS)
    write_options = dict(options)
    write_options.pop("fetchsize", None)
    write_options.update({"dbtable": table, "batchsize": str(batch), "numPartitions": str(connections)})
    if truncate:
        if mode == "overwrite":
            write_options["truncate"] = "true"
        else:
            LOG.warning("truncate=True only applies to overwrite mode; ignored for mode=%s", mode)
    elif mode == "overwrite":
        LOG.warning("Overwriting %s.%s without truncate: the table is dropped and re-created", source_name, table)
    LOG.info("JDBC write to %s.%s mode=%s batchsize=%d connections=%d", source_name, table, mode, batch, connections)
    df.write.format("jdbc").options(**write_options).mode(mode).save()
    return {"source": source_name, "table": table, "mode": mode, "batchsize": batch,
            "num_partitions": connections, "truncate": bool(truncate and mode == "overwrite")}


def query_bounds(spark, source_name, table, column, config, where=None):
    """``(min, max)`` of ``column`` in ``table`` - used to size partitioned reads."""
    if not _IDENTIFIER_RE.match(str(column)):
        raise ValueError("invalid column name: %r" % (column,))
    pushdown = build_pushdown_query(table, "MIN(%s) lo, MAX(%s) hi" % (column, column), where=where, alias="b")
    row = read_jdbc_table(spark, source_name, pushdown, config).collect()[0]
    return row[0], row[1]


def suggest_num_partitions(row_estimate, rows_per_partition=500000, max_partitions=64):
    """Partitions for a JDBC read: one per ``rows_per_partition`` rows, capped for the source DB."""
    if not row_estimate or row_estimate <= 0:
        return 1
    return max(1, min(int(max_partitions), int(math.ceil(float(row_estimate) / rows_per_partition))))
