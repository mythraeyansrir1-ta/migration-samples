"""Hive helpers: beeline / Hive CLI execution, partition DDL and metastore queries.

Two execution paths exist:

* **Spark SQL** (``spark.sql``) for metastore operations issued from inside a Spark job:
  ``ALTER TABLE ... ADD PARTITION``, ``MSCK REPAIR TABLE``, ``SHOW PARTITIONS``,
  ``ANALYZE TABLE``.  They hit the shared Hive metastore because the jobs build their
  session with ``enableHiveSupport()``.
* **beeline** against HiveServer2 for what Spark 2.4 cannot do: Hive ACID tables
  (``synth_audit.sla_breach_log``), ``TRANSFORM ... USING`` streaming scripts, ``ADD JAR``
  plus ``CREATE TEMPORARY FUNCTION`` with the synth-hive-udfs jar, and the legacy Hive
  staging path kept for disaster recovery.  :func:`run_hive_cli` survives only for the
  Oozie actions that still call the deprecated Hive CLI (scripts/hive_cli_legacy_runner.sh).

Table names are validated against a strict ``db.table`` pattern before they are formatted
into DDL; partition values are always quoted.
"""
import logging
import os
import re
import time
from collections import OrderedDict

from store_analytics.common.exceptions import ConfigError
from store_analytics.common.hdfs_utils import run_external_command
from store_analytics.common.partition_utils import (
    HIVE_DEFAULT_PARTITION,
    chunk_values,
    format_partition_value,
    parse_partition_path,
    quote_partition_value,
)

LOG = logging.getLogger(__name__)

DEFAULT_BEELINE_BIN = "/usr/bin/beeline"
DEFAULT_HIVE_BIN = "/usr/bin/hive"
DEFAULT_JDBC_URL = ("jdbc:hive2://hs2-lb.cdh.synthmart.example:10000/default;"
                    "principal=hive/_HOST@SYNTHMART.EXAMPLE;ssl=true")
DEFAULT_QUEUE = "root.synthmart.etl"
DEFAULT_BEELINE_TIMEOUT_SECONDS = 4 * 3600
DROP_PARTITION_BATCH_SIZE = 100

_TABLE_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)?$")
_COLUMN_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_HIVEVAR_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_.]*$")
_NOT_PARTITIONED_MARKERS = ("not partitioned", "partition_schema_is_empty", "is not a partitioned table")


def _section_value(config, section, name, default=None):
    node = config.get(section) if config is not None else None
    value = node.get(name) if node else None
    return default if value is None else value


def validate_table_name(table):
    """Return ``table`` if it is a plain ``table`` or ``db.table`` identifier, else raise."""
    if not table or not _TABLE_RE.match(str(table)):
        raise ValueError("invalid Hive table name: %r" % (table,))
    return str(table)


def split_table_name(table, default_db="default"):
    """``synth_core.dim_store`` -> ``("synth_core", "dim_store")``."""
    validate_table_name(table)
    if "." in table:
        db, name = table.split(".", 1)
        return db, name
    return default_db, table


def _spec_items(spec):
    if spec is None:
        raise ValueError("partition spec is required")
    if isinstance(spec, str):
        items = list(parse_partition_path(spec).items())
    elif isinstance(spec, dict):
        items = list(spec.items())
    else:
        items = [tuple(pair) for pair in spec]
    if not items:
        raise ValueError("empty partition spec: %r" % (spec,))
    return items


def partition_spec_to_sql(spec):
    """Render a partition spec as ``col1='v1', col2='v2'`` for ``PARTITION (...)`` clauses.

    ``spec`` may be a dict (insertion order is the partition order), a list of
    ``(column, value)`` pairs or a path fragment such as ``ingest_dt=2024-01-15/ingest_hour=03``.
    ``date`` values are rendered as ``YYYY-MM-DD``.
    """
    parts = []
    for column, value in _spec_items(spec):
        if not _COLUMN_RE.match(str(column)):
            raise ValueError("invalid partition column: %r" % (column,))
        if value is None:
            raise ValueError("partition column %s has no value" % column)
        parts.append("%s=%s" % (column, quote_partition_value(format_partition_value(value))))
    return ", ".join(parts)


# ---------------------------------------------------------------------------------------
# beeline / hive CLI
# ---------------------------------------------------------------------------------------
def hivevar_args(hivevars, flag="--hivevar"):
    """``["--hivevar", "k=v", ...]`` sorted by name; dates/booleans rendered Hive-style."""
    args = []
    for key in sorted(hivevars or {}):
        if not _HIVEVAR_RE.match(str(key)):
            raise ValueError("invalid variable name: %r" % (key,))
        value = hivevars[key]
        if value is None:
            raise ValueError("variable %s has no value" % key)
        args.extend([flag, "%s=%s" % (key, format_partition_value(value))])
    return args


def build_beeline_command(sql_file=None, query=None, hivevars=None, config=None):
    """Argument list for a beeline run of ``sql_file`` (``-f``) or ``query`` (``-e``).

    Output is ``tsv2`` with a header so callers can parse it with :func:`parse_beeline_output`.
    The MapReduce queue defaults to ``spark.yarn_queue`` unless ``hive.yarn_queue`` is set.
    """
    if bool(sql_file) == bool(query):
        raise ValueError("pass exactly one of sql_file or query")
    beeline = _section_value(config, "hive", "beeline_bin", DEFAULT_BEELINE_BIN)
    jdbc_url = _section_value(config, "hive", "jdbc_url", DEFAULT_JDBC_URL)
    queue = (_section_value(config, "hive", "yarn_queue")
             or _section_value(config, "spark", "yarn_queue", DEFAULT_QUEUE))
    cmd = [
        beeline, "-u", jdbc_url,
        "--silent=true", "--showHeader=true", "--outputformat=tsv2",
        "--hiveconf", "mapreduce.job.queuename=%s" % queue,
    ]
    cmd.extend(hivevar_args(hivevars))
    if sql_file:
        cmd.extend(["-f", sql_file])
    else:
        cmd.extend(["-e", query])
    return cmd


def _abbreviate(query, width=120):
    text = " ".join((query or "").split())
    return text if len(text) <= width else text[:width - 3] + "..."


def run_beeline(sql_file=None, query=None, hivevars=None, config=None, dry_run=False):
    """Execute a HiveQL file or statement through beeline and return its stdout.

    Raises :class:`ExternalCommandError` on a non-zero exit (HiveServer2 errors are in
    ``stderr``) and :class:`ConfigError` when ``sql_file`` does not exist locally.
    """
    cmd = build_beeline_command(sql_file=sql_file, query=query, hivevars=hivevars, config=config)
    target = sql_file or _abbreviate(query)
    if dry_run:
        LOG.info("[dry-run] beeline %s hivevars=%s", target, dict(hivevars or {}))
        return ""
    if sql_file and not os.path.isfile(sql_file):
        raise ConfigError("SQL file not found: %s" % sql_file, key="sql_file")
    timeout = float(_section_value(config, "hive", "beeline_timeout_seconds", DEFAULT_BEELINE_TIMEOUT_SECONDS))
    LOG.info("Running beeline: %s", target)
    started = time.time()
    result = run_external_command(cmd, timeout=timeout, check=True)
    LOG.info("beeline finished in %.1fs (%s)", time.time() - started, target)
    return result.stdout


def run_hive_cli(sql_file, hiveconf=None, config=None):
    """Run ``hive -f`` (deprecated Hive CLI) - only for the legacy Oozie actions."""
    LOG.warning("Hive CLI is deprecated on CDH 6 (RDE-1011); use run_beeline for %s", sql_file)
    if not sql_file or not os.path.isfile(sql_file):
        raise ConfigError("SQL file not found: %s" % sql_file, key="sql_file")
    hive_bin = _section_value(config, "hive", "hive_bin", DEFAULT_HIVE_BIN)
    cmd = [hive_bin, "-S", "-f", sql_file] + hivevar_args(hiveconf, flag="--hiveconf")
    timeout = float(_section_value(config, "hive", "beeline_timeout_seconds", DEFAULT_BEELINE_TIMEOUT_SECONDS))
    return run_external_command(cmd, timeout=timeout, check=True).stdout


def parse_beeline_output(text):
    """Parse ``--outputformat=tsv2 --showHeader=true`` output into a list of dicts.

    Column headers come back as ``table.column`` (hive.resultset.use.unique.column.names);
    the table prefix is dropped.  ``NULL`` becomes ``None``.
    """
    lines = [line for line in (text or "").splitlines() if line.strip()]
    if not lines:
        return []
    header = [col.split(".")[-1] for col in lines[0].split("\t")]
    rows = []
    for line in lines[1:]:
        values = line.split("\t")
        values += [None] * (len(header) - len(values))
        rows.append(OrderedDict(
            (name, None if value in (None, "NULL") else value) for name, value in zip(header, values)
        ))
    return rows


def beeline_query(query, config=None, hivevars=None):
    """Run a SELECT through beeline and return parsed rows (ACID tables, Hive-only views)."""
    return parse_beeline_output(run_beeline(query=query, hivevars=hivevars, config=config))


# ---------------------------------------------------------------------------------------
# metastore operations through Spark SQL
# ---------------------------------------------------------------------------------------
def _escape_literal(value):
    return str(value).replace("\\", "\\\\").replace("'", "\\'")


def add_partition(spark, table, spec, location=None, if_not_exists=True):
    """Register a partition (``ALTER TABLE ... ADD PARTITION``); returns the statement.

    ``location`` is required for external tables whose directories do not follow the
    ``col=value`` layout below the table location.
    """
    table = validate_table_name(table)
    stmt = "ALTER TABLE %s ADD %sPARTITION (%s)" % (
        table, "IF NOT EXISTS " if if_not_exists else "", partition_spec_to_sql(spec))
    if location:
        stmt += " LOCATION '%s'" % _escape_literal(location)
    LOG.info("Registering partition: %s", stmt)
    spark.sql(stmt)
    return stmt


def msck_repair(spark, table):
    """Discover partition directories missing from the metastore; returns the statement used."""
    table = validate_table_name(table)
    stmt = "MSCK REPAIR TABLE %s" % table
    try:
        spark.sql(stmt)
    except Exception as exc:
        LOG.warning("%s failed (%s); retrying as ALTER TABLE ... RECOVER PARTITIONS", stmt, exc)
        stmt = "ALTER TABLE %s RECOVER PARTITIONS" % table
        spark.sql(stmt)
    return stmt


def _is_not_partitioned(exc):
    message = str(exc).lower()
    return any(marker in message for marker in _NOT_PARTITIONED_MARKERS)


def list_table_partitions(spark, table):
    """Registered partitions of ``table`` as ordered ``{column: value}`` dicts.

    Non-partitioned tables return ``[]``; a missing table raises.
    """
    table = validate_table_name(table)
    try:
        rows = spark.sql("SHOW PARTITIONS %s" % table).collect()
    except Exception as exc:
        if _is_not_partitioned(exc):
            LOG.debug("%s is not partitioned", table)
            return []
        raise
    return [parse_partition_path(row[0]) for row in rows]


def drop_partitions_older_than(spark, table, partition_col, cutoff_value, dry_run=False):
    """Drop every partition whose ``partition_col`` value sorts before ``cutoff_value``.

    Values are compared as strings, which is chronological for the ISO formats used by
    the warehouse.  For external tables this removes the metastore entries only; the
    directories are purged by the retention scripts.  Returns the expired values (also in
    dry-run mode, where nothing is dropped).
    """
    table = validate_table_name(table)
    if not _COLUMN_RE.match(str(partition_col)):
        raise ValueError("invalid partition column: %r" % (partition_col,))
    cutoff = format_partition_value(cutoff_value)
    partitions = list_table_partitions(spark, table)
    if partitions and partition_col not in partitions[0]:
        raise ValueError("%s is not a partition column of %s (columns: %s)"
                         % (partition_col, table, ", ".join(partitions[0])))
    expired = sorted({
        p[partition_col] for p in partitions
        if p.get(partition_col) not in (None, "", HIVE_DEFAULT_PARTITION) and p[partition_col] < cutoff
    })
    if not expired:
        LOG.info("No partitions of %s older than %s=%s", table, partition_col, cutoff)
        return []
    if len(expired[0]) != len(cutoff):
        LOG.warning("Partition values of %s.%s (%r) and cutoff %r differ in format; "
                    "string comparison may not be chronological", table, partition_col, expired[0], cutoff)
    if dry_run:
        LOG.info("[dry-run] would drop %d partition(s) of %s older than %s (oldest %s)",
                 len(expired), table, cutoff, expired[0])
        return expired
    for chunk in chunk_values(expired, DROP_PARTITION_BATCH_SIZE):
        specs = ", ".join("PARTITION (%s)" % partition_spec_to_sql([(partition_col, value)]) for value in chunk)
        spark.sql("ALTER TABLE %s DROP IF EXISTS %s" % (table, specs))
    LOG.info("Dropped %d partition(s) of %s older than %s=%s", len(expired), table, partition_col, cutoff)
    return expired


def table_exists(spark, table):
    """True when ``table`` (``db.table``) exists in the metastore.

    Spark 2.4 has no ``Catalog.tableExists``; ``SHOW TABLES ... LIKE`` avoids listing every
    table of the big feature/mart databases.
    """
    db, name = split_table_name(table)
    try:
        rows = spark.sql("SHOW TABLES IN %s LIKE '%s'" % (db, name)).collect()
    except Exception as exc:
        LOG.debug("SHOW TABLES IN %s failed: %s", db, exc)
        return False
    return any(row["tableName"].lower() == name.lower() and not row["isTemporary"] for row in rows)


def describe_table_location(spark, table, partition_spec=None):
    """Storage location of a table or partition from ``DESCRIBE FORMATTED`` (``None`` if absent)."""
    table = validate_table_name(table)
    stmt = "DESCRIBE FORMATTED %s" % table
    if partition_spec:
        stmt += " PARTITION (%s)" % partition_spec_to_sql(partition_spec)
    for row in spark.sql(stmt).collect():
        if (row[0] or "").strip().rstrip(":") == "Location":
            return (row[1] or "").strip() or None
    return None


def set_dynamic_partition_conf(spark, config=None):
    """Session settings for dynamic-partition inserts; returns the values applied.

    Called by ``SparkJob.write_table`` before every ``insertInto``.  Settings Spark refuses
    are logged and skipped.
    """
    settings = OrderedDict([
        ("hive.exec.dynamic.partition", "true"),
        ("hive.exec.dynamic.partition.mode", str(_section_value(config, "hive", "dynamic_partition_mode", "nonstrict"))),
        ("hive.exec.max.dynamic.partitions", str(_section_value(config, "hive", "max_dynamic_partitions", 5000))),
        ("hive.exec.max.dynamic.partitions.pernode",
         str(_section_value(config, "hive", "max_dynamic_partitions_pernode", 2000))),
        ("spark.sql.sources.partitionOverwriteMode",
         str(_section_value(config, "spark", "partition_overwrite_mode", "dynamic"))),
    ])
    applied = OrderedDict()
    for key, value in settings.items():
        try:
            spark.conf.set(key, value)
            applied[key] = value
        except Exception as exc:
            LOG.warning("Could not set %s=%s: %s", key, value, exc)
    return applied


def compute_hive_stats(spark, table, partition_spec=None):
    """``ANALYZE TABLE ... COMPUTE STATISTICS`` (best effort, returns success)."""
    table = validate_table_name(table)
    stmt = "ANALYZE TABLE %s" % table
    if partition_spec:
        stmt += " PARTITION (%s)" % partition_spec_to_sql(partition_spec)
    stmt += " COMPUTE STATISTICS"
    try:
        spark.sql(stmt)
    except Exception as exc:
        LOG.warning("Statistics not computed for %s: %s", table, exc)
        return False
    LOG.info("Computed statistics: %s", stmt)
    return True
