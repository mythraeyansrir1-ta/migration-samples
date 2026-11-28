"""impala-shell wrappers: metadata refresh after Spark/Hive writes, statistics, ad-hoc queries.

Impala caches table and file metadata in its catalog.  After a Spark job (or a Hive
script) rewrites partitions, the BI users querying the marts through Impala only see the
new files after a ``REFRESH``; tables created or dropped outside Impala need an
``INVALIDATE METADATA``.  ``SparkJob.write_table`` calls :func:`refresh_table` when
``impala.refresh_after_write`` is on, the maintenance runner computes statistics, and the
flash reports run their ``.sql`` files through :func:`run_impala_file`.

Connections go through the impalad load balancer with Kerberos (``-k``) and TLS; the
admission-control pool comes from ``impala.request_pool``.
"""
import logging
import os
import re
import tempfile
import time
from collections import OrderedDict

from store_analytics.common.exceptions import ConfigError, ExternalCommandError
from store_analytics.common.hdfs_utils import run_external_command
from store_analytics.common.hive_utils import partition_spec_to_sql, validate_table_name
from store_analytics.common.retry import call_with_retry

LOG = logging.getLogger(__name__)

DEFAULT_IMPALA_SHELL = "/usr/bin/impala-shell"
DEFAULT_HOST = "impalad-lb.cdh.synthmart.example"
DEFAULT_PORT = 21000
DEFAULT_TIMEOUT_SECONDS = 1800
DEFAULT_ATTEMPTS = 3
RETRY_DELAY_SECONDS = 20
#: impala-shell -q gets unwieldy past this; longer batches are written to a script file
MAX_INLINE_STATEMENTS = 25

# errors seen while an impalad behind the load balancer restarts or the catalog reloads
_TRANSIENT_MARKERS = (
    "Could not connect",
    "TTransportException",
    "Connection reset",
    "Error communicating with impalad",
    "Socket error",
    "catalog update",
)
_VALID_ACTIONS = ("refresh", "invalidate", "compute_stats", "compute_incremental_stats")


def _impala_setting(config, name, default=None):
    section = config.get("impala") if config is not None else None
    value = section.get(name) if section else None
    return default if value is None else value


def _is_transient(exc):
    text = "%s %s" % (exc, getattr(exc, "stderr", "") or "")
    return any(marker in text for marker in _TRANSIENT_MARKERS)


def build_impala_shell_command(query=None, query_file=None, config=None, delimited=False):
    """Argument list for impala-shell running ``query`` (``-q``) or ``query_file`` (``-f``).

    ``delimited`` switches to machine-readable output (``-B --print_header``, tab separated)
    for :func:`parse_delimited_output`.
    """
    if bool(query) == bool(query_file):
        raise ValueError("pass exactly one of query or query_file")
    shell = _impala_setting(config, "impala_shell_bin", DEFAULT_IMPALA_SHELL)
    host = _impala_setting(config, "host", DEFAULT_HOST)
    port = _impala_setting(config, "port", DEFAULT_PORT)
    cmd = [shell, "-i", "%s:%s" % (host, port)]
    if _impala_setting(config, "use_kerberos", True):
        cmd.append("-k")
    if _impala_setting(config, "use_ssl", True):
        cmd.append("--ssl")
        ca_cert = _impala_setting(config, "ca_cert")
        if ca_cert:
            cmd.append("--ca_cert=%s" % ca_cert)
    pool = _impala_setting(config, "request_pool")
    if pool:
        cmd.append("--query_option=REQUEST_POOL=%s" % pool)
    cmd.append("--quiet")
    if delimited:
        cmd.extend(["-B", "--print_header"])
    if query:
        cmd.extend(["-q", query])
    else:
        cmd.extend(["-f", query_file])
    return cmd


def _execute(cmd, config, label):
    timeout = float(_impala_setting(config, "query_timeout_seconds", DEFAULT_TIMEOUT_SECONDS))
    attempts = int(_impala_setting(config, "retry_attempts", DEFAULT_ATTEMPTS))
    started = time.time()
    result = call_with_retry(run_external_command, cmd, timeout=timeout, check=True,
                             retry_attempts=attempts, retry_delay=RETRY_DELAY_SECONDS,
                             retry_exceptions=(ExternalCommandError,), retry_if=_is_transient,
                             retry_logger=LOG)
    LOG.info("impala-shell finished in %.1fs: %s", time.time() - started, label)
    return result.stdout


def run_impala_query(query, config=None, dry_run=False, delimited=False):
    """Run one statement (or a ``;``-separated batch) and return impala-shell's stdout."""
    cmd = build_impala_shell_command(query=query, config=config, delimited=delimited)
    label = " ".join(query.split())[:160]
    if dry_run:
        LOG.info("[dry-run] impala-shell -q %s", label)
        return ""
    return _execute(cmd, config, label)


def run_impala_file(path, config=None, dry_run=False, variables=None):
    """Run a local ``.sql`` file; ``variables`` become ``--var=KEY=VALUE`` (``${var:KEY}``)."""
    cmd = build_impala_shell_command(query_file=path, config=config)
    for key in sorted(variables or {}):
        if not re.match(r"^[A-Za-z_][A-Za-z0-9_]*$", str(key)):
            raise ValueError("invalid impala variable name: %r" % (key,))
        cmd.insert(-2, "--var=%s=%s" % (key, variables[key]))
    if dry_run:
        LOG.info("[dry-run] impala-shell -f %s vars=%s", path, dict(variables or {}))
        return ""
    if not os.path.isfile(path):
        raise ConfigError("Impala SQL file not found: %s" % path, key="query_file")
    return _execute(cmd, config, os.path.basename(path))


def invalidate_metadata(table, config=None, dry_run=False):
    """``INVALIDATE METADATA db.table`` - after DDL or new tables created outside Impala.

    A catalog-wide ``INVALIDATE METADATA`` stalls every Impala query on the cluster for
    minutes, so a table name is mandatory.
    """
    if not table:
        raise ValueError("a table name is required; catalog-wide INVALIDATE METADATA is not allowed")
    stmt = "INVALIDATE METADATA %s" % validate_table_name(table)
    run_impala_query(stmt, config=config, dry_run=dry_run)
    return stmt


def refresh_table(table, partition_spec=None, config=None, dry_run=False):
    """``REFRESH db.table [PARTITION (...)]`` - after Spark/Hive wrote new files."""
    stmt = "REFRESH %s" % validate_table_name(table)
    if partition_spec:
        stmt += " PARTITION (%s)" % partition_spec_to_sql(partition_spec)
    run_impala_query(stmt, config=config, dry_run=dry_run)
    return stmt


def compute_stats(table, incremental=False, partition_spec=None, config=None, dry_run=False):
    """``COMPUTE [INCREMENTAL] STATS``; a partition spec requires ``incremental``."""
    table = validate_table_name(table)
    if partition_spec and not incremental:
        raise ValueError("partition_spec is only supported with COMPUTE INCREMENTAL STATS")
    if incremental:
        stmt = "COMPUTE INCREMENTAL STATS %s" % table
        if partition_spec:
            stmt += " PARTITION (%s)" % partition_spec_to_sql(partition_spec)
    else:
        stmt = "COMPUTE STATS %s" % table
    run_impala_query(stmt, config=config, dry_run=dry_run)
    return stmt


def run_impala_statements(statements, config=None, dry_run=False):
    """Run several statements in one impala-shell session (one Kerberos handshake).

    Short batches go inline through ``-q``; long ones through a temporary script file.
    """
    statements = [s.strip().rstrip(";") for s in statements if s and s.strip()]
    if not statements:
        return ""
    if len(statements) <= MAX_INLINE_STATEMENTS:
        return run_impala_query("; ".join(statements), config=config, dry_run=dry_run)
    if dry_run:
        LOG.info("[dry-run] impala-shell script with %d statements", len(statements))
        return ""
    handle, path = tempfile.mkstemp(prefix="sa_impala_", suffix=".sql")
    try:
        with os.fdopen(handle, "w") as script:
            script.write(";\n".join(statements) + ";\n")
        return run_impala_file(path, config=config)
    finally:
        os.remove(path)


def refresh_tables(tables, config=None, dry_run=False, invalidate=False):
    """Refresh (or invalidate) a list of tables in one session; returns the statements."""
    verb = "INVALIDATE METADATA" if invalidate else "REFRESH"
    statements = ["%s %s" % (verb, validate_table_name(t)) for t in OrderedDict.fromkeys(tables)]
    run_impala_statements(statements, config=config, dry_run=dry_run)
    return statements


def load_table_list(path):
    """Parse config/impala/refresh_tables.txt.

    One table per line, optionally followed by an action (``refresh`` default,
    ``invalidate``, ``compute_stats``, ``compute_incremental_stats``); ``#`` starts a
    comment.  Returns ``[(table, action), ...]`` in file order.
    """
    entries = []
    with open(path) as handle:
        for line_no, raw in enumerate(handle, start=1):
            line = raw.split("#", 1)[0].strip()
            if not line:
                continue
            tokens = line.split()
            table = validate_table_name(tokens[0])
            action = tokens[1].lower() if len(tokens) > 1 else "refresh"
            if action not in _VALID_ACTIONS:
                raise ConfigError("%s:%d: unknown action %r for %s" % (path, line_no, action, table),
                                  key="impala.refresh_tables")
            entries.append((table, action))
    return entries


def parse_delimited_output(text, sep="\t"):
    """Parse ``impala-shell -B --print_header`` output into a list of dicts (``NULL`` -> None)."""
    lines = [line for line in (text or "").splitlines() if line.strip()]
    if not lines:
        return []
    header = [col.strip() for col in lines[0].split(sep)]
    rows = []
    for line in lines[1:]:
        values = line.split(sep)
        if len(values) != len(header):
            LOG.warning("Skipping malformed impala-shell row with %d fields (expected %d)",
                        len(values), len(header))
            continue
        rows.append(OrderedDict((name, None if value == "NULL" else value) for name, value in zip(header, values)))
    return rows
