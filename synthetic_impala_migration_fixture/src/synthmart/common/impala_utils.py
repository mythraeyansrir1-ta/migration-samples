"""impala-shell helpers.

Impala caches metastore metadata, so after Spark/Hive writes the marts we issue
REFRESH / INVALIDATE METADATA / COMPUTE STATS through impala-shell. Commands
are built as argument lists and only executed when dry_run is False.
"""

import subprocess

from synthmart.common.hive_utils import partition_spec_sql

DEFAULT_IMPALA_HOST = "impala-coordinator.example.invalid:21000"


def refresh_statement(table, spec=None):
    if spec:
        return "REFRESH %s PARTITION (%s)" % (table, partition_spec_sql(spec))
    return "REFRESH %s" % table


def invalidate_metadata_statement(table=None):
    return "INVALIDATE METADATA %s" % table if table else "INVALIDATE METADATA"


def compute_stats_statement(table, incremental=False, spec=None):
    if incremental:
        stmt = "COMPUTE INCREMENTAL STATS %s" % table
        if spec:
            stmt += " PARTITION (%s)" % partition_spec_sql(spec)
        return stmt
    return "COMPUTE STATS %s" % table


def impala_shell_cmd(query=None, query_file=None, host=DEFAULT_IMPALA_HOST,
                     kerberos=True, ssl=True, variables=None, output_file=None, delimiter=None):
    if bool(query) == bool(query_file):
        raise ValueError("pass exactly one of query or query_file")
    cmd = ["impala-shell", "-i", host]
    if kerberos:
        cmd.append("-k")
    if ssl:
        cmd.append("--ssl")
    for key, value in sorted((variables or {}).items()):
        cmd.append("--var=%s=%s" % (key, value))
    if query:
        cmd.extend(["-q", query])
    else:
        cmd.extend(["-f", query_file])
    if output_file:
        cmd.extend(["-B", "-o", output_file])
        if delimiter:
            cmd.append("--output_delimiter=%s" % delimiter)
    return cmd


def run_impala(cmd, dry_run=True):
    if dry_run:
        return " ".join(cmd)
    return subprocess.check_output(cmd)


def refresh_tables(tables, host=DEFAULT_IMPALA_HOST, dry_run=True):
    stmts = ";\n".join(refresh_statement(t) for t in tables) + ";"
    return run_impala(impala_shell_cmd(query=stmts, host=host), dry_run=dry_run)
