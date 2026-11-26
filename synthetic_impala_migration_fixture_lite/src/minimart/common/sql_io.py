"""Hive writes, Impala/beeline command builders, JDBC I/O and job run auditing.

Shell commands are built as argument lists and only executed when dry_run=False.
"""

import argparse
import datetime as dt
import subprocess
import uuid

from minimart.common import tables as tn
from minimart.common.settings import JDBC_DRIVERS, JDBC_URLS, get_secret, to_iso

IMPALA_HOST = "impala-lb.example.invalid:21000"
BEELINE_URL = "jdbc:hive2://hs2.example.invalid:10000/default;principal=hive/_HOST@EXAMPLE.INVALID"


# ----------------------------------------------------------------- Hive
def spec_sql(spec):
    return ", ".join("%s='%s'" % kv for kv in spec.items())


def insert_overwrite(spark, df, table, dry_run=False):
    """Positional insertInto, so reorder to DDL order (partition columns last)."""
    ordered = df.select(*tn.columns(table))
    if not dry_run:
        spark.sql("SET hive.exec.dynamic.partition.mode=nonstrict")
        ordered.write.mode("overwrite").insertInto(table, overwrite=True)
    return ordered


def add_partition_sql(table, spec, location=None):
    sql = "ALTER TABLE %s ADD IF NOT EXISTS PARTITION (%s)" % (table, spec_sql(spec))
    return sql + (" LOCATION '%s'" % location if location else "")


# --------------------------------------------------------------- Impala
def refresh_sql(table, spec=None):
    return "REFRESH %s" % table + (" PARTITION (%s)" % spec_sql(spec) if spec else "")


def compute_stats_sql(table, incremental=False):
    return ("COMPUTE INCREMENTAL STATS %s" if incremental else "COMPUTE STATS %s") % table


def impala_cmd(query=None, query_file=None, variables=None, host=IMPALA_HOST):
    cmd = ["impala-shell", "-i", host, "-k", "--ssl"]
    cmd += ["--var=%s=%s" % kv for kv in sorted((variables or {}).items())]
    return cmd + (["-q", query] if query else ["-f", query_file])


def beeline_cmd(sql_file, hivevars=None, url=BEELINE_URL):
    cmd = ["beeline", "-u", url, "--silent=true"]
    for key, value in sorted((hivevars or {}).items()):
        cmd += ["--hivevar", "%s=%s" % (key, value)]
    return cmd + ["-f", sql_file]


def run_cmd(cmd, dry_run=True):
    if dry_run:
        return " ".join(cmd)
    return subprocess.check_call(cmd)


# ----------------------------------------------------------------- JDBC
def jdbc_props(source):
    prefix = "MINI_%s_DB" % source.upper()
    return {"user": get_secret(prefix + "_USER"), "password": get_secret(prefix + "_PASSWORD"),
            "driver": JDBC_DRIVERS[source], "fetchsize": "5000"}


def read_jdbc(spark, source, table, props=None):
    return spark.read.jdbc(JDBC_URLS[source], table, properties=props or jdbc_props(source))


def write_jdbc(df, source, table, mode="overwrite"):
    df.write.jdbc(JDBC_URLS[source], table, mode=mode, properties=jdbc_props(source))


# ---------------------------------------------------------------- jobs
def job_args(argv=None, description=None):
    parser = argparse.ArgumentParser(description=description)
    parser.add_argument("--run-dt", type=to_iso, required=True, help="business date YYYY-MM-DD")
    parser.add_argument("--dry-run", action="store_true")
    return parser.parse_args(argv)


def run_log_row(job, run_dt, status, started_at, rows_out=None, err_msg=None):
    return (str(uuid.uuid4()), job, status, started_at, dt.datetime.now(), rows_out,
            (err_msg or "")[:2000] or None, run_dt)


def run_job(spark, job, run_dt, fn, dry_run=False):
    """Run ``fn(spark, run_dt, dry_run)`` and append one row to synth_audit.run_log."""
    started, status, err, rows = dt.datetime.now(), "SUCCEEDED", None, None
    try:
        rows = fn(spark, run_dt, dry_run=dry_run)
        return rows
    except Exception as exc:
        status, err = "FAILED", str(exc)
        raise
    finally:
        if not dry_run:
            row = run_log_row(job, run_dt, status, started, rows if isinstance(rows, int) else None, err)
            schema = spark.table(tn.AUDIT_RUN_LOG).schema
            spark.createDataFrame([row], schema).write.insertInto(tn.AUDIT_RUN_LOG)
