"""Detect schema drift in JSON landing feeds.

Spark infers the schema of the day's JSON delivery; it is compared with the
columns declared for the raw table, and differences are written to
synth_audit.schema_drift_events.
"""

import datetime as dt

from synthmart.common import table_names as tn
from synthmart.common.catalog_columns import TABLE_COLUMNS
from synthmart.common.hive_utils import append_into
from synthmart.common.job_base import run_job
from synthmart.common.paths import landing_path

JOB_NAME = "schema_drift_detector"
INPUTS = ["/data/landing/customers", "/data/landing/interactions"]
OUTPUTS = [tn.AUDIT_SCHEMA_DRIFT_EVENTS]

JSON_FEEDS = ((tn.RAW_CUSTOMERS, "customers"), (tn.RAW_INTERACTIONS, "interactions"))

# Spark's JSON inference never produces INT, only BIGINT/DOUBLE/STRING.
_EQUIVALENT = {"int": "bigint", "integer": "bigint", "long": "bigint", "float": "double"}


def normalize_type(type_name):
    t = type_name.lower().replace(" ", "")
    return _EQUIVALENT.get(t, t)


def diff_columns(expected, observed):
    """Return (column, change_type, expected_type, observed_type) tuples."""
    exp = dict((n.lower(), t) for n, t in expected)
    obs = dict((n.lower(), t) for n, t in observed)
    events = []
    for name, etype in exp.items():
        if name not in obs:
            events.append((name, "REMOVED", etype, None))
        elif not normalize_type(obs[name]).startswith(normalize_type(etype).split("<")[0]):
            events.append((name, "TYPE_CHANGED", etype, obs[name]))
    for name, otype in obs.items():
        if name not in exp:
            events.append((name, "ADDED", None, otype))
    return sorted(events)


def observed_columns(spark, source, run_date):
    df = spark.read.option("samplingRatio", "0.1").json(landing_path(source, run_date))
    return [(f.name, f.dataType.simpleString()) for f in df.schema.fields]


def run(spark, run_date, dry_run=False):
    now = dt.datetime.now()
    rows = []
    for table, source in JSON_FEEDS:
        for col, change, etype, otype in diff_columns(TABLE_COLUMNS[table], observed_columns(spark, source, run_date)):
            rows.append((table, col, change, etype, otype, now, run_date))
    if rows:
        df = spark.createDataFrame(rows, "table_name string, column_name string, change_type string, "
                                         "expected_type string, observed_type string, detected_ts timestamp, "
                                         "run_date string")
        append_into(spark, df, tn.AUDIT_SCHEMA_DRIFT_EVENTS, dry_run=dry_run)
    return len(rows)


if __name__ == "__main__":
    run_job(JOB_NAME, run, __doc__)
