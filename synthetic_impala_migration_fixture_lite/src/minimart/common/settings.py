"""Paths, properties files and secrets. Pure Python so it can be unit-tested anywhere.

HDFS layout:
    /data/landing/<feed>/load_dt=YYYY-MM-DD/   raw deliveries (+ _SUCCESS marker)
    /data/curated/...                          staged data and exports
    /user/analytics/...                        features and models
    /warehouse/tablespace/...                  Hive warehouse
"""

import datetime as dt
import os

NAMESERVICE = "hdfs://minins"
LANDING = "/data/landing"
CURATED = "/data/curated"
EXPORTS = "/data/curated/exports"
ANALYTICS = "/user/analytics"
MODELS = "/user/analytics/models"
REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", ".."))

JDBC_URLS = {
    "ops": "jdbc:postgresql://ops-db.example.invalid:5432/mini_ops",
    "reporting": "jdbc:sqlserver://report-db.example.invalid:1433;databaseName=mini_reporting",
}
JDBC_DRIVERS = {"ops": "org.postgresql.Driver", "reporting": "com.microsoft.sqlserver.jdbc.SQLServerDriver"}
PLACEHOLDER = "CHANGE_ME"


def partition_path(base, **parts):
    return "/".join([base.rstrip("/")] + ["%s=%s" % kv for kv in parts.items()])


def landing_path(feed, load_dt=None):
    base = "%s/%s" % (LANDING, feed)
    return partition_path(base, load_dt=load_dt) if load_dt else base


def hdfs_uri(path):
    return path if path.startswith("hdfs://") else NAMESERVICE + "/" + path.lstrip("/")


def parse_properties(text):
    props = {}
    for raw in text.splitlines():
        line = raw.strip()
        if not line or line[0] in "#!" or "=" not in line:
            continue
        key, value = line.split("=", 1)
        props[key.strip()] = value.strip()
    return props


def load_properties(path=None):
    path = path or os.path.join(REPO_ROOT, "config", "job.properties")
    with open(path) as fh:
        return parse_properties(fh.read())


def get_secret(name, default=PLACEHOLDER):
    """Secrets come from the scheduler environment; the default never authenticates."""
    return os.environ.get(name, default)


def to_iso(value):
    if isinstance(value, (dt.date, dt.datetime)):
        return value.strftime("%Y-%m-%d")
    return dt.datetime.strptime(str(value), "%Y-%m-%d").strftime("%Y-%m-%d")


def days_back(value, days):
    d = dt.datetime.strptime(to_iso(value), "%Y-%m-%d") - dt.timedelta(days=days)
    return d.strftime("%Y-%m-%d")


def month_id(value):
    return to_iso(value)[:7]
