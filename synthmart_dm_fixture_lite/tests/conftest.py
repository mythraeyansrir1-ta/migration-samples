"""Shared pytest fixtures for the synthmart unit tests.

Run from the repo root:
    python -m pytest tests -q -p no:cacheprovider

The Spark tests use a tiny local session (no Hive, no YARN). They are skipped when
pyspark or a JVM is not available, so the pure python tests still run on a laptop.
"""
import os
import sys
import shutil
import tempfile

import pytest

sys.dont_write_bytecode = True

# src layout: synthmart / lakeio / sparkprofile / hive_apply live under src/
REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SRC_DIR = os.path.join(REPO_ROOT, "src")
if SRC_DIR not in sys.path:
    sys.path.insert(0, SRC_DIR)

# nothing in the tests is allowed to reach out (stored procs, impala-shell, mailx ...)
os.environ.setdefault("DRY_RUN", "1")
os.environ.setdefault("SQL_ENVIRONMENT", "dev")


def _have_jvm():
    return bool(shutil.which("java") or os.environ.get("JAVA_HOME"))


@pytest.fixture(scope="session")
def repo_root():
    return REPO_ROOT


@pytest.fixture(scope="session")
def spark():
    """Session-wide local SparkSession (local[1], 1 shuffle partition, no Hive support)."""
    try:
        from pyspark.sql import SparkSession
    except ImportError:
        pytest.skip("pyspark is not installed")
    if not _have_jvm():
        pytest.skip("no JVM available (java not on PATH and JAVA_HOME not set)")

    warehouse = tempfile.mkdtemp(prefix="synthmart_test_wh_")
    try:
        session = (
            SparkSession.builder.master("local[1]")
            .appName("synthmart-unit-tests")
            .config("spark.sql.shuffle.partitions", "1")
            .config(map={
                "spark.ui.enabled": "false",
                "spark.sql.ansi.enabled": "false",
                "spark.sql.session.timeZone": "UTC",
                "spark.sql.warehouse.dir": warehouse,
                "spark.driver.memory": "1g",
                "spark.default.parallelism": "1",
            })
            .getOrCreate()
        )
    except Exception as e:  # pragma: no cover - only when the JVM cannot start
        shutil.rmtree(warehouse, ignore_errors=True)
        pytest.skip("could not start a local SparkSession: %s" % str(e)[:200])

    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()
    shutil.rmtree(warehouse, ignore_errors=True)


@pytest.fixture
def dry_run(monkeypatch):
    # force the print-only path of every helper that could shell out / connect
    monkeypatch.setenv("DRY_RUN", "1")
    return True


@pytest.fixture
def in_tmp(tmp_path, monkeypatch):
    # some helpers write to relative paths (output/..., logs/...), keep them out of the repo
    monkeypatch.chdir(tmp_path)
    return tmp_path


class FakeConf(object):
    """Records spark.conf.set calls so tests never touch the real session config."""

    def __init__(self):
        self.values = {}

    def set(self, key, value):
        self.values[key] = value

    def get(self, key, default=None):
        return self.values.get(key, default)


class FakeSpark(object):
    """Minimal stand-in for a Hive-enabled session: records sql() text, serves tables from a dict."""

    def __init__(self, tables=None, real=None):
        self.conf = FakeConf()
        self.statements = []
        self.tables = tables or {}
        self.real = real
        self.table_calls = []
        self.created = []

    def createDataFrame(self, rows, schema=None):
        # run_iq_loads.JobRunRecorder builds its audit rows this way; keep them for the asserts
        self.created.append((list(rows), schema))
        return ("fake_df", len(self.created))

    def sql(self, stmt):
        self.statements.append(stmt)
        if self.real is not None and stmt.strip().lower().startswith("select"):
            return self.real.sql(stmt)
        return None

    def table(self, name):
        self.table_calls.append(name)
        if name not in self.tables:
            raise KeyError("table not stubbed: " + name)
        return self.tables[name]


@pytest.fixture
def fake_spark():
    return FakeSpark()
