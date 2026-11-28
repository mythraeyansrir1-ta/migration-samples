"""
Shared pytest fixtures for the store_analytics test-suite.

The suite runs on developer laptops and the CI agent without a cluster: no Hive metastore,
HDFS, YARN, JDBC, SMTP or network.  Spark tests share one local SparkSession configured to
behave like the Spark 2.4 runtime on CDH 6.3 (ANSI off, legacy datetime parsing and store
assignment, last-wins map keys, legacy null/statistics semantics, in-memory catalog), so the
same assertions hold whether the suite runs against pyspark 2.4.8 or a newer local pyspark.

Fixtures
--------
repo_root, config_dir, sql_root, sample_data_dir   (session) repository locations
job_config                                         dev config with audit/impala/alerting/metrics off
spark                                              (session) local[2] SparkSession, skipped without pyspark/Java
run_date                                           2024-01-15, the standard sample business date
fake_hdfs                                          sa_testkit.fakes.FakeHdfs patched into hdfs_utils
no_subprocess                                      fails the test on any subprocess / os.system call
"""
import datetime
import os
import shutil
import subprocess
import sys
import time

import pytest

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), os.pardir))
SRC_DIR = os.path.join(REPO_ROOT, "src")
TESTS_DIR = os.path.join(REPO_ROOT, "tests")

for _path in (TESTS_DIR, SRC_DIR):
    if _path not in sys.path:
        sys.path.insert(0, _path)

os.environ.setdefault("SA_ENV", "dev")
os.environ.setdefault("SA_CONFIG_DIR", os.path.join(REPO_ROOT, "config"))
os.environ.setdefault("SA_SQL_ROOT", os.path.join(REPO_ROOT, "sql"))
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
# ARROW_PRE_0_15_IPC_FORMAT=1 is a cluster-only setting (pyarrow 0.15 + Spark 2.4, see base.yaml);
# newer pyspark refuses to create Python/pandas UDFs while it is set, so never let it leak in here
os.environ.pop("ARROW_PRE_0_15_IPC_FORMAT", None)
# Python workers are separate processes: they only see src/ and tests/ through PYTHONPATH
_WORKER_PYTHONPATH = os.pathsep.join(
    [SRC_DIR, TESTS_DIR] + [p for p in os.environ.get("PYTHONPATH", "").split(os.pathsep)
                            if p and p not in (SRC_DIR, TESTS_DIR)])
os.environ["PYTHONPATH"] = _WORKER_PYTHONPATH
# collected TimestampType values are converted with the Python process timezone
os.environ["TZ"] = "UTC"
if hasattr(time, "tzset"):
    time.tzset()

STANDARD_RUN_DATE = datetime.date(2024, 1, 15)

JOB_CONFIG_OVERRIDES = {
    "audit.enabled": False,
    "impala.refresh_after_write": False,
    "alerting.enabled": False,
    "metrics.enabled": False,
    # never reach out to HDFS for ADD JAR / CREATE TEMPORARY FUNCTION in SQL file tests
    "spark.skip_add_jar": True,
}

# static / core settings: must be known when the session starts
SPARK_BUILDER_CONF = (
    ("spark.sql.catalogImplementation", "in-memory"),
    ("spark.ui.enabled", "false"),
    ("spark.ui.showConsoleProgress", "false"),
    ("spark.driver.memory", "768m"),
    ("spark.driver.host", "localhost"),
    ("spark.driver.extraJavaOptions", "-Duser.timezone=UTC -Dio.netty.tryReflectionSetAccessible=true"),
    ("spark.executor.extraJavaOptions", "-Duser.timezone=UTC -Dio.netty.tryReflectionSetAccessible=true"),
    ("spark.default.parallelism", "2"),
    ("spark.sql.session.timeZone", "UTC"),
    ("spark.sql.shuffle.partitions", "2"),
    ("spark.sql.ansi.enabled", "false"),
    ("spark.sql.legacy.timeParserPolicy", "LEGACY"),
    ("spark.sql.storeAssignmentPolicy", "LEGACY"),
    ("spark.sql.mapKeyDedupPolicy", "LAST_WIN"),
    ("spark.sql.adaptive.enabled", "false"),
    ("spark.sql.sources.partitionOverwriteMode", "dynamic"),
    ("spark.sql.execution.arrow.pyspark.enabled", "false"),
    ("spark.executorEnv.PYTHONPATH", _WORKER_PYTHONPATH),
)

# Spark 2.4 behaviour that later releases changed; keys unknown to (or removed from) the
# running pyspark are skipped one by one, never failing the session
SPARK_LEGACY_RUNTIME_CONF = (
    ("spark.sql.legacy.statisticalAggregate", "true"),
    ("spark.sql.legacy.sizeOfNull", "true"),
    ("spark.sql.legacy.ctePrecedencePolicy", "LEGACY"),
    ("spark.sql.legacy.setCommandRejectsSparkCoreConfs", "false"),
    ("spark.sql.legacy.charVarcharAsString", "true"),
    ("spark.sql.parquet.datetimeRebaseModeInWrite", "CORRECTED"),
    ("spark.sql.parquet.datetimeRebaseModeInRead", "CORRECTED"),
    ("spark.sql.parquet.int96RebaseModeInWrite", "CORRECTED"),
    ("spark.sql.parquet.int96RebaseModeInRead", "CORRECTED"),
    ("spark.sql.legacy.allowCreatingManagedTableUsingNonemptyLocation", "true"),
)


def pytest_configure(config):
    config.addinivalue_line("markers", "spark: needs the session-scoped local SparkSession")
    config.addinivalue_line("markers", "integration: chains several modules over small sample frames")
    config.addinivalue_line("markers", "slow: takes more than ~30 seconds locally")


def pytest_collection_modifyitems(config, items):
    if os.environ.get("SA_SKIP_SPARK_TESTS") != "1":
        return
    skip_spark = pytest.mark.skip(reason="SA_SKIP_SPARK_TESTS=1")
    for item in items:
        if "spark" in item.keywords or "spark" in getattr(item, "fixturenames", ()):
            item.add_marker(skip_spark)


# ---------------------------------------------------------------------------------------------
# locations
# ---------------------------------------------------------------------------------------------
@pytest.fixture(scope="session")
def repo_root():
    import pathlib
    return pathlib.Path(REPO_ROOT)


@pytest.fixture(scope="session")
def config_dir(repo_root):
    return repo_root / "config"


@pytest.fixture(scope="session")
def sql_root(repo_root):
    return repo_root / "sql"


@pytest.fixture(scope="session")
def sample_data_dir(repo_root):
    return repo_root / "hdfs_download"


@pytest.fixture
def run_date():
    return STANDARD_RUN_DATE


# ---------------------------------------------------------------------------------------------
# configuration
# ---------------------------------------------------------------------------------------------
@pytest.fixture
def job_config(config_dir, monkeypatch):
    """dev configuration that cannot reach HDFS, Hive, Impala, SMTP or Graphite."""
    for name in list(os.environ):
        if name.startswith("SA_CONF__"):
            monkeypatch.delenv(name, raising=False)
    from store_analytics.common.config_loader import load_config
    return load_config("dev", config_dir=str(config_dir), overrides=dict(JOB_CONFIG_OVERRIDES))


# ---------------------------------------------------------------------------------------------
# Spark
# ---------------------------------------------------------------------------------------------
def _java_available():
    java_home = os.environ.get("JAVA_HOME")
    if java_home and os.path.isfile(os.path.join(java_home, "bin", "java")):
        return True
    return shutil.which("java") is not None


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    """Local SparkSession emulating the CDH Spark 2.4 semantics (see module docstring)."""
    if os.environ.get("SA_SKIP_SPARK_TESTS") == "1":
        pytest.skip("SA_SKIP_SPARK_TESTS=1")
    try:
        from pyspark.sql import SparkSession
    except ImportError:
        pytest.skip("pyspark is not installed")
    if not _java_available():
        pytest.skip("no Java runtime available for pyspark")
    os.environ.pop("ARROW_PRE_0_15_IPC_FORMAT", None)
    os.environ["PYTHONPATH"] = _WORKER_PYTHONPATH

    warehouse = tmp_path_factory.mktemp("spark-warehouse")
    local_dir = tmp_path_factory.mktemp("spark-local")
    builder = SparkSession.builder.master("local[2]").appName("store-analytics-tests")
    builder = builder.config("spark.sql.warehouse.dir", str(warehouse)).config("spark.local.dir", str(local_dir))
    for key, value in SPARK_BUILDER_CONF:
        builder = builder.config(key, value)
    try:
        session = builder.getOrCreate()
    except Exception as exc:  # pylint: disable=broad-except
        pytest.skip("could not start a local SparkSession: %s" % exc)

    for key, value in SPARK_LEGACY_RUNTIME_CONF:
        try:
            session.conf.set(key, value)
        except Exception:  # pylint: disable=broad-except
            continue
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


# ---------------------------------------------------------------------------------------------
# external systems
# ---------------------------------------------------------------------------------------------
@pytest.fixture
def fake_hdfs(tmp_path, monkeypatch):
    """In-memory/tmp-dir HDFS; every hdfs_utils helper goes through it."""
    fakes = pytest.importorskip("sa_testkit.fakes")
    hdfs_utils = pytest.importorskip("store_analytics.common.hdfs_utils")
    fake = fakes.FakeHdfs(tmp_path)
    handler = getattr(fake, "run_hdfs_command", None)
    if handler is None:
        if not callable(fake):
            raise TypeError("FakeHdfs must provide run_hdfs_command() or be callable")
        handler = fake
    monkeypatch.setattr(hdfs_utils, "run_hdfs_command", handler)
    return fake


@pytest.fixture
def no_subprocess(monkeypatch):
    """Fail loudly if code under test shells out; returns the list of attempted calls."""
    attempts = []

    def blocked(name):
        def _raise(*args, **kwargs):
            attempts.append((name, args, kwargs))
            preview = args[0] if args else kwargs.get("args")
            raise AssertionError("unexpected %s call in a unit test: %r" % (name, preview))
        return _raise

    for name in ("run", "call", "check_call", "check_output", "Popen"):
        monkeypatch.setattr(subprocess, name, blocked("subprocess." + name))
    monkeypatch.setattr(os, "system", blocked("os.system"))
    return attempts
