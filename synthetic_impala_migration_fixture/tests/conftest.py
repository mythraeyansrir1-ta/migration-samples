"""Shared pytest fixtures.

Pure-Python tests run anywhere. Tests that need Spark request the ``spark``
fixture, which skips cleanly when pyspark or a JVM is not available. The
session is local[1] with no Hive metastore, so nothing touches a cluster.
"""

import os
import shutil
import sys

import pytest

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
SRC = os.path.join(REPO_ROOT, "src")
if SRC not in sys.path:
    sys.path.insert(0, SRC)

FIXTURES_DIR = os.path.join(REPO_ROOT, "tests", "fixtures")


@pytest.fixture(scope="session")
def repo_root():
    return REPO_ROOT


@pytest.fixture(scope="session")
def fixtures_dir():
    return FIXTURES_DIR


@pytest.fixture(scope="session")
def spark():
    pytest.importorskip("pyspark")
    if not (os.environ.get("JAVA_HOME") or shutil.which("java")):
        pytest.skip("no JVM available for a local Spark session")
    from pyspark.sql import SparkSession

    # Python workers are separate processes: give them the same import path.
    os.environ["PYTHONPATH"] = SRC + os.pathsep + os.environ.get("PYTHONPATH", "")
    session = (SparkSession.builder
               .master("local[1]")
               .appName("synthmart-unit-tests")
               .config("spark.sql.shuffle.partitions", "1")
               .config("spark.ui.enabled", "false")
               .config("spark.sql.session.timeZone", "UTC")
               .getOrCreate())
    yield session
    session.stop()


@pytest.fixture
def run_date():
    return "2024-03-31"
