"""Shared fixtures. Spark tests skip cleanly when pyspark or a JVM is missing."""

import os
import shutil
import sys

import pytest

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
SRC = os.path.join(REPO_ROOT, "src")
if SRC not in sys.path:
    sys.path.insert(0, SRC)


@pytest.fixture(scope="session")
def repo_root():
    return REPO_ROOT


@pytest.fixture(scope="session")
def fixture_lines():
    with open(os.path.join(REPO_ROOT, "tests", "fixtures", "txn_events_sample.psv")) as fh:
        return fh.read().splitlines()


@pytest.fixture(scope="session")
def spark():
    pytest.importorskip("pyspark")
    if not (os.environ.get("JAVA_HOME") or shutil.which("java")):
        pytest.skip("no JVM available")
    from pyspark.sql import SparkSession

    os.environ["PYTHONPATH"] = SRC + os.pathsep + os.environ.get("PYTHONPATH", "")
    session = (SparkSession.builder.master("local[1]").appName("minimart-tests")
               .config("spark.sql.shuffle.partitions", "1").config("spark.ui.enabled", "false")
               .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    yield session
    session.stop()
