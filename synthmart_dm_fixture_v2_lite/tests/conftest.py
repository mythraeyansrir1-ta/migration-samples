"""Shared pytest fixtures. Run from the repo root: python -m pytest tests -q

The Spark tests use a tiny local session (no Hive, no YARN, no Kudu). They are skipped when pyspark or a JVM is
not available, so the pure python tests still run on a laptop.
"""
import os
import sys
import shutil
import tempfile

import pytest

sys.dont_write_bytecode = True

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SRC_DIR = os.path.join(REPO_ROOT, "src")
if SRC_DIR not in sys.path:
    sys.path.insert(0, SRC_DIR)

# nothing in the tests is allowed to reach out
os.environ.setdefault("DRY_RUN", "1")


@pytest.fixture(scope="session")
def repo_root():
    return REPO_ROOT


@pytest.fixture(scope="session")
def spark():
    pytest.importorskip("pyspark")
    if not (shutil.which("java") or os.environ.get("JAVA_HOME")):
        pytest.skip("no JVM")
    from pyspark.sql import SparkSession
    session = (SparkSession.builder.master("local[1]").appName("retention-tests")
               .config("spark.sql.shuffle.partitions", "1")
               .config("spark.ui.enabled", "false")
               .config("spark.sql.warehouse.dir", tempfile.mkdtemp(prefix="retention-wh-"))
               .getOrCreate())
    yield session
    session.stop()
