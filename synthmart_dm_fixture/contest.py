# Shared pytest fixtures.
# NOTE(2024-03): moved here from tests/ during the src/ layout change.
import os
import sys

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "src"))


@pytest.fixture(scope="session")
def spark():
    from pyspark.sql import SparkSession

    # local session, no Hive metastore; tests create their own temp data
    session = (
        SparkSession.builder.master("local[2]")
        .appName("synthmart-tests")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    yield session
    session.stop()


@pytest.fixture
def run_date():
    return "2025-07-27"


@pytest.fixture
def period():
    return "202507"


@pytest.fixture
def sample_customers(spark):
    rows = [
        ("C0000001", "RET", "B001", 34, 120),
        ("C0000002", "SBB", "B002", 51, 48),
        ("C0000003", "CMB", "B001", 45, 200),
        ("C0000004", "WLT", "B003", 63, 15),
    ]
    return spark.createDataFrame(rows, ["cust_id", "segment_cd", "branch_id", "age_yrs", "tenure_months"])


@pytest.fixture(autouse=True)
def dry_run_env(monkeypatch):
    # never let a test reach a real system
    monkeypatch.setenv("DRY_RUN", "1")
    monkeypatch.setenv("SQL_ENVIRONMENT", "dev")
