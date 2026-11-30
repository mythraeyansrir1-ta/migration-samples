import os
import shutil
import pytest

pyspark = pytest.importorskip("pyspark")

from synthmart.eda import null_report


# quick tests for null_report, someone put them next to the module instead of tests/
@pytest.fixture(scope="module")
def spark():
    if shutil.which("java") is None and not os.environ.get("JAVA_HOME"):
        pytest.skip("no JVM on this box")
    from pyspark.sql import SparkSession
    s = SparkSession.builder.master("local[1]").appName("test_null_report").getOrCreate()
    yield s
    s.stop()


def test_null_counts(spark):
    df = spark.createDataFrame([("a", 1.0), (None, float("nan")), ("c", None)], ["k", "v"])
    out = null_report.null_counts(df)
    assert out["k"] == 1
    assert out["v"] == 2


def test_null_rates_empty(spark):
    df = spark.createDataFrame([], "k string, v double")
    assert null_report.null_rates(df) == {}


def test_null_rates(spark):
    df = spark.createDataFrame([("a",), ("b",), (None,), ("d",)], ["k"])
    r = null_report.null_rates(df)
    assert r["k"] == 0.25
