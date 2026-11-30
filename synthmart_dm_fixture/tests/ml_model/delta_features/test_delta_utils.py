import pytest

pytest.importorskip("pyspark")

import pyspark.sql.functions as F

from synthmart.ml_model.delta_features import delta_utils as du


@pytest.fixture
def pairs(spark):
    rows = [
        ("C1", 150.0, 100.0),
        ("C2", 0.0, 100.0),
        ("C3", 100.0, 0.0),
        ("C4", 5000.0, 1.0),
        ("C5", None, 10.0),
        ("C6", -50.0, 1.0),
    ]
    return spark.createDataFrame(rows, "cust_id string, total_bal double, total_bal_prior double")


def test_pct_change(pairs):
    rows = pairs.select("cust_id", du.pct_change("total_bal", "total_bal_prior").alias("p")).collect()
    got = {r["cust_id"]: r["p"] for r in rows}
    assert got["C1"] == pytest.approx(0.5)
    assert got["C2"] == pytest.approx(-1.0)
    assert got["C3"] is None          # prior 0
    assert got["C4"] == 10.0          # capped
    assert got["C5"] is None
    assert got["C6"] == -10.0


def test_pct_change_custom_cap(pairs):
    r = pairs.where("cust_id = 'C4'").select(du.pct_change("total_bal", "total_bal_prior", cap=2.0).alias("p")).first()
    assert r["p"] == 2.0


def test_log_ratio(pairs):
    r = pairs.where("cust_id = 'C1'").select(du.log_ratio("total_bal", "total_bal_prior").alias("l")).first()
    assert r["l"] == pytest.approx(0.405465, rel=1e-5)
    r2 = pairs.where("cust_id = 'C2'").select(du.log_ratio("total_bal", "total_bal_prior").alias("l")).first()
    assert r2["l"] is None


def test_wide_to_long(spark):
    df = spark.createDataFrame([("C1", "202507", 1, 2.5)], "cust_id string, period string, a int, b double")
    out = du.wide_to_long(df, ["cust_id", "period"], ["a", "b"])
    assert out.columns == ["cust_id", "period", "feature_nm", "value"]
    vals = {r["feature_nm"]: r["value"] for r in out.take(5)}
    assert vals == {"a": 1.0, "b": 2.5}


def test_suffix_columns(spark):
    df = spark.createDataFrame([("C1", "202506", 1.0)], ["cust_id", "period", "total_bal"])
    assert du.suffix_columns(df, "_prior").columns == ["cust_id", "period", "total_bal_prior"]


def test_common_numeric_columns(spark):
    a = spark.createDataFrame([("C1", 1.0, "x", 2)], "cust_id string, x double, s string, only_a int")
    b = spark.createDataFrame([("C1", 1.0, "y")], "cust_id string, x double, s string")
    assert du.common_numeric_columns(a, b, ["x", "s", "only_a", "missing"]) == ["x"]


def test_clip_and_direction(spark):
    df = spark.createDataFrame([(-5.0,), (0.0,), (0.5,), (9.0,)], ["v"])
    out = df.select(du.clip_expr("v", -1.0, 1.0).alias("c"), du.direction("v").alias("d")).take(10)
    assert [r["c"] for r in out] == [-1.0, 0.0, 0.5, 1.0]
    assert [r["d"] for r in out] == [-1, 0, 1, 1]


def test_describe_delta(spark):
    df = spark.createDataFrame([("total_bal", 0.1), ("total_bal", 0.3), ("product_cnt", 0.0)],
                               ["feature_nm", "delta_pct"])
    out = {r["feature_nm"]: r for r in du.describe_delta(df).take(5)}
    assert out["total_bal"]["n"] == 2
    assert out["total_bal"]["mean"] == pytest.approx(0.2)
    assert out["product_cnt"]["max"] == 0.0
    assert F is not None
