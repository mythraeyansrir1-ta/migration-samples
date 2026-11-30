import pytest

pytest.importorskip("pyspark")

from synthmart.features import feature_utils as fu


@pytest.fixture(scope="module")
def monthly(spark):
    rows = [
        ("C1", "202503", 100.0),
        ("C1", "202504", 200.0),
        ("C1", "202505", 0.0),
        ("C1", "202506", 300.0),
        ("C2", "202505", 50.0),
        ("C2", "202506", 75.0),
    ]
    df = spark.createDataFrame(rows, ["cust_id", "period", "bal"]).cache()
    yield df
    df.unpersist()


def _by(df, col):
    return {(r["cust_id"], r["period"]): r[col] for r in df.collect()}


def test_rolling_sum_3m(monthly):
    out = _by(fu.rolling_sum(monthly, "bal", 3), "bal_3m")
    assert out[("C1", "202505")] == 300.0
    assert out[("C1", "202506")] == 500.0
    assert out[("C2", "202506")] == 125.0


def test_rolling_avg_2m(monthly):
    out = fu.rolling_avg(monthly, "bal", 2)
    r = out.where("cust_id = 'C1' AND period = '202504'").first()
    assert r["bal_avg2m"] == 150.0


def test_lag_ratio(monthly):
    rows = fu.lag_ratio(monthly, "bal").where("cust_id = 'C1'").orderBy("period").collect()
    vals = [r["bal_chg1"] for r in rows]
    # first month has no prior, 202506 has a prior of 0 -> null
    assert vals[0] is None
    assert vals[1] == 1.0
    assert vals[2] == -1.0
    assert vals[3] is None


def test_slope_flat_and_rising(spark):
    df = spark.createDataFrame(
        [("A", "202501", 1.0), ("A", "202502", 2.0), ("A", "202503", 3.0),
         ("B", "202501", 5.0), ("B", "202502", 5.0), ("B", "202503", 5.0)],
        ["cust_id", "period", "v"])
    out = fu.slope_over_window(df, "v", 3).where("period = '202503'")
    slopes = {r["cust_id"]: r["v_slope"] for r in out.take(5)}
    assert slopes["A"] == pytest.approx(1.0)
    assert slopes["B"] == pytest.approx(0.0)
    assert "_sxx" not in out.columns


def test_dedup_latest(monthly):
    out = fu.dedup_latest(monthly, "cust_id", "period")
    latest = {r["cust_id"]: r["period"] for r in out.take(10)}
    assert latest == {"C1": "202506", "C2": "202506"}
    assert "_rn" not in out.columns


def test_union_all(monthly):
    a = monthly.where("cust_id = 'C1'")
    b = monthly.where("cust_id = 'C2'").select("bal", "period", "cust_id")
    assert fu.union_all([a, b]).count() == 6


def test_rolling_sum_window_one_is_identity(monthly):
    out = fu.rolling_sum(monthly, "bal", 1)
    r = out.where("cust_id = 'C1' AND period = '202504'").first()
    assert r["bal_1m"] == r["bal"]


def test_lag_ratio_two_months(monthly):
    out = fu.lag_ratio(monthly, "bal", lag=2)
    r = out.where("cust_id = 'C1' AND period = '202505'").first()
    # 0 vs 100 two months back -> -100%
    assert r["bal_chg2"] == -1.0
    assert "bal_chg2" in out.columns


def test_slope_negative(spark):
    df = spark.createDataFrame([("A", "202501", 9.0), ("A", "202502", 6.0), ("A", "202503", 3.0)],
                               ["cust_id", "period", "v"])
    r = fu.slope_over_window(df, "v", 3).where("period = '202503'").first()
    assert r["v_slope"] == pytest.approx(-3.0)


def test_slope_single_point_is_zero(spark):
    df = spark.createDataFrame([("A", "202501", 9.0)], ["cust_id", "period", "v"])
    assert fu.slope_over_window(df, "v", 3).first()["v_slope"] == 0.0


def test_custom_key_and_order(spark):
    df = spark.createDataFrame([("H1", 1, 2.0), ("H1", 2, 3.0)], ["household_id", "seq", "x"])
    out = fu.rolling_sum(df, "x", 2, key="household_id", order_col="seq")
    assert out.where("seq = 2").first()["x_2m"] == 5.0
