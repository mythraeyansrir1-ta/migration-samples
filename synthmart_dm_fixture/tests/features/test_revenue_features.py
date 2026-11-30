import pytest

pytest.importorskip("pyspark")

from synthmart.features import revenue_features as rev


@pytest.fixture
def hist(spark):
    rows = []
    for i, p in enumerate(["202501", "202502", "202503", "202504"]):
        rows.append(("C1", p, 10.0 * (i + 1), 1.0, 10.0 * (i + 1) + 1.0))
    rows.append(("C2", "202504", 0.0, 0.0, 0.0))
    return spark.createDataFrame(rows, ["cust_id", "period", "nii_amt", "fee_amt", "total_rev"])


def test_window_sums(hist):
    out = rev.window_sums(hist).where("cust_id = 'C1' AND period = '202504'").first()
    # nii 20 + 30 + 40 over the last 3 months
    assert out["nii_3m"] == 90.0
    assert out["fee_3m"] == 3.0
    assert out["total_rev_12m"] == 104.0
    assert out["months_with_rev"] == 4


def test_window_sums_zero_months(hist):
    out = rev.window_sums(hist).where("cust_id = 'C2'").first()
    assert out["months_with_rev"] == 0


def test_value_tier_expr(spark):
    th = {"COMM": {"p50": 100.0, "p80": 200.0, "p95": 500.0, "p99": 1000.0}}
    df = spark.createDataFrame(
        [("COMM", 50.0), ("COMM", 150.0), ("COMM", 250.0), ("COMM", 600.0), ("COMM", 5000.0), ("CONS", 9e9)],
        ["rank_grp", "total_rev_12m"])
    tiers = [r["tier"] for r in df.select(rev.value_tier_expr(th).alias("tier")).take(10)]
    assert tiers == ["T0", "T1", "T2", "T3", "T4", "T0"]


def test_value_tier_expr_empty_thresholds(spark):
    df = spark.createDataFrame([("X", 1.0)], ["rank_grp", "total_rev_12m"])
    assert df.select(rev.value_tier_expr({}).alias("t")).first()["t"] == "T0"


def test_constants():
    assert "SUSP" in rev.EXCLUDE_FAMILIES
    assert rev.NEG_REV_FLOOR < 0
    assert rev.REV_WINDOW_SHORT == 3 and rev.REV_WINDOW_LONG == 12


def test_write_tiers_csv(tmp_path):
    th = {"COMM": {"p50": 1.0, "p80": 2.0}}
    path = rev.write_tiers_csv(th, "202507", out_dir=str(tmp_path / "fin"))
    assert path.endswith("revenue_tiers_202507.csv")
    lines = open(path).read().splitlines()
    assert lines[0] == "rank_grp,p50,p80,p95,p99"
    assert lines[1] == "COMM,1.0,2.0,None,None"


def test_negative_revenue_customers(spark):
    rows = [("C1", p, -1.0) for p in ["202501", "202502", "202503"]] + [("C2", "202501", -5.0), ("C2", "202502", 3.0)]
    df = spark.createDataFrame(rows, ["cust_id", "period", "total_rev"])
    out = rev.negative_revenue_customers(df)
    assert [r["cust_id"] for r in out.take(5)] == ["C1"]
    assert out.first()["neg_months"] == 3


def test_concentration_one_big_customer(spark):
    rows = [("BIG", 1000.0)] + [("C%d" % i, 1.0) for i in range(9)]
    df = spark.createDataFrame(rows, ["cust_id", "total_rev_12m"])
    res = rev.concentration(df)
    assert res["top1_share"] == round(1000 / 1009.0, 4)
    assert res["top10_share"] == round(1000 / 1009.0, 4)


def test_concentration_ties_quirk(spark):
    # equal revenue: percent_rank is 0 for everyone, so all of it lands in decile 1 and the
    # "gini" comes out at 0.9 instead of 0. Known, only used for the monthly pack.
    df = spark.createDataFrame([("C%d" % i, 100.0) for i in range(10)], ["cust_id", "total_rev_12m"])
    res = rev.concentration(df)
    assert res["gini"] == pytest.approx(0.9)
    assert res["top1_share"] == 1.0


def test_concentration_zero_revenue(spark):
    df = spark.createDataFrame([("C1", 0.0)], ["cust_id", "total_rev_12m"])
    assert rev.concentration(df) == {"top1_share": 0.0, "top10_share": 0.0, "gini": 0.0}


def test_revenue_trend_slope(spark):
    rows = [("C1", "2025%02d" % m, float(m)) for m in range(1, 7)]
    df = spark.createDataFrame(rows, ["cust_id", "period", "total_rev"])
    last = rev.revenue_trend(df).orderBy("period", ascending=False).first()
    assert last["total_rev_slope"] == pytest.approx(1.0)
