import pytest

pytest.importorskip("pyspark")

import pyspark.sql.functions as F

from synthmart.features import deposit_features as dep


@pytest.fixture
def monthly_bal(spark):
    rows = [
        ("C1", "202507", "DDA", 1000.0),
        ("C1", "202507", "SAV", 500.0),
        ("C1", "202507", "LOAN", 9999.0),   # not a deposit family, dropped by the pivot
        ("C2", "202507", "CD", 2500.0),
    ]
    return spark.createDataFrame(rows, ["cust_id", "period", "product_family", "avg_bal"])


def test_pivot_families_columns(monthly_bal):
    piv = dep.pivot_families(monthly_bal)
    assert set(piv.columns) == {"cust_id", "period", "dda_avg_bal", "sav_avg_bal", "cd_avg_bal"}


def test_pivot_families_missing_family_filled(spark):
    # CD missing for the whole month (202503). pivot() is given the value list, so the column
    # is always there (null) and the lit(0) fallback never fires - total_deposit_balance coalesces
    bal = spark.createDataFrame([("C1", "202503", "DDA", 10.0)], ["cust_id", "period", "product_family", "avg_bal"])
    piv = dep.pivot_families(bal)
    r = piv.first()
    assert r["cd_avg_bal"] is None
    assert r["dda_avg_bal"] == 10.0
    assert dep.total_deposit_balance(piv).first()["total_dep_bal"] == 10.0


def test_total_deposit_balance(monthly_bal):
    tot = dep.total_deposit_balance(dep.pivot_families(monthly_bal))
    pdf = tot.select("cust_id", "total_dep_bal").toPandas().set_index("cust_id")
    assert pdf.loc["C1", "total_dep_bal"] == 1500.0
    assert pdf.loc["C2", "total_dep_bal"] == 2500.0


def test_three_month_trend(spark):
    rows = [("C1", p, v) for p, v in [("202504", 1000.0), ("202505", 900.0), ("202506", 800.0), ("202507", 500.0)]]
    piv = spark.createDataFrame(rows, ["cust_id", "period", "total_dep_bal"])
    out = dep.three_month_trend(piv).orderBy("period").take(4)
    assert out[0]["bal_trend_3m"] is None
    assert out[3]["bal_trend_3m"] == pytest.approx(-0.5)
    assert out[3]["bal_avg_3m"] == pytest.approx((900 + 800 + 500) / 3.0)


def test_flow_ratio(spark):
    df = spark.createDataFrame([("C1", 1000.0, 300.0, 100.0), ("C2", 0.0, 10.0, 0.0)],
                               ["cust_id", "total_dep_bal", "deposit_amt", "withdrawal_amt"])
    out = {r["cust_id"]: r["net_flow_ratio"] for r in dep.flow_ratio(df).take(2)}
    assert out["C1"] == pytest.approx(0.2)
    assert out["C2"] is None


@pytest.mark.parametrize(
    "bal,tier",
    [(None, "T0_ZERO"), (-5.0, "T0_ZERO"), (999.0, "T1_LT1K"), (1000.0, "T2_LT10K"),
     (99999.0, "T3_LT100K"), (500000.0, "T4_LT1M"), (2e6, "T5_1M_PLUS")],
)
def test_balance_tier(spark, bal, tier):
    df = spark.createDataFrame([(bal,)], "total_dep_bal double")
    assert df.select(dep.balance_tier().alias("t")).first()["t"] == tier


def test_declining_customers(spark):
    df = spark.createDataFrame([("C1", 100.0, 200.0, -0.5), ("C2", 100.0, 110.0, -0.09)],
                               ["cust_id", "total_dep_bal", "bal_3m_ago", "bal_trend_3m"])
    out = dep.declining_customers(df)
    assert out.count() == 1
    assert out.first()["cust_id"] == "C1"


def test_family_remap():
    assert dep.FAMILY_REMAP["CHK"] == "DDA"
    assert dep.KEEP[0] == "cust_id"


def test_outlier_caps_skips_missing_column(spark):
    df = spark.createDataFrame([(float(i),) for i in range(100)], "x double")
    out = dep.outlier_caps(df, ["x", "not_there"], pct=0.5)
    assert out.agg(F.max("x")).first()[0] <= 50.0


def test_family_mix_shares(spark):
    df = spark.createDataFrame([("C1", 50.0, 30.0, 20.0, 100.0), ("C2", 0.0, 0.0, 0.0, 0.0)],
                               ["cust_id", "dda_avg_bal", "sav_avg_bal", "cd_avg_bal", "total_dep_bal"])
    out = {r["cust_id"]: r for r in dep.family_mix(df).take(5)}
    assert (out["C1"]["dda_share"], out["C1"]["sav_share"], out["C1"]["cd_share"]) == (0.5, 0.3, 0.2)
    assert out["C2"]["dda_share"] == 0.0


def test_mix_drift(spark):
    curr = spark.createDataFrame([(0.6, 0.3, 0.1)], ["dda_share", "sav_share", "cd_share"])
    prior = spark.createDataFrame([(0.5, 0.3, 0.2)], ["dda_share", "sav_share", "cd_share"])
    assert dep.mix_drift(curr, prior) == {"DDA": 0.1, "SAV": 0.0, "CD": -0.1}


def test_tier_migration(spark):
    curr = spark.createDataFrame([("C1", 5000.0), ("C2", 50.0)], ["cust_id", "total_dep_bal"])
    prior = spark.createDataFrame([("C1", 500.0), ("C3", 5.0)], ["cust_id", "total_dep_bal"])
    m = {r["tier_prev"]: r for r in dep.tier_migration(curr, prior).take(10)}
    assert m["T1_LT1K"]["T2_LT10K"] == 1          # C1 moved up
    assert m["NEW"]["T1_LT1K"] == 1               # C2 is new
    assert m["T1_LT1K"]["GONE"] == 1              # C3 closed out
