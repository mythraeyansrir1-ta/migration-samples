import pytest

pytest.importorskip("pyspark")

from synthmart.insights import deposit_trends as dt


@pytest.fixture
def balances(spark):
    rows = [
        ("C1", 10000.0, 4000.0),    # +150% -> UP
        ("C2", 5000.0, 10000.0),    # -50% -> SHARP_DOWN
        ("C3", 9000.0, 10000.0),    # -10% -> DOWN
        ("C4", 10200.0, 10000.0),   # +2% -> FLAT
        ("C5", 100.0, 9000.0),      # below MIN_BAL -> FLAT
        ("C6", 800.0, 0.0),         # no 90d balance -> pct null -> FLAT
    ]
    return spark.createDataFrame(rows, ["cust_id", "bal_now", "bal_90d"])


def test_classify(balances):
    flags = {r["cust_id"]: r["trend_flag"] for r in dt.classify(balances).collect()}
    assert flags == {"C1": "UP", "C2": "SHARP_DOWN", "C3": "DOWN", "C4": "FLAT", "C5": "FLAT", "C6": "FLAT"}


def test_pct_column(balances):
    r = dt.classify(balances).where("cust_id = 'C2'").first()
    assert r["pct_90d"] == pytest.approx(-0.5)


def test_sharp_share(balances, capsys):
    share = dt.sharp_share(dt.classify(balances))
    assert share == pytest.approx(1 / 6.0)
    assert "WARNING" in capsys.readouterr().out


def test_sharp_share_empty(balances):
    assert dt.sharp_share(dt.classify(balances).limit(0)) == 0.0


def test_thresholds_ordered():
    assert dt.SHARP_DROP_PCT < dt.DROP_PCT < 0 < dt.GROW_PCT


def test_no_rm_customers(spark):
    df = spark.createDataFrame([("C1", "U1"), ("C2", None), ("C3", None)], "cust_id string, a_user_id string")
    assert dt.no_rm_customers(df) == 2


def test_trend_summary_prints(balances, capsys):
    out = dt.classify(balances).withColumn("bal_change_90d", balances["bal_now"] - balances["bal_90d"])
    dt.trend_summary(out)
    printed = capsys.readouterr().out
    assert "SHARP_DOWN" in printed and "UP" in printed


def test_excluded_families():
    assert set(dt.EXCLUDED_FAMILIES) == {"CARD", "LOAN", "MORT"}
    assert dt.MIN_BAL > 0
