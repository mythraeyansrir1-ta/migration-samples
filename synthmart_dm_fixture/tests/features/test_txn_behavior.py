import math

import pytest

pytest.importorskip("pyspark")

from synthmart.features import txn_behavior as tb


def test_period_start():
    assert tb.period_start("202507") == "2025-07-01"


def test_entropy_uniform_is_one():
    assert tb.entropy_py([5, 5, 5, 5]) == pytest.approx(1.0)


def test_entropy_single_category():
    assert tb.entropy_py([10]) == 0.0
    assert tb.entropy_py([10, 0, 0]) == 0.0


def test_entropy_empty():
    assert tb.entropy_py([]) == 0.0
    assert tb.entropy_py([0, 0]) == 0.0


def test_entropy_two_to_one():
    h = -(2 / 3.0) * math.log(2 / 3.0) - (1 / 3.0) * math.log(1 / 3.0)
    assert tb.entropy_py([2, 1]) == pytest.approx(h / math.log(2))


def test_raw_card_name_derived_from_stage():
    # built by string replace from the stage db name, easy to break
    assert tb.RAW_CARD.endswith(".raw_card_txn")
    assert tb.RAW_CARD.split(".")[0] == "SYNTH_RAW"
    assert tb.CORE_ACCT.split(".")[1] == "core_account_dim"


def test_system_types():
    assert "FEE" in tb.SYSTEM_TXN_TYPES


def test_amount_buckets(spark):
    df = spark.createDataFrame([("C1", 5.0), ("C1", -50.0), ("C2", 500.0), ("C2", 5000.0), ("C3", 1e6)],
                               ["cust_id", "txn_amt"])
    got = {r["amt_bucket"]: r["count"] for r in tb.amount_buckets(df).take(10)}
    assert got == {"LT10": 1, "LT100": 1, "LT1K": 1, "LT10K": 1, "10K_PLUS": 1}


def test_weekday_profile(spark):
    import datetime
    rows = [("C1", datetime.datetime(2025, 7, 26, 10)),   # Saturday
            ("C1", datetime.datetime(2025, 7, 28, 10))]   # Monday
    df = spark.createDataFrame(rows, ["cust_id", "txn_ts"])
    r = tb.weekday_profile(df).first()
    assert r["n"] == 2
    assert r["weekend_share"] == 0.5


def test_amount_stats(spark):
    rows = [("T1", "C1", -20.0, "202505"), ("T2", "C1", 40.0, "202506"), ("T3", "C2", 5.0, "202506")]
    df = spark.createDataFrame(rows, ["txn_id", "cust_id", "txn_amt", "txn_month"])
    out = {r["cust_id"]: r for r in tb.amount_stats(df).take(5)}
    assert out["C1"]["avg_txn_amt"] == 30.0
    assert out["C1"]["max_txn_amt"] == 40.0
    assert out["C1"]["active_months"] == 2
    assert out["C2"]["txn_cnt_3m"] == 1


def test_channel_mix(spark):
    df = spark.createDataFrame([("C1", "MOB"), ("C1", "MOB"), ("C1", "BR")], ["cust_id", "channel_cd"])
    got = {r["channel_cd"]: r["count"] for r in tb.channel_mix(df).take(5)}
    assert got == {"MOB": 2, "BR": 1}


def test_sanity_rejects_bad_index(spark):
    ok = spark.createDataFrame([("C1", 3, 0.5)], ["cust_id", "txn_cnt_3m", "merchant_div_idx"])
    tb.sanity(ok)
    bad = spark.createDataFrame([("C1", 3, 1.5)], ["cust_id", "txn_cnt_3m", "merchant_div_idx"])
    with pytest.raises(AssertionError):
        tb.sanity(bad)
