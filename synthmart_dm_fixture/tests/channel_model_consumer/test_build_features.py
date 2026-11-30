import pytest

pytest.importorskip("pyspark")

from synthmart.channel_model_consumer import build_features as bf


def test_month_window():
    assert bf.month_window("202507") == ("2025-07-01", "2025-08-01")
    assert bf.month_window("202512") == ("2025-12-01", "2026-01-01")


def test_out_cols():
    assert bf.OUT_COLS == ["cust_id"] + bf.COUNT_COLS + ["pref_channel", "period"]


def test_source_tables_qualified():
    for t in (bf.EVENTS_TBL, bf.USAGE_TBL, bf.TXN_TBL, bf.CUST_TBL):
        db, name = t.split(".")
        assert db.startswith("SYNTH_") and name


def test_pick_pref(spark):
    rows = [
        ("C1", 9, 1, 0, 0, 0),
        ("C2", 0, 0, 0, 4, 1),
        ("C3", 1, 0, 0, 0, 0),
        ("C4", 3, 3, 0, 0, 0),   # tie, MOB comes first in CHANNELS
    ]
    df = spark.createDataFrame(rows, ["cust_id"] + bf.COUNT_COLS)
    got = {r["cust_id"]: r["pref_channel"] for r in bf.pick_pref(df).take(10)}
    assert got == {"C1": "MOB", "C2": "BR", "C3": "UNK", "C4": "MOB"}


def test_inactive_share(spark):
    rows = [("C1", 0, 0, 0, 0, 0), ("C2", 1, 0, 0, 0, 0), ("C3", 5, 2, 0, 0, 1), ("C4", 0, 0, 3, 0, 0)]
    df = spark.createDataFrame(rows, ["cust_id"] + bf.COUNT_COLS)
    row = bf.inactive_share(df)
    assert row["zero"] == 0.25
    assert row["thin"] == 0.5


def test_age_profile_shares_sum_to_one(spark):
    rows = [("C1", 25, "MOB"), ("C2", 28, "WEB"), ("C3", 70, "BR"), ("C4", 72, "BR")]
    df = spark.createDataFrame(rows, ["cust_id", "age_yrs", "pref_channel"])
    out = bf.age_profile(df).take(10)
    lt30 = [r["share"] for r in out if r["age_band"] == "LT30"]
    assert sorted(lt30) == [0.5, 0.5]
    assert [r["share"] for r in out if r["age_band"] == "65_PLUS"] == [1.0]
