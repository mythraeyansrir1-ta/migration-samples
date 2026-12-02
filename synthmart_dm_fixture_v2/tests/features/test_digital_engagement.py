import datetime

import pytest

pytest.importorskip("pyspark")

import pyspark.sql.functions as F

from synthmart.features import digital_engagement as de
from synthmart.features import feature_config as cfg


def test_month_range():
    assert de.month_range("202507") == ("2025-07-01", "2025-08-01")
    assert de.month_range("202512") == ("2025-12-01", "2026-01-01")


def test_login_events_constant():
    assert "login" in de.LOGIN_EVENTS
    assert de.TABLE_NM.endswith("ftr_digital_engagement")


@pytest.fixture
def events(spark):
    d = datetime.date
    rows = [
        ("C1", d(2025, 7, 1), "MOB"),
        ("C1", d(2025, 7, 1), "WEB"),
        ("C1", d(2025, 7, 3), "MOB"),
        ("C2", d(2025, 7, 9), "WEB"),
    ]
    return spark.createDataFrame(rows, ["cust_id", "evt_dt", "channel_cd"])


def test_engagement(events):
    out = {r["cust_id"]: r for r in de.engagement(events).take(5)}
    assert out["C1"]["login_days"] == 2
    assert out["C1"]["login_cnt"] == 3
    assert out["C1"]["mobile_share"] == pytest.approx(2 / 3.0, rel=1e-5)
    assert out["C2"]["mob_cnt"] == 0


def test_band_expr(spark):
    days = [0, 1, 3, 4, 11, 12, 31, 45]
    df = spark.createDataFrame([(d,) for d in days], ["login_days"])
    df = df.withColumn("login_days", F.col("login_days").cast("int"))
    got = [r["band"] for r in df.select("login_days", de.band_expr().alias("band")).orderBy("login_days").take(20)]
    assert got == ["NONE", "LOW", "LOW", "MEDIUM", "MEDIUM", "HIGH", "HIGH", "UNK"]


def test_band_names_from_config():
    names = [b[2] for b in cfg.ENGAGEMENT_BANDS]
    assert names == ["NONE", "LOW", "MEDIUM", "HIGH"]


# def test_session_depth(spark):
#     # needs SYNTH_STAGE.stg_channel_events, moved to the integration suite
#     pass


@pytest.fixture
def final(spark):
    d = datetime.date
    rows = [("C1", 10, 0.9, d(2025, 7, 30)), ("C2", 0, 0.0, None), ("C3", 4, 0.5, d(2025, 7, 1))]
    return spark.createDataFrame(rows, "cust_id string, login_days int, mobile_share double, last_login_dt date")


def test_mobile_first(final):
    assert [r["cust_id"] for r in de.mobile_first(final).take(10)] == ["C1"]
    assert de.mobile_first(final, share=0.5).count() == 2


def test_days_since_login(final):
    out = {r["cust_id"]: r["days_since_login"] for r in de.days_since_login(final, "202507").take(10)}
    assert out == {"C1": 2, "C2": 999, "C3": 31}


def test_summary_line(final):
    txt = de.summary_line(final, "202507")
    assert txt.startswith("digital 202507 avg login days 4.67")


def test_device_mix(spark):
    rows = [("C1", "ios"), ("C1", "ios"), ("C1", "desktop"), ("C2", "desktop")]
    df = spark.createDataFrame(rows, ["cust_id", "device_type"])
    mix = {r["device_type"]: (round(r["avg_share"], 4), r["cust_cnt"]) for r in de.device_mix(df).take(10)}
    assert mix["ios"] == (round(2 / 3.0, 4), 1)
    assert mix["desktop"] == (round((1 / 3.0 + 1.0) / 2, 4), 2)
