# Small validation helpers from the run_* extracts. Grouped here because each one is a couple
# of lines; the bigger extracts have their own test files.
import pytest
pytest.importorskip("pyspark")
from synthmart.iq_pipelines import run_psi_csi as psi
from synthmart.iq_pipelines import run_credit_exposure as rce
from synthmart.iq_pipelines import run_customer_summary as rcs
from synthmart.iq_pipelines import run_channel_pref_consumer as rcc
from synthmart.iq_pipelines import run_insights_feed as rif
from synthmart.iq_pipelines import run_revenue_attribution as rra


def test_psi_bin_count_and_missing(spark):
    df = spark.createDataFrame(
        [("m", "a", 0.1, 0.2, 10), ("m", "b", None, None, 3), ("m", "c", 0.3, None, 4)],
        "model_nm string, feature_nm string, psi_val double, csi_val double, bin_cnt int")
    assert psi.bin_count_check(df) == 2
    assert psi.missing_psi(df) == 1


def test_psi_thresholds():
    assert psi.PSI_WATCH < psi.PSI_SHIFT


def test_credit_exposure_checks(spark):
    df = spark.createDataFrame(
        [("C1", "U1", 3e6, "LOW", "OVER 90"), ("C2", "U1", 100.0, "UNRATED", "LT 30"), ("C3", None, 5.0, "MED", "LT 30")],
        ["cust_id", "CBM", "total_exposure", "risk_band", "util_band"])
    assert rce.large_exposures(df) == 1
    assert rce.band_consistency(df) == 1
    assert rce.unrated_share(df) == pytest.approx(1 / 3.0)


def test_customer_summary_checks(spark):
    df = spark.createDataFrame([("C1", "COMM", 0.2), ("C2", "WLTH", 0.9), ("C3", "CONS", 1.4)],
                               ["cust_id", "segment_cd", "attrition_score"])
    assert rcs.segment_mix_check(df) == {"COMM": 1, "WLTH": 1, "CONS": 1}
    with pytest.raises(AssertionError):
        rcs.score_sanity(df)
    rcs.score_sanity(df.where("cust_id <> 'C3'"))
    assert rcs.min_rows_check(df, "IQ_SomethingSmall") == 3
    with pytest.raises(AssertionError):
        rcs.min_rows_check(df, "IQ_CustomerSummary")


def test_channel_pref_consumer(spark):
    df = spark.createDataFrame([("C1", "MOB", 0.6, "MOB"), ("C2", "WEB", 0.5, "BR"), ("C3", "BR", 0.4, None)],
                               ["cust_id", "pref_channel", "pref_prob", "fallback_channel"])
    rcc.null_and_range_checks(df)
    assert rcc.pref_vs_usage(df) == 0.5
    assert rcc.CHANNEL_NAMES["CALL"] == "CONTACT CENTER"


def test_insights_feed_helpers(spark):
    import datetime
    rows = [("C1", "CREDIT", "x" * 400, 2, datetime.date(2025, 7, 1)),
            ("C1", "SERVICE", "risk", 1, datetime.date(2025, 6, 1)),
            ("C2", "ALIEN", "??", 5, datetime.date(2025, 7, 1))]
    df = spark.createDataFrame(rows, ["cust_id", "insight_type", "insight_txt", "priority", "created_dt"])
    assert rif.unknown_types(df) == ["ALIEN"]
    assert rif.long_texts(df) == 1
    top = {r["cust_id"]: r["top_insight_type"] for r in rif.top_insight(df).take(5)}
    assert top["C1"] == "SERVICE"
    piv = rif.type_pivot(df).where("cust_id = 'C1'").first()
    assert piv["CREDIT"] == 1 and piv["BALANCE"] == 0


# ------------------------------------------------------------
# moved in from test_run_revenue_attribution.py
def test_renormalise(spark):
    rows = [("C1", "DDA", 0.3), ("C1", "CARD", 0.3), ("C2", "LOAN", 0.0)]
    df = spark.createDataFrame(rows, ["cust_id", "product_family", "attribution_pct"])
    out = {(r["cust_id"], r["product_family"]): r["attribution_pct"] for r in rra.renormalise(df).take(10)}
    assert out[("C1", "DDA")] == pytest.approx(0.5)
    assert out[("C1", "CARD")] == pytest.approx(0.5)
    assert out[("C2", "LOAN")] is None


def test_renormalise_adds_total(spark):
    df = spark.createDataFrame([("C1", "DDA", 0.25)], ["cust_id", "product_family", "attribution_pct"])
    r = rra.renormalise(df).first()
    assert r["pct_total"] == 0.25
    assert r["attribution_pct"] == 1.0


def test_tolerance():
    assert rra.TOLERANCE == 0.02
