import pytest

pytest.importorskip("pyspark")

import pyspark.sql.functions as F

from synthmart.features import credit_features as cf


@pytest.mark.parametrize(
    "period,expected",
    [
        ("202507", ("2025-07-01", "2025-07-31")),
        ("202502", ("2025-02-01", "2025-02-28")),
        ("202402", ("2024-02-01", "2024-02-29")),
        ("202412", ("2024-12-01", "2024-12-31")),
    ],
)
def test_month_bounds(period, expected):
    assert cf.month_bounds(period) == expected


@pytest.mark.parametrize(
    "score,band",
    [
        (None, "NO_SCORE"),
        (300, "POOR"),
        (579, "POOR"),
        (580, "FAIR"),
        (669, "FAIR"),
        (670, "GOOD"),
        (740, "VERY_GOOD"),
        (799, "VERY_GOOD"),
        (800, "EXCEPTIONAL"),
        (850, "EXCEPTIONAL"),
    ],
)
def test_score_band(score, band):
    assert cf.score_band(score) == band


def test_score_band_expr_matches_python(spark):
    scores = [None, 300, 579, 580, 669, 670, 739, 740, 799, 800, 850]
    df = spark.createDataFrame([(s,) for s in scores], "bureau_score int")
    rows = df.withColumn("band", cf.score_band_expr()).collect()
    for r in rows:
        assert r["band"] == cf.score_band(r["bureau_score"]), r


def test_dpd_bucket_expr(spark):
    df = spark.createDataFrame([(None,), (0,), (15,), (30,), (75,), (119,), (200,)], "dpd_max int")
    got = [r["b"] for r in df.select(cf.dpd_bucket_expr().alias("b")).take(10)]
    assert got == ["CURRENT", "CURRENT", "DPD_0_30", "DPD_30_60", "DPD_60_90", "DPD_90_120", "DPD_120_PLUS"]


def test_blend_utilization(spark):
    df = spark.createDataFrame([("C1", 0.5, 0.9), ("C2", None, 0.4), ("C3", None, None)],
                               "cust_id string, card_util_pct double, bureau_util_pct double")
    out = {r["cust_id"]: r["utilization_pct"] for r in cf.blend_utilization(df).take(5)}
    assert out["C1"] == pytest.approx(0.5)
    assert out["C2"] == pytest.approx(0.4)
    assert out["C3"] is None


def test_output_cols_start_with_key():
    assert cf.OUTPUT_COLS[0] == "cust_id"
    assert cf.TARGET_TABLE.endswith("ftr_credit_monthly")
    assert cf.AREA == "CREDIT"


def test_parse_args_defaults():
    a = cf.parse_args([])
    assert a.period is None
    assert a.all_dates is False
    assert cf.parse_args(["--run-date", "2025-06-29"]).run_date == "2025-06-29"


def test_bureau_quality(spark):
    import datetime
    b = spark.createDataFrame(
        [("C1", 700, datetime.date(2025, 7, 1)), ("C2", None, datetime.date(2025, 7, 2)), ("C3", 50, None)],
        "cust_id string, bureau_score int, score_dt date")
    q = cf.bureau_quality(b)
    assert q["n"] == 3
    assert q["null_score"] == 1
    assert q["test_score"] == 1
    assert q["max_score_dt"] == datetime.date(2025, 7, 2)


def test_credit_deltas_new_to_credit(spark):
    cols = "cust_id string, bureau_score int, utilization_pct double, loan_bal double, card_bal double"
    curr = spark.createDataFrame([("C1", 700, 0.5, 100.0, 50.0), ("C2", 650, 0.2, 10.0, 0.0)], cols)
    prior = spark.createDataFrame([("C1", 680, 0.4, 150.0, 50.0)], cols)
    d = {r["cust_id"]: r for r in cf.credit_deltas(curr, prior).take(5)}
    assert d["C1"]["bureau_score_chg"] == 20
    assert d["C1"]["loan_bal_chg"] == -50.0
    assert d["C1"]["new_to_credit"] == 0
    assert d["C2"]["new_to_credit"] == 1
    assert d["C2"]["loan_bal_chg"] == 10.0


# ------------------------------------------------------------
@pytest.fixture
def scored(spark):
    rows = [("C1", "COMM", 810, 0.9), ("C2", "COMM", 600, 0.2), ("C3", "CONS", 700, 0.85), ("C4", "CONS", None, None)]
    return spark.createDataFrame(rows, "cust_id string, segment_cd string, bureau_score int, utilization_pct double")


def test_band_mix_shares(scored):
    mix = {(r["segment_cd"], r["score_band"]): r["band_share"] for r in cf.band_mix(scored).take(20)}
    assert mix[("COMM", "EXCEPTIONAL")] == 0.5
    assert mix[("COMM", "FAIR")] == 0.5
    assert mix[("CONS", "NO_SCORE")] == 0.5


def test_old_dpd_flags(spark):
    df = spark.createDataFrame([("C1", 0), ("C2", 45), ("C3", 95)], "cust_id string, dpd_max int")
    out = {r["cust_id"]: (r["dpd30"], r["dpd60"], r["dpd90"]) for r in cf._old_dpd_flags(df).take(5)}
    assert out == {"C1": (0, 0, 0), "C2": (1, 0, 0), "C3": (1, 1, 1)}


def test_bureau_inquiry_flags(spark):
    df = spark.createDataFrame([("C1", 3, 0), ("C2", 1, 2)], "cust_id string, inquiries_6m int, delinquency_cnt int")
    out = {r["cust_id"]: (r["inq_flag"], r["delinq_flag"]) for r in cf._bureau_inquiry_flags(df).take(5)}
    assert out == {"C1": (1, 0), "C2": (0, 1)}


def test_high_util_report_prints(scored, capsys):
    cf.high_util_report(scored)
    out = capsys.readouterr().out
    assert "COMM" in out and "CONS" in out


def test_check_columns_reports_missing(scored, capsys):
    cf.check_columns(scored)
    out = capsys.readouterr().out
    assert "missing column loan_bal" in out
    assert "missing column bureau_score" not in out


def test_credit_families_and_defaults():
    assert cf.CREDIT_FAMILIES == ("LOAN", "MORT", "CARD")
    assert cf.DEFAULT_CARD_LIMIT > 0
    assert cf.BUREAU_LOOKBACK_DAYS >= 90
