"""Tests for store_analytics.scoring.score_postprocess."""
import math

import pytest

from store_analytics.common.exceptions import DataQualityError
from store_analytics.scoring import score_postprocess as post

BANDS = {"LOW": 0.0, "MEDIUM": 0.35, "HIGH": 0.6, "CRITICAL": 0.8}


def test_platt_matches_model_review_constants():
    # p = 1 / (1 + exp(a*f + b)) with a = -1.37, b = 0.42
    assert post.platt_calibrate(0.0, -1.37, 0.42) == pytest.approx(1 / (1 + math.exp(0.42)))
    assert post.platt_calibrate(2.0, -1.37, 0.42) == pytest.approx(1 / (1 + math.exp(-2.74 + 0.42)))
    assert post.platt_calibrate(None, -1.37, 0.42) is None
    assert post.platt_calibrate(1e6, -1.37, 0.42) == pytest.approx(1.0)
    assert post.platt_calibrate(-1e6, -1.37, 0.42) == pytest.approx(0.0)


@pytest.mark.parametrize("calibration, margin, expected", [
    ({"method": "platt", "a": -1.0, "b": 0.0}, 0.0, 0.5),
    (None, 0.0, 0.5),
    ({"method": "none"}, 0.7, 0.7),
    ({"method": "isotonic", "points": [[0.0, 0.0], [0.5, 0.2], [1.0, 1.0]]}, 0.0, 0.2),
])
def test_calibrate_methods(calibration, margin, expected):
    assert post.calibrate(margin, calibration) == pytest.approx(expected)


def test_unknown_calibration_and_piecewise_edges():
    with pytest.raises(ValueError):
        post.calibrate(0.1, {"method": "beta"})
    points = [[0.2, 0.1], [0.8, 0.9]]
    assert post.piecewise_calibrate(0.0, points) == 0.1
    assert post.piecewise_calibrate(1.0, points) == 0.9
    assert post.piecewise_calibrate(0.5, points) == pytest.approx(0.5)
    assert post.sigmoid(float("nan")) is None


def test_bands_and_high_risk_share():
    assert [post.assign_band(s, BANDS) for s in (0.1, 0.35, 0.59, 0.6, 0.95)] == \
        ["LOW", "MEDIUM", "MEDIUM", "HIGH", "CRITICAL"]
    assert post.assign_band(None, BANDS) is None
    assert post.ordered_bands(BANDS)[0] == ("LOW", 0.0)
    assert post.high_risk_share({"LOW": 70, "MEDIUM": 18, "HIGH": 9, "CRITICAL": 3, None: 5}) == 12.0
    assert post.high_risk_share({}) == 0.0
    with pytest.raises(ValueError):
        post.ordered_bands({})


def test_top_drivers_sorted_by_absolute_value():
    drivers = post.top_drivers(["a", "b", "c", "d"], [0.1, -0.5, 0.0, 0.3], n=2)
    assert drivers == [("b", -0.5), ("d", 0.3)]
    assert post.top_drivers(["a"], [0.2], n=0) == []


def test_rank_propensities_by_lift_or_probability():
    probs = {"GROCERY": 0.85, "TOYS": 0.21, "PHARMACY": None}
    base = {"GROCERY": 0.81, "TOYS": 0.07}
    by_lift = post.rank_propensities(probs, base)
    assert by_lift[0][0] == "TOYS" and by_lift[0][2] == pytest.approx(3.0)
    assert post.rank_propensities(probs, base, ranking="probability")[0][0] == "GROCERY"
    assert post.churn_score_details(0.5, None, 0.4) == {"margin": 0.5, "calibrated_probability": 0.4}


def test_sanity_checks():
    ok = {"rows": 100, "null_scores": 0, "mean": 0.2, "stddev": 0.1, "min": 0.01, "max": 0.9}
    assert post.check_score_sanity(ok, expected_rows=100) == []
    with pytest.raises(DataQualityError, match="no scores"):
        post.check_score_sanity(dict(ok, rows=0))
    with pytest.raises(DataQualityError, match="NULL"):
        post.check_score_sanity(dict(ok, null_scores=5), max_null_pct=0.5)
    with pytest.raises(DataQualityError, match="input customers"):
        post.check_score_sanity(ok, expected_rows=99)
    with pytest.raises(DataQualityError, match="same score"):
        post.check_score_sanity(dict(ok, stddev=0.0))
    assert post.check_score_sanity(dict(ok, max=3.2))[0].startswith("model scores outside")
    assert post.flatten_summary("churn", {"rows": 3, "bands": {"LOW": 2}}) == {"churn.rows": 3, "churn.bands.LOW": 2}


def test_spark_band_expression_summary_and_comparison(spark):
    from sa_testkit.spark_helpers import create_df
    champion = create_df(spark, [{"customer_sk": i, "score": s} for i, s in
                                 enumerate([0.05, 0.2, 0.36, 0.61, 0.85, None])], "customer_sk BIGINT, score DOUBLE")
    champion = champion.withColumn("score_band", post.band_expression("score", BANDS))
    assert [r["score_band"] for r in champion.orderBy("customer_sk").collect()] == \
        ["LOW", "LOW", "MEDIUM", "HIGH", "CRITICAL", None]
    summary = post.score_summary(champion)
    assert summary["rows"] == 6 and summary["null_scores"] == 1
    assert summary["bands"]["LOW"] == 2 and summary["max"] == 0.85
    assert summary["p50"] is not None
    challenger = champion.withColumn("score", champion["score"] + 0.01) \
        .withColumn("score_band", post.band_expression("score", BANDS))
    comparison = post.compare_scores(champion, challenger)
    assert comparison["paired_rows"] == 6
    assert comparison["mean_abs_diff"] == pytest.approx(0.01)
    assert comparison["pearson"] == pytest.approx(1.0)


def test_output_columns(spark):
    import datetime
    from sa_testkit.spark_helpers import create_df
    frame = create_df(spark, [{"customer_sk": 1, "loyalty_id": "L1", "score": 0.4, "score_band": "MEDIUM"}],
                      "customer_sk BIGINT, loyalty_id STRING, score DOUBLE, score_band STRING")
    with pytest.raises(DataQualityError):
        post.select_output(frame)
    from pyspark.sql import functions as F
    frame = frame.withColumn("score_details", F.create_map(F.lit("margin"), F.lit(0.1))) \
        .withColumn("top_drivers", F.array(F.struct(F.lit("recency_days").alias("feature"),
                                                    F.lit(0.2).alias("contribution"))))
    out = post.select_output(post.add_output_columns(frame, "churn_gbt", "4.2.0", "churn", True, "2024-01-15",
                                                     datetime.datetime(2024, 1, 16, 4, 0, 0)))
    row = out.collect()[0]
    assert out.columns == list(post.SCORE_OUTPUT_COLUMNS)
    assert (row["model_family"], row["score_dt"], row["is_champion"]) == ("churn", "2024-01-15", True)
