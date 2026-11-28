"""Tests for store_analytics.scoring.pandas_udf_scoring (pure pandas path + Spark UDF wiring)."""
import math

import pytest

from store_analytics.scoring import pandas_udf_scoring as pus
from store_analytics.scoring.model_loader import LinearScoringModel, TreeEnsembleModel

FEATURES = ["recency_days", "frequency_90d"]


def model():
    return TreeEnsembleModel.from_dict({
        "base_score": -1.5, "learning_rate": 0.1, "features": FEATURES,
        "trees": [{"feature": 0, "threshold": 30.0, "gain": 5.0, "value": 0.0,
                   "left": {"value": -1.0},
                   "right": {"feature": 1, "threshold": 2.0, "gain": 1.0, "value": 1.0,
                             "left": {"value": 2.0}, "right": {"value": 0.5}}}]})


def expected_margin(recency, frequency):
    if recency is not None and recency < 30:
        return -1.5 - 0.1
    if frequency is not None and frequency < 2:
        return -1.5 + 0.2
    return -1.5 + 0.05


def test_score_pandas_matches_row_scoring():
    import pandas as pd
    pdf = pd.DataFrame({"customer_sk": [1, 2, 3, 4], "recency_days": [5.0, 90.0, 90.0, float("nan")],
                        "frequency_90d": [4.0, 1.0, 6.0, None]})
    out = pus.score_pandas(pdf, model(), FEATURES, calibration={"method": "platt", "a": -1.0, "b": 0.0},
                           n_drivers=1)
    assert out["margin"].tolist() == pytest.approx([expected_margin(5, 4), expected_margin(90, 1),
                                                    expected_margin(90, 6), expected_margin(None, None)])
    assert out["score"].iloc[0] == pytest.approx(1 / (1 + math.exp(out["margin"].iloc[0] * -1.0)))
    assert out["top_drivers"].iloc[0][0][0] == "recency_days"
    assert "margin" not in pdf.columns


def test_rows_from_pandas_and_batches():
    import pandas as pd
    rows = pus.rows_from_pandas(pd.DataFrame({"a": [1, None], "b": ["x", 2.5]}), ["a", "b"])
    assert rows == [[1.0, None], [None, 2.5]]
    assert list(pus.batches(range(5), 2)) == [[0, 1], [2, 3], [4]]
    with pytest.raises(ValueError):
        list(pus.batches([1], 0))
    assert pus.arrow_enabled(None) is True


@pytest.fixture
def features_df(spark):
    from sa_testkit.spark_helpers import create_df
    return create_df(spark, [
        {"customer_sk": 1, "recency_days": 5.0, "frequency_90d": 4.0},
        {"customer_sk": 2, "recency_days": 90.0, "frequency_90d": 1.0},
        {"customer_sk": 3, "recency_days": None, "frequency_90d": None},
    ], "customer_sk BIGINT, recency_days DOUBLE, frequency_90d DOUBLE")


def _margins(frame, column="margin"):
    return dict((r["customer_sk"], r[column]) for r in frame.collect())


def test_scalar_pandas_udf_and_row_udf_agree(spark, job_config, features_df):
    try:
        with_arrow, _ = pus.add_margin_column(features_df, model(), FEATURES, config=job_config, spark=spark)
        arrow = _margins(with_arrow)
    except Exception as exc:  # pylint: disable=broad-except
        pytest.skip("scalar pandas UDFs unavailable in this pyspark: %s" % exc)
    no_arrow_config = job_config.with_overrides({"scoring.use_arrow": False})
    row_based, _ = pus.add_margin_column(features_df, model(), FEATURES, config=no_arrow_config, spark=spark)
    rows = _margins(row_based)
    assert arrow == pytest.approx(rows)
    assert rows[1] == pytest.approx(expected_margin(5, 4))
    assert rows[3] == pytest.approx(expected_margin(None, None))


def test_drivers_and_rdd_fallback(spark, features_df):
    scored = pus.add_drivers_column(features_df, model(), FEATURES, 2, spark=spark)
    drivers = dict((r["customer_sk"], r["top_drivers"]) for r in scored.collect())
    assert drivers[1][0]["feature"] == "recency_days"
    assert drivers[1][0]["contribution"] == pytest.approx(-0.1)
    none = pus.add_drivers_column(features_df, model(), FEATURES, 0, spark=spark)
    assert none.where("top_drivers IS NOT NULL").count() == 0
    rdd_scored = pus.score_with_rdd(features_df, model(), FEATURES, ["customer_sk"], spark=spark)
    assert rdd_scored.columns == ["customer_sk", "margin"]
    assert _margins(rdd_scored)[2] == pytest.approx(expected_margin(90, 1))


def test_class_probability_udf(spark, features_df):
    linear = LinearScoringModel.from_dict({"features": FEATURES, "intercepts": {"A": 0.0, "B": 1.0},
                                           "coefficients": {"A": [0.01, 0.0], "B": [0.0, -0.5]}})
    from pyspark.sql import functions as F
    udf = pus.make_class_probability_udf(spark.sparkContext.broadcast(linear))
    rows = dict((r["customer_sk"], r["p"]) for r in features_df.withColumn("p", udf(*[F.col(c) for c in FEATURES]))
                .collect())
    assert rows[1]["A"] == pytest.approx(1 / (1 + math.exp(-0.05)))
    assert rows[3]["B"] == pytest.approx(1 / (1 + math.exp(-1.0)))
