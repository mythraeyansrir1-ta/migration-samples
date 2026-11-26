import pytest

pytest.importorskip("pyspark")

from synthmart.common import table_names as tn  # noqa: E402
from synthmart.features.feature_registry import MODEL_FEATURES  # noqa: E402
from synthmart.scoring import broadcast_scorer as bs  # noqa: E402


def test_logistic_and_score_row():
    assert bs.logistic(0) == 0.5
    assert bs.logistic(1e6) == pytest.approx(1.0)
    coefs = {"bureau_score": -0.01, "max_dpd_90d": 0.1}
    low = bs.score_row({"bureau_score": 800, "max_dpd_90d": 0}, coefs, 4.0)
    high = bs.score_row({"bureau_score": 500, "max_dpd_90d": 60}, coefs, 4.0)
    assert low < high
    assert bs.OUTPUTS == [tn.FEAT_MODEL_SCORES]


def test_score_partition_with_broadcast(spark):
    model = {"coefficients": dict((f, 0.0) for f in MODEL_FEATURES), "intercept": 0.0}
    bc = spark.sparkContext.broadcast(model)
    df = spark.createDataFrame([(1, 700), (2, 600)], "customer_sk BIGINT, bureau_score INT")
    out = dict(df.rdd.mapPartitions(lambda rows: bs.score_partition(rows, bc)).collect())
    assert out == {1: 0.5, 2: 0.5}
