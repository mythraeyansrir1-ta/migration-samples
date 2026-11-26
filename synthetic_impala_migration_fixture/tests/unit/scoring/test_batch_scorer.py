import pytest

pytest.importorskip("pyspark")

from synthmart.common import table_names as tn  # noqa: E402
from synthmart.common.catalog_columns import column_names  # noqa: E402
from synthmart.scoring import batch_scorer  # noqa: E402
from synthmart.scoring.score_writer import out_of_range, prepare_scores  # noqa: E402


def test_contract_and_probability():
    assert batch_scorer.INPUTS == [tn.FEAT_VW_LATEST_FEATURES]
    assert batch_scorer.OUTPUTS == [tn.FEAT_MODEL_SCORES]
    assert batch_scorer.positive_probability([0.8, 0.2]) == 0.2
    assert batch_scorer.positive_probability(None) is None
    assert out_of_range([0.1, 1.2, None]) == [1.2, None]


def test_prepare_scores_layout(spark, run_date):
    df = spark.createDataFrame([(1, 0.03), (2, 0.5)], "customer_sk BIGINT, score DOUBLE")
    out = prepare_scores(df, "risk_pd", "v20240331", run_date)
    assert out.columns == column_names(tn.FEAT_MODEL_SCORES)
    bands = {r.customer_sk: r.score_band for r in out.collect()}
    assert bands == {1: "A", 2: "E"}
