"""Tests for store_analytics.scoring.legacy_mllib_scoring.LegacyMllibPropensityJob (RDD/MLlib path)."""
import math

import pytest

from store_analytics.common.constants import STATUS_FAILED, STATUS_SUCCESS
from store_analytics.common.table_registry import Tables
from store_analytics.scoring import legacy_mllib_scoring as legacy
from store_analytics.scoring.legacy_mllib_scoring import LegacyMllibPropensityJob
from store_analytics.scoring.model_loader import ModelBundle
from store_analytics.scoring.model_registry import ModelRegistry

FEATURES = ["recency_days", "frequency_365d", "monetary_365d", "avg_basket_value_365d", "tenure_days"]
SCALING = {"recency_days": (0, 365), "frequency_365d": (0, 150), "monetary_365d": (0, 25000),
           "avg_basket_value_365d": (0, 600), "tenure_days": (0, 7300)}
VIEW_DDL = ("customer_sk BIGINT, loyalty_id STRING, recency_days INT, frequency_365d INT, "
            "monetary_365d DECIMAL(18,2), avg_basket_value_365d DECIMAL(18,2), tenure_days INT, snapshot_dt STRING")


def test_min_max_scale_clips_and_fills():
    assert legacy.min_max_scale([730, 75, None, 300, -5], FEATURES, SCALING) == [1.0, 0.5, 0.0, 0.5, 0.0]
    assert legacy.min_max_scale([0.3], ["x"], {}) == [0.3]
    assert legacy.rank_departments({"A": 0.2, "B": 0.7, "C": 0.7}, 2) == [("B", 0.7), ("C", 0.7)]


def mllib_models(classes):
    pytest.importorskip("pyspark.mllib")
    from pyspark.mllib.classification import LogisticRegressionModel
    from pyspark.mllib.linalg import Vectors
    models = {}
    for i, cls in enumerate(classes):
        weights = [-2.0, 1.0 + 0.1 * i, 0.5, 0.0, 0.2]
        models[cls] = LogisticRegressionModel(Vectors.dense(weights), -0.5 + 0.05 * i, len(FEATURES), 2)
    return models


class FakeLoader(object):
    def __init__(self, registry, models):
        self.registry = registry
        self.models = models

    def load(self, name, version=None, spark=None):
        spec = self.registry.get_model(name)
        return ModelBundle(name, spec.champion_version, spec.family, spec.artifact_type, self.models, spec=spec)


def view_rows():
    return [{"customer_sk": sk, "loyalty_id": "L%09d" % sk, "recency_days": 10 * sk, "frequency_365d": 30 - sk,
             "monetary_365d": 800.0 * sk, "avg_basket_value_365d": 40.0, "tenure_days": 365 * sk,
             "snapshot_dt": "2024-01-15"} for sk in (1, 2, 3, 4, 8)]


def make_job(spark, job_config, models):
    from sa_testkit.builders import v_customer_current_df
    from sa_testkit.spark_helpers import create_df, stub_job_io
    job = LegacyMllibPropensityJob(spark, job_config, "2024-01-15")
    job.registry = ModelRegistry(job_config)
    job.loader = FakeLoader(job.registry, models)
    captured = stub_job_io(job, {Tables.V_CUSTOMER_FEATURES_LATEST: create_df(spark, view_rows(), VIEW_DDL),
                                 Tables.V_CUSTOMER_CURRENT: v_customer_current_df(spark)})
    return job, captured


def test_scores_every_department_with_cleared_thresholds(spark, job_config):
    classes = job_config.get("models.propensity_legacy_lr.classes")
    models = mllib_models(classes)
    job, captured = make_job(spark, job_config, models)
    result = job.run(raise_on_failure=True)
    assert result.status == STATUS_SUCCESS
    rows = dict((r["customer_sk"], r.asDict(recursive=True))
                for r in captured[Tables.MART_CUSTOMER_MODEL_SCORES].collect())
    assert sorted(rows) == [1, 2, 3, 4]                         # 8 is soft-deleted
    row = rows[2]
    x = legacy.min_max_scale([20, 28, 1600.0, 40.0, 730], FEATURES, SCALING)
    w = [-2.0, 1.0 + 0.1 * 7, 0.5, 0.0, 0.2]
    expected = 1 / (1 + math.exp(-(sum(a * b for a, b in zip(w, x)) - 0.5 + 0.05 * 7)))
    assert row["score_details"]["PHARMACY"] == pytest.approx(expected, abs=1e-6)
    assert set(row["score_details"]) == set(classes)
    assert row["score"] == max(row["score_details"].values())
    assert row["top_drivers"][0]["feature"] == "PHARMACY" and len(row["top_drivers"]) == 3
    assert row["model_family"] == "propensity_legacy" and row["model_version"] == "1.0.7"
    assert row["score_band"] in ("LOW", "MEDIUM", "HIGH")
    assert result.metrics["departments"] == 8


def test_missing_department_model_fails(spark, job_config):
    classes = job_config.get("models.propensity_legacy_lr.classes")
    job, captured = make_job(spark, job_config, mllib_models(classes[:7]))
    result = job.run()
    assert result.status == STATUS_FAILED and "PHARMACY" in result.error
    assert not captured
