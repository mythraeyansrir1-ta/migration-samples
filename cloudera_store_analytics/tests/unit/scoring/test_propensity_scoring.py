"""Tests for store_analytics.scoring.propensity_scoring.PropensityScoringJob."""
import pytest

from store_analytics.common.constants import STATUS_FAILED, STATUS_SUCCESS
from store_analytics.common.table_registry import Tables
from store_analytics.scoring import propensity_scoring
from store_analytics.scoring.model_loader import LinearScoringModel, ModelBundle
from store_analytics.scoring.model_registry import ModelRegistry
from store_analytics.scoring.propensity_scoring import PropensityScoringJob

CLASSES = ["GROCERY", "HOME", "APPAREL", "ELECTRONICS", "BEAUTY", "TOYS", "OUTDOOR", "PHARMACY"]
VIEW_DDL = ("customer_sk BIGINT, loyalty_id STRING, recency_days INT, frequency_90d INT, frequency_365d INT, "
            "monetary_365d DECIMAL(18,2), avg_basket_value_365d DECIMAL(18,2), tenure_days INT, "
            "category_share MAP<STRING,DOUBLE>, distinct_categories_365d INT, distinct_stores_365d INT, "
            "promo_purchase_ratio DECIMAL(7,4), return_rate_365d DECIMAL(7,4), web_product_views_30d INT, "
            "web_conversion_rate_90d DECIMAL(7,4), points_balance BIGINT, snapshot_dt STRING")
SHARES = {
    1: {"C1010": 0.5, "C1020": 0.3, "C5010": 0.2},
    2: {"C6010": 0.6, "C6020": 0.2, "C1040": 0.2},
    3: {"C4010": 0.7, "C4020": 0.3},
    4: {"C8010": 0.4, "C8020": 0.4, "C1050": 0.2},
    5: None,
}


def view_rows():
    rows = []
    for sk, shares in SHARES.items():
        rows.append({"customer_sk": sk, "loyalty_id": "L%09d" % (100000 + sk), "recency_days": 5 * sk,
                     "frequency_90d": 6 - sk, "frequency_365d": 20 - sk, "monetary_365d": 300.0 * sk,
                     "avg_basket_value_365d": 25.0 + sk, "tenure_days": 200 * sk, "category_share": shares,
                     "distinct_categories_365d": 3, "distinct_stores_365d": 1 + sk % 2, "promo_purchase_ratio": 0.2,
                     "return_rate_365d": 0.01, "web_product_views_30d": None if sk == 5 else 4 * sk,
                     "web_conversion_rate_90d": None if sk == 5 else 0.03, "points_balance": 500 * sk,
                     "snapshot_dt": "2024-01-15"})
    return rows


def payload(features, classes=CLASSES):
    coefficients, intercepts = {}, {}
    for i, cls in enumerate(classes):
        weights = [0.0] * len(features)
        weights[features.index("share_%s" % cls)] = 3.0
        weights[features.index("recency_days")] = -0.2
        weights[features.index("monetary_365d")] = 0.1 * (i % 3)
        coefficients[cls] = weights
        intercepts[cls] = 1.5 if cls == "GROCERY" else -2.0
    return {"model_name": "propensity_category", "version": "2.3.1", "classes": list(classes),
            "features": list(features),
            "transform": {"log1p": ["monetary_365d", "points_balance", "web_product_views_30d"],
                          "fill_zero": ["web_product_views_30d", "web_conversion_rate_90d"],
                          "fill_median": {"recency_days": 30.0},
                          "mean": [0.0] * len(features), "std": [1.0] * len(features)},
            "intercepts": intercepts, "coefficients": coefficients,
            "base_rates": dict((c, 0.8 if c == "GROCERY" else 0.08) for c in classes),
            "ranking": "p_over_base_rate"}


class FakeLoader(object):
    def __init__(self, registry, classes=CLASSES):
        self.registry = registry
        self.classes = classes

    def load(self, name, version=None, spark=None):
        spec = self.registry.get_model(name)
        version = self.registry.resolve_version(name, version)
        model = LinearScoringModel.from_dict(payload(spec.features, self.classes))
        return ModelBundle(name, version, spec.family, spec.artifact_type, model, role="champion", spec=spec)


def make_job(spark, job_config, params=None, classes=CLASSES):
    from sa_testkit.builders import v_customer_current_df
    from sa_testkit.spark_helpers import create_df, stub_job_io
    job = PropensityScoringJob(spark, job_config, "2024-01-15", params=params)
    job.registry = ModelRegistry(job_config)
    job.loader = FakeLoader(job.registry, classes)
    captured = stub_job_io(job, {Tables.V_CUSTOMER_FEATURES_LATEST: create_df(spark, view_rows(), VIEW_DDL),
                                 Tables.V_CUSTOMER_CURRENT: v_customer_current_df(spark)})
    return job, captured


def test_spark_expressions_match_pure_python_scoring(spark, job_config):
    job, captured = make_job(spark, job_config)
    result = job.run(raise_on_failure=True)
    assert result.status == STATUS_SUCCESS
    rows = dict((r["customer_sk"], r.asDict(recursive=True))
                for r in captured[Tables.MART_CUSTOMER_MODEL_SCORES].collect())
    assert sorted(rows) == [1, 2, 3, 4, 5]
    model = job.loader.load("propensity_category").model
    reference = dict((r["customer_sk"], r) for r in propensity_scoring.score_rows(model, view_rows()))
    for sk, row in rows.items():
        ref = reference[sk]
        assert row["score"] == pytest.approx(ref["score"], abs=1e-9)
        assert row["top_drivers"][0]["feature"] == ref["top_department"]
        assert row["score_details"]["top_lift"] == pytest.approx(ref["top_lift"])
        for cls in CLASSES:
            assert row["score_details"][cls] == pytest.approx(ref["probabilities"][cls], abs=1e-9)
        assert len(row["top_drivers"]) == 3
        assert row["model_family"] == "propensity" and row["is_champion"]
    assert rows[2]["top_drivers"][0]["feature"] == "TOYS"
    assert rows[3]["top_drivers"][0]["feature"] == "ELECTRONICS"
    assert rows[4]["top_drivers"][0]["feature"] == "PHARMACY"
    assert rows[2]["score_band"] == "HIGH"
    assert result.metrics["customers_eligible"] == 5
    assert sum(v for k, v in result.metrics.items() if k.startswith("top_department_pct.")) == pytest.approx(100.0)


def test_udf_path_gives_the_same_probabilities(spark, job_config):
    job, captured = make_job(spark, job_config, params={"use_udf": "true", "top_classes": "2"})
    assert job.run().status == STATUS_SUCCESS
    udf_rows = dict((r["customer_sk"], r) for r in captured[Tables.MART_CUSTOMER_MODEL_SCORES].collect())
    job2, captured2 = make_job(spark, job_config)
    job2.run(raise_on_failure=True)
    expr_rows = dict((r["customer_sk"], r) for r in captured2[Tables.MART_CUSTOMER_MODEL_SCORES].collect())
    for sk in expr_rows:
        assert udf_rows[sk]["score"] == pytest.approx(expr_rows[sk]["score"], abs=1e-9)
        assert len(udf_rows[sk]["top_drivers"]) == 2


def test_class_mismatch_with_models_yaml_fails(spark, job_config):
    job, captured = make_job(spark, job_config, classes=CLASSES[:6])
    result = job.run()
    assert result.status == STATUS_FAILED and "differ from models.yaml" in result.error
    assert not captured


def test_transformed_columns_fill_and_scale(spark):
    from sa_testkit.spark_helpers import create_df
    model = LinearScoringModel.from_dict({
        "features": ["a", "b"], "intercepts": {"X": 0.0}, "coefficients": {"X": [1.0, 1.0]},
        "transform": {"log1p": ["a"], "fill_median": {"b": 4.0}, "mean": [1.0, 2.0], "std": [2.0, 0.0]}})
    frame = create_df(spark, [{"a": 3.0, "b": None}, {"a": None, "b": 7.0}], "a DOUBLE, b DOUBLE")
    from pyspark.sql import functions as F
    cols = propensity_scoring.transformed_feature_columns(model)
    out = frame.select(*[c.alias("z%d" % i) for i, c in enumerate(cols)]).collect()
    expected = [model.transform_row({"a": 3.0, "b": None}), model.transform_row({"a": None, "b": 7.0})]
    for row, exp in zip(out, expected):
        assert [row["z0"], row["z1"]] == pytest.approx(exp)
    assert F is not None
