"""Tests for store_analytics.scoring.churn_scoring.ChurnScoringJob (I/O and model loading stubbed)."""
import pytest

from store_analytics.common.constants import STATUS_FAILED, STATUS_PARTIAL, STATUS_SUCCESS
from store_analytics.common.exceptions import ModelLoadError
from store_analytics.common.table_registry import Tables
from store_analytics.scoring import churn_scoring
from store_analytics.scoring.churn_scoring import ChurnScoringJob
from store_analytics.scoring.model_loader import ModelBundle, TreeEnsembleModel
from store_analytics.scoring.model_registry import ModelRegistry

VIEW_DDL = ("customer_sk BIGINT, loyalty_id STRING, recency_days INT, frequency_90d INT, frequency_365d INT, "
            "monetary_90d DECIMAL(18,2), monetary_365d DECIMAL(18,2), avg_basket_value_365d DECIMAL(18,2), "
            "tenure_days INT, preferred_channel STRING, category_share MAP<STRING,DOUBLE>, "
            "distinct_categories_365d INT, distinct_stores_365d INT, promo_purchase_ratio DECIMAL(7,4), "
            "return_rate_365d DECIMAL(7,4), avg_days_between_purchases DECIMAL(10,2), web_sessions_30d INT, "
            "web_product_views_30d INT, web_add_to_cart_30d INT, web_purchases_30d INT, "
            "cart_abandon_rate_30d DECIMAL(7,4), web_conversion_rate_90d DECIMAL(7,4), "
            "days_since_last_web_visit INT, points_balance BIGINT, points_redeemed_365d BIGINT, "
            "tier_changes_365d INT, months_active INT, trailing_12m_txn_cnt INT, snapshot_dt STRING")

#: (customer_sk, loyalty_id, recency, frequency_90d, preferred_channel, days_since_last_web_visit)
CUSTOMERS = [
    (1, "L000100200", 3, 9, "STORE", None),
    (2, "L000100217", 45, 2, "WEB", 4),
    (3, "L000100234", 110, 0, "APP", 95),
    (4, "L000100251", 20, 1, "STORE", 40),
    (5, "L000100336", 70, 4, "WEB", None),
    (6, "L000100404", 300, 0, "STORE", None),      # inactive: not scored for churn
    (8, "L000100710", 12, 3, "STORE", 2),          # soft-deleted: not in v_customer_current
]


def view_rows(snapshot="2024-01-15"):
    rows = []
    for sk, loyalty_id, recency, freq, channel, web in CUSTOMERS:
        rows.append({"customer_sk": sk, "loyalty_id": loyalty_id, "recency_days": recency, "frequency_90d": freq,
                     "frequency_365d": freq * 4, "monetary_90d": 25.0 * freq, "monetary_365d": 100.0 * freq,
                     "avg_basket_value_365d": 31.5, "tenure_days": 400 + sk, "preferred_channel": channel,
                     "category_share": {"C1010": 1.0}, "distinct_categories_365d": 3, "distinct_stores_365d": 1,
                     "promo_purchase_ratio": 0.1, "return_rate_365d": 0.02, "avg_days_between_purchases": 12.5,
                     "web_sessions_30d": 0 if web is None else 3, "web_product_views_30d": 0,
                     "web_add_to_cart_30d": 0, "web_purchases_30d": 0, "cart_abandon_rate_30d": None if web is None else 0.25,
                     "web_conversion_rate_90d": None if web is None else 0.05, "days_since_last_web_visit": web, "points_balance": 1200,
                     "points_redeemed_365d": 0, "tier_changes_365d": 0, "months_active": 10,
                     "trailing_12m_txn_cnt": freq * 4, "snapshot_dt": snapshot})
    return rows


def churn_payload(features, version, calibration=None):
    return {
        "model_name": "churn_gbt", "version": version, "base_score": -1.4, "learning_rate": 0.5,
        "features": list(features), "calibration": calibration,
        "trees": [
            {"feature": "recency_days", "threshold": 60.0, "gain": 9.0, "value": 0.05,
             "left": {"feature": "frequency_90d", "threshold": 2.0, "gain": 3.0, "value": -0.3,
                      "left": {"value": 0.4}, "right": {"value": -0.8}},
             "right": {"value": 1.6}},
            {"feature": "days_since_last_web_visit", "threshold": 30.0, "gain": 2.0, "value": 0.1,
             "left": {"value": -0.5}, "right": {"value": 0.6}},
            {"feature": "pref_channel_WEB", "threshold": 0.5, "gain": 1.0, "value": 0.0,
             "left": {"value": 0.1}, "right": {"value": -0.2}},
        ],
    }


class FakeLoader(object):
    def __init__(self, registry, fail_versions=()):
        self.registry = registry
        self.fail_versions = set(fail_versions)
        self.loaded = []

    def load(self, name, version=None, spark=None):
        spec = self.registry.get_model(name)
        version = self.registry.resolve_version(name, version)
        if version in self.fail_versions:
            raise ModelLoadError("artifact not found in HDFS", model_name=name, version=version)
        calibration = spec.calibration if version == spec.champion_version else None
        model = TreeEnsembleModel.from_dict(churn_payload(spec.features, version, calibration))
        self.loaded.append(version)
        return ModelBundle(name, version, spec.family, spec.artifact_type, model, role=spec.role_of(version),
                           spec=spec, manifest={"feature_caps": {"frequency_90d": 1}} if version != spec.champion_version
                           else {})


def make_job(spark, job_config, snapshot="2024-01-15", fail_versions=(), params=None):
    from sa_testkit.builders import v_customer_current_df
    from sa_testkit.spark_helpers import create_df, stub_job_io
    job = ChurnScoringJob(spark, job_config, "2024-01-15", params=params)
    job.registry = ModelRegistry(job_config)
    job.loader = FakeLoader(job.registry, fail_versions)
    captured = stub_job_io(job, {Tables.V_CUSTOMER_FEATURES_LATEST: create_df(spark, view_rows(snapshot), VIEW_DDL),
                                 Tables.V_CUSTOMER_CURRENT: v_customer_current_df(spark)})
    return job, captured


def test_job_metadata():
    assert ChurnScoringJob.job_name == "score_churn"
    assert ChurnScoringJob.pipeline == "customer_360"
    assert ChurnScoringJob.output_tables == (Tables.MART_CUSTOMER_MODEL_SCORES,)


def test_champion_and_shadow_challenger_scores(spark, job_config):
    job, captured = make_job(spark, job_config)
    result = job.run(raise_on_failure=True)
    assert result.status == STATUS_SUCCESS, result.error
    out = captured[Tables.MART_CUSTOMER_MODEL_SCORES]
    rows = [r.asDict(recursive=True) for r in out.collect()]
    assert len(rows) == 10                                    # 5 eligible customers x 2 versions
    champion = dict((r["customer_sk"], r) for r in rows if r["is_champion"])
    challenger = dict((r["customer_sk"], r) for r in rows if not r["is_champion"])
    assert sorted(champion) == [1, 2, 3, 4, 5] and sorted(challenger) == [1, 2, 3, 4, 5]
    assert set(r["model_version"] for r in champion.values()) == {"4.2.0"}
    assert set(r["model_version"] for r in challenger.values()) == {"5.0.0-rc1"}
    assert all(r["score_dt"] == "2024-01-15" and r["model_family"] == "churn" for r in rows)

    # champion rows equal the pure-Python reference
    bundle = job.loader.load("churn_gbt")
    reference = dict((r["customer_sk"], r) for r in churn_scoring.score_rows(bundle, view_rows()))
    for sk, row in champion.items():
        assert row["score"] == pytest.approx(reference[sk]["score"], abs=1e-9)
        assert row["score_band"] == reference[sk]["score_band"]
        assert row["score_details"]["margin"] == pytest.approx(reference[sk]["margin"])
        assert [d["feature"] for d in row["top_drivers"]] == [f for f, _ in reference[sk]["top_drivers"]]
    # 110 days without purchase and no recent web visit -> highest risk
    assert max(champion.values(), key=lambda r: r["score"])["customer_sk"] == 3
    assert all(r["top_drivers"] is None for r in challenger.values())
    assert result.metrics["customers_eligible"] == 5
    assert result.metrics["churn.champion.version"] == "4.2.0"
    assert result.metrics["shadow.paired_rows"] == 5
    assert sum(v for k, v in result.metrics.items() if k.startswith("churn.tier.") and k.endswith(".customers")) == 5
    assert captured.calls == [(Tables.MART_CUSTOMER_MODEL_SCORES, "overwrite", None)]


def test_challenger_feature_caps_are_applied(spark, job_config):
    job, captured = make_job(spark, job_config)
    job.run(raise_on_failure=True)
    rows = captured[Tables.MART_CUSTOMER_MODEL_SCORES].where("NOT is_champion").collect()
    margins = dict((r["customer_sk"], r["score_details"]["margin"]) for r in rows)
    # customer 1 bought 9 times in 90 days; capped to 1 the challenger takes the low-frequency leaf
    assert margins[1] == pytest.approx(-1.4 + 0.5 * (0.4 + 0.6 + 0.1))
    champion = captured[Tables.MART_CUSTOMER_MODEL_SCORES].where("is_champion AND customer_sk = 1").collect()[0]
    assert champion["score_details"]["margin"] == pytest.approx(-1.4 + 0.5 * (-0.8 + 0.6 + 0.1))


def test_challenger_load_failure_is_partial(spark, job_config):
    job, captured = make_job(spark, job_config, fail_versions=("5.0.0-rc1",))
    result = job.run()
    assert result.status == STATUS_PARTIAL
    assert "challenger 5.0.0-rc1" in result.metrics["partial_reason"]
    assert captured[Tables.MART_CUSTOMER_MODEL_SCORES].count() == 5


def test_skip_challenger_param_and_champion_failure(spark, job_config):
    job, captured = make_job(spark, job_config, params={"skip_challenger": "true"})
    assert job.run().status == STATUS_SUCCESS
    assert job.loader.loaded == ["4.2.0"]
    job, _ = make_job(spark, job_config, fail_versions=("4.2.0",))
    result = job.run()
    assert result.status == STATUS_FAILED and "artifact not found" in result.error


def test_stale_features_fail_the_run(spark, job_config):
    job, captured = make_job(spark, job_config, snapshot="2024-01-09")
    result = job.run()
    assert result.status == STATUS_FAILED
    assert "older than run date" in result.error
    assert Tables.MART_CUSTOMER_MODEL_SCORES not in captured


def test_probability_expression_rejects_unknown_calibration():
    with pytest.raises(ModelLoadError):
        ChurnScoringJob.probability_expression("margin", {"method": "beta"})
