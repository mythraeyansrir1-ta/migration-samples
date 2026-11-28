"""Tests for store_analytics.scoring.model_loader (tree pickles, coefficient files, centroids)."""
import hashlib
import json
import math
import pickle

import pytest

from store_analytics.common.exceptions import ModelLoadError
from store_analytics.common.hdfs_utils import HdfsClient
from store_analytics.scoring.model_loader import (
    CentroidModel,
    LinearScoringModel,
    ModelBundle,
    ModelLoader,
    TreeEnsembleModel,
    load_mllib_model,
    load_spark_ml_model,
)
from store_analytics.scoring.model_registry import ModelRegistry

FEATURES = ["recency_days", "frequency_90d", "days_since_last_web_visit"]


def tree_payload(**overrides):
    payload = {
        "model_name": "churn_gbt", "version": "4.2.0", "family": "churn",
        "base_score": -1.0, "learning_rate": 0.5, "features": list(FEATURES),
        "calibration": {"method": "platt", "a": -1.37, "b": 0.42},
        "score_bands": {"LOW": 0.0, "MEDIUM": 0.35, "HIGH": 0.6, "CRITICAL": 0.8},
        "trees": [
            {"feature": 0, "threshold": 60.0, "gain": 10.0, "value": 0.1,
             "left": {"feature": 1, "threshold": 3.0, "gain": 2.0, "value": -0.2,
                      "left": {"value": 0.3}, "right": {"value": -0.6}},
             "right": {"value": 0.9}},
            {"feature": 2, "threshold": 30.0, "gain": 4.0, "value": 0.0,
             "left": {"value": -0.4}, "right": {"value": 0.5}},
        ],
    }
    payload.update(overrides)
    return payload


# ---------------------------------------------------------------------------------------------
# TreeEnsembleModel
# ---------------------------------------------------------------------------------------------
def test_margin_follows_strict_less_than_and_missing_goes_right():
    model = TreeEnsembleModel.from_dict(tree_payload())
    # recency 10 < 60 -> left; frequency 5 >= 3 -> right (-0.6); web 5 < 30 -> left (-0.4)
    assert model.predict_margin([10, 5, 5]) == pytest.approx(-1.0 + 0.5 * (-0.6 - 0.4))
    # exactly on the threshold goes right
    assert model.predict_margin([60, 5, 30]) == pytest.approx(-1.0 + 0.5 * (0.9 + 0.5))
    # NaN / None -> right branch (never visited the site -> 0.5)
    assert model.predict_margin([10, 1, float("nan")]) == pytest.approx(-1.0 + 0.5 * (0.3 + 0.5))
    assert model.predict_margin({"recency_days": None, "frequency_90d": 1}) == pytest.approx(-1.0 + 0.5 * 1.4)


def test_learned_missing_direction_of_5x_trees():
    payload = tree_payload()
    payload["trees"][1]["missing"] = "left"
    model = TreeEnsembleModel.from_dict(payload)
    assert model.predict_margin([10, 1, None]) == pytest.approx(-1.0 + 0.5 * (0.3 - 0.4))


def test_feature_names_in_trees_are_resolved():
    payload = tree_payload()
    payload["trees"][1]["feature"] = "days_since_last_web_visit"
    by_name = TreeEnsembleModel.from_dict(payload)
    by_index = TreeEnsembleModel.from_dict(tree_payload())
    assert by_name.predict_margin([100, 0, 2]) == by_index.predict_margin([100, 0, 2])


def test_contributions_add_up_to_the_margin():
    model = TreeEnsembleModel.from_dict(tree_payload())
    for row in ([10, 5, 5], [80, 0, None], [59.9, 3, 31]):
        bias, contrib = model.contributions(row)
        assert bias + sum(contrib) == pytest.approx(model.predict_margin(row), abs=1e-12)
    bias, contrib = model.contributions([80, 0, None])
    assert contrib[1] == 0.0
    assert contrib[0] == pytest.approx(0.5 * (0.9 - 0.1))


def test_predict_proba_uses_platt_and_importance_is_sorted():
    model = TreeEnsembleModel.from_dict(tree_payload())
    margin = model.predict_margin([10, 5, 5])
    assert model.predict_proba([10, 5, 5]) == pytest.approx(1.0 / (1.0 + math.exp(-1.37 * margin + 0.42)))
    assert [name for name, _ in model.feature_importance()] == ["recency_days", "days_since_last_web_visit", "frequency_90d"]
    plain = TreeEnsembleModel.from_dict(tree_payload(calibration=None))
    assert plain.predict_proba([10, 5, 5]) == pytest.approx(1.0 / (1.0 + math.exp(-margin)))


@pytest.mark.parametrize("mutate, message", [
    (lambda p: p.pop("trees"), "lacks"),
    (lambda p: p["trees"][0]["left"].pop("value"), "without value"),
    (lambda p: p["trees"][1].update(feature="loyalty_tier"), "unknown feature"),
    (lambda p: p["trees"][1].update(feature=7), "out of range"),
    (lambda p: p.update(trees=[]), "no trees"),
])
def test_invalid_tree_payloads(mutate, message):
    payload = tree_payload()
    mutate(payload)
    with pytest.raises(ModelLoadError, match=message):
        TreeEnsembleModel.from_dict(payload)


def test_wrong_number_of_values():
    with pytest.raises(ValueError):
        TreeEnsembleModel.from_dict(tree_payload()).predict_margin([1, 2])


# ---------------------------------------------------------------------------------------------
# LinearScoringModel / CentroidModel
# ---------------------------------------------------------------------------------------------
def propensity_payload():
    return {
        "model_name": "propensity_category", "version": "2.3.1", "classes": ["GROCERY", "TOYS"],
        "features": ["monetary_365d", "web_conversion_rate_90d", "share_TOYS"],
        "transform": {"log1p": ["monetary_365d"], "fill_zero": ["web_conversion_rate_90d"],
                      "fill_median": {"monetary_365d": 500.0, "share_TOYS": 0.02},
                      "mean": [6.0, 0.05, 0.03], "std": [1.5, 0.05, 0.0]},
        "intercepts": {"GROCERY": 1.2, "TOYS": -2.5},
        "coefficients": {"GROCERY": [0.4, 0.1, -0.3], "TOYS": [0.2, 0.0, 2.0]},
        "base_rates": {"GROCERY": 0.81, "TOYS": 0.07}, "ranking": "p_over_base_rate",
    }


def test_linear_transform_order_fill_log_standardize():
    model = LinearScoringModel.from_dict(propensity_payload())
    z = model.transform_row({"monetary_365d": None, "web_conversion_rate_90d": None, "share_TOYS": 0.13})
    assert z[0] == pytest.approx((math.log1p(500.0) - 6.0) / 1.5)
    assert z[1] == pytest.approx((0.0 - 0.05) / 0.05)
    assert z[2] == pytest.approx(0.13 - 0.03)          # std 0 -> not scaled
    probs = model.predict_proba({"monetary_365d": 1200.0, "web_conversion_rate_90d": 0.1, "share_TOYS": 0.2})
    zz = model.transform_row([1200.0, 0.1, 0.2])
    expected = 1.0 / (1.0 + math.exp(-(-2.5 + 0.2 * zz[0] + 2.0 * zz[2])))
    assert probs["TOYS"] == pytest.approx(expected)
    assert list(probs) == ["GROCERY", "TOYS"]
    assert sum(model.contributions([1200.0, 0.1, 0.2], "TOYS")) == pytest.approx(
        model.decision_function([1200.0, 0.1, 0.2])["TOYS"] + 2.5)


def test_binary_layout_and_rejections():
    model = LinearScoringModel.from_dict({"features": ["a", "b"], "intercept": 0.5,
                                          "coefficients": {"a": 1.0, "b": -1.0}})
    assert model.classes == ["positive"]
    assert model.predict_proba({"a": 1.0, "b": 1.0})["positive"] == pytest.approx(1 / (1 + math.exp(-0.5)))
    with pytest.raises(ModelLoadError):
        LinearScoringModel.from_dict({"categories": {}, "features": ["x"]})
    with pytest.raises(ModelLoadError):
        LinearScoringModel.from_dict({"features": ["a"], "intercepts": {"X": 0}, "coefficients": {"X": [1, 2]}})


def test_centroid_assignment():
    model = CentroidModel.from_dict({"features": ["net_sales_amt", "margin_pct"],
                                     "transform": {"log1p": ["net_sales_amt"], "mean": [10.0, 30.0], "std": [1.0, 5.0]},
                                     "centroids": [[1.0, 0.0], [-1.0, 0.0]], "labels": {"0": "HYPER_DESTINATION",
                                                                                     "1": "LOW_VOLUME_EXPRESS"}})
    assert model.assign({"net_sales_amt": math.expm1(11.2), "margin_pct": 30.0}) == (0, "HYPER_DESTINATION")
    assert model.assign([math.expm1(8.5), 31.0]) == (1, "LOW_VOLUME_EXPRESS")


# ---------------------------------------------------------------------------------------------
# ModelLoader with a fake HDFS
# ---------------------------------------------------------------------------------------------
@pytest.fixture
def loader(job_config, fake_hdfs, tmp_path):
    config = job_config.with_overrides({"paths.local_model_cache": str(tmp_path / "cache")})
    hdfs = HdfsClient(config)
    return ModelLoader(config, registry=ModelRegistry(config, hdfs_client=hdfs), hdfs_client=hdfs)


def publish(fake_hdfs, model, version, file_name, content, manifest=None):
    base = "/data/synthmart/models/%s/%s/" % (model, version)
    fake_hdfs.write_file(base + file_name, content)
    if manifest is not None:
        fake_hdfs.write_file(base + "manifest.json", json.dumps(manifest))


def test_loads_churn_pickle_into_tree_ensemble(loader, fake_hdfs):
    blob = pickle.dumps(tree_payload(), protocol=4)
    publish(fake_hdfs, "churn_gbt", "4.2.0", "model.pkl", blob,
            {"model_name": "churn_gbt", "version": "4.2.0", "sha256": hashlib.sha256(blob).hexdigest()})
    bundle = loader.load("churn_gbt")
    assert isinstance(bundle.model, TreeEnsembleModel)
    assert bundle.is_champion and bundle.version == "4.2.0" and bundle.family == "churn"
    assert bundle.features == FEATURES
    assert bundle.calibration == {"method": "platt", "a": -1.37, "b": 0.42}
    assert bundle.local_path.endswith("churn_gbt/4.2.0/model.pkl")
    calls_before = len(fake_hdfs.calls)
    loader.fetch("churn_gbt", "4.2.0", bundle.manifest)           # verified cached copy is reused
    assert not any(call[0] == "-get" for call in fake_hdfs.calls[calls_before:])


def test_challenger_role_and_checksum_mismatch(loader, fake_hdfs):
    blob = pickle.dumps(tree_payload(version="5.0.0-rc1", calibration=None), protocol=4)
    publish(fake_hdfs, "churn_gbt", "5.0.0-rc1", "model.pkl", blob, {"sha256": "0" * 64})
    with pytest.raises(ModelLoadError, match="checksum"):
        loader.load("churn_gbt", "challenger")
    publish(fake_hdfs, "churn_gbt", "5.0.0-rc1", "model.pkl", blob, {"sha256": hashlib.sha256(blob).hexdigest()})
    bundle = loader.load("churn_gbt", "challenger")
    assert bundle.role == "challenger"
    assert bundle.calibration == {"method": "platt", "a": -1.41, "b": 0.47}   # models.yaml provisional constants


def test_missing_artifact_and_unrecognised_pickle(loader, fake_hdfs):
    with pytest.raises(ModelLoadError, match="not found"):
        loader.load("churn_gbt", "4.1.0")
    publish(fake_hdfs, "churn_gbt", "4.1.0", "model.pkl", pickle.dumps([1, 2, 3]))
    with pytest.raises(ModelLoadError, match="unrecognised"):
        loader.load("churn_gbt", "4.1.0")
    publish(fake_hdfs, "churn_gbt", "4.0.0", "model.pkl", b"definitely not a pickle")
    with pytest.raises(ModelLoadError):
        loader.load("churn_gbt", "4.0.0")


def test_coefficient_and_centroid_artifacts(loader, fake_hdfs):
    publish(fake_hdfs, "propensity_category", "2.3.1", "coefficients.json", json.dumps(propensity_payload()))
    bundle = loader.load("propensity_category")
    assert isinstance(bundle.model, LinearScoringModel)
    demand = {"version": "3.1.0", "features": ["h"], "categories": {"C1040": {"intercept": 1.0, "coef": [0.1]}}}
    publish(fake_hdfs, "demand_gbt", "3.1.0", "coefficients.json", json.dumps(demand))
    assert loader.load("demand_gbt").model["categories"]["C1040"]["intercept"] == 1.0
    publish(fake_hdfs, "store_clustering_kmeans", "2024.02", "centroids.json",
            json.dumps({"features": ["a"], "centroids": [[0.0], [1.0]], "labels": {"0": "X", "1": "Y"}}))
    assert isinstance(loader.load("store_clustering_kmeans").model, CentroidModel)
    publish(fake_hdfs, "demand_gbt", "3.0.2", "coefficients.json", "{broken")
    with pytest.raises(ModelLoadError, match="JSON"):
        loader.load("demand_gbt", "3.0.2")


def test_mllib_models_need_spark_and_load_per_class(loader, monkeypatch):
    with pytest.raises(ModelLoadError, match="SparkContext"):
        loader.load("propensity_legacy_lr")
    loaded = []

    class FakeLr(object):
        @classmethod
        def load(cls, sc, path):
            loaded.append(path)
            return cls()

    from store_analytics.scoring import model_loader
    monkeypatch.setattr(model_loader, "load_mllib_model", lambda sc, path, model_class=None: FakeLr.load(sc, path))

    class FakeSpark(object):
        sparkContext = object()

    bundle = loader.load("propensity_legacy_lr", spark=FakeSpark())
    assert sorted(bundle.model) == sorted(loader.registry.get_model("propensity_legacy_lr").classes)
    assert loaded[0] == "hdfs://nameservice1/data/synthmart/models/propensity_legacy_lr/1.0.7/mllib_model/GROCERY"


def test_spark_native_loaders_wrap_errors():
    class Boom(object):
        @staticmethod
        def load(*args):
            raise IOError("Path does not exist")

    with pytest.raises(ModelLoadError):
        load_spark_ml_model("/data/synthmart/models/x/1/spark_ml_model", model_class=Boom)
    with pytest.raises(ModelLoadError):
        load_mllib_model(None, "/data/synthmart/models/x/1/mllib_model", model_class=Boom)


def test_bundle_features_fall_back_to_manifest():
    bundle = ModelBundle("demand_gbt", "3.1.0", "demand", "coefficients_json", {"features": ["h", "f0"]})
    assert bundle.features == ["h", "f0"]
    bundle = ModelBundle("x", "1", "churn", "pickle", object(), manifest={"features": ["a"]})
    assert bundle.features == ["a"] and bundle.calibration == {} and "x 1" in bundle.describe()
