"""Tests for store_analytics.scoring.model_registry (models.yaml view + HDFS manifests)."""
import json

import pytest

from store_analytics.common.config_loader import JobConfig
from store_analytics.common.exceptions import ConfigError, ModelLoadError
from store_analytics.common.hdfs_utils import HdfsClient
from store_analytics.scoring.model_registry import ModelRegistry, ModelSpec, is_pre_release, version_key


@pytest.fixture
def registry(job_config, fake_hdfs):
    return ModelRegistry(job_config, hdfs_client=HdfsClient(job_config))


def test_models_yaml_values_match_the_model_reviews(job_config):
    churn = job_config.section("models.churn_gbt")
    assert churn.get("champion_version") == "4.2.0"
    assert churn.get("challenger_version") == "5.0.0-rc1"
    assert churn.get("calibration") == {"method": "platt", "a": -1.37, "b": 0.42}
    assert churn.get("score_bands") == {"LOW": 0.0, "MEDIUM": 0.35, "HIGH": 0.6, "CRITICAL": 0.8}
    assert churn.get("min_auc_gain_for_promotion") == 0.01
    assert len(churn.get("features")) == 26
    assert job_config.get("models.propensity_category.champion_version") == "2.3.1"
    assert len(job_config.get("models.propensity_category.classes")) == 8
    assert job_config.get("models.propensity_legacy_lr.artifact_type") == "mllib"
    assert job_config.get("models.demand_gbt.horizon_weeks") == 8
    assert job_config.get("models.store_clustering_kmeans.k") == 6
    assert job_config.get("models.store_clustering_kmeans.champion_version") == "2024.02"


def test_feature_lists_agree_with_feature_catalogue(job_config):
    definitions = pytest.importorskip("store_analytics.features.feature_definitions")
    for name in ("churn_gbt", "propensity_category", "propensity_legacy_lr"):
        assert job_config.get("models.%s.features" % name) == list(definitions.model_feature_set(name)), name


def test_every_configured_model_validates(registry):
    assert registry.validate() == {}
    assert "defaults" not in registry.model_names()
    assert set(registry.model_names()) == {"churn_gbt", "propensity_category", "propensity_legacy_lr",
                                           "demand_gbt", "store_clustering_kmeans"}


def test_artifact_paths_are_full_file_paths(registry):
    assert registry.artifact_path("churn_gbt", "4.2.0") == "/data/synthmart/models/churn_gbt/4.2.0/model.pkl"
    assert registry.artifact_path("propensity_category", "2.3.1") == \
        "/data/synthmart/models/propensity_category/2.3.1/coefficients.json"
    assert registry.artifact_path("store_clustering_kmeans", "2024.02") == \
        "/data/synthmart/models/store_clustering_kmeans/2024.02/centroids.json"
    assert registry.artifact_path("demand_gbt") == "/data/synthmart/models/demand_gbt/3.1.0/coefficients.json"
    assert registry.manifest_path("churn_gbt", "challenger") == \
        "/data/synthmart/models/churn_gbt/5.0.0-rc1/manifest.json"
    assert registry.model_dir("churn_gbt") == "/data/synthmart/models/churn_gbt/4.2.0"


def test_resolve_version_roles_and_rejects_path_tricks(registry):
    assert registry.resolve_version("churn_gbt") == "4.2.0"
    assert registry.resolve_version("churn_gbt", "challenger") == "5.0.0-rc1"
    assert registry.resolve_version("churn_gbt", "4.1.0") == "4.1.0"
    with pytest.raises(ModelLoadError):
        registry.resolve_version("propensity_category", "challenger")
    with pytest.raises(ModelLoadError):
        registry.artifact_path("churn_gbt", "../../etc")
    with pytest.raises(ModelLoadError):
        registry.get_model("churn_xgb")


def test_models_for_family_and_settings_inherit_defaults(registry):
    assert [m.name for m in registry.models_for_family("churn")] == ["churn_gbt"]
    assert [m.name for m in registry.models_for_family("propensity_legacy")] == ["propensity_legacy_lr"]
    assert registry.setting("propensity_category", "max_feature_lag_days") == 2
    assert registry.setting("churn_gbt", "top_drivers") == 5
    spec = registry.get_model("churn_gbt")
    assert spec.has_challenger and spec.versions() == ["4.2.0", "5.0.0-rc1"]
    assert spec.role_of("5.0.0-rc1") == "challenger" and spec.role_of("3.2.0") == "archived"


def test_version_ordering_handles_release_candidates_and_calendar_versions():
    versions = ["5.0.0", "4.2.0", "5.0.0-rc1", "4.10.0", "tmp", "4.2"]
    ordered = sorted(versions, key=version_key)
    assert ordered[0] == "tmp"
    assert ordered.index("4.10.0") > ordered.index("4.2.0")
    assert ordered.index("5.0.0-rc1") < ordered.index("5.0.0")
    assert version_key("4.2") == version_key("4.2.0")
    assert sorted(["2024.02", "2022.03"], key=version_key) == ["2022.03", "2024.02"]
    assert is_pre_release("5.0.0-rc1") and not is_pre_release("4.2.0")


def test_spec_validation_reports_problems():
    spec = ModelSpec("broken", {"family": "churn", "artifact_type": "onnx", "artifact_path": "/m/x/model.pkl",
                                "calibration": {"method": "platt", "a": "x"}})
    problems = " | ".join(spec.validate())
    assert "artifact_type" in problems and "champion_version" in problems
    assert "{version}" in problems and "score_bands" in problems and "calibration.a" in problems


def test_registry_needs_models_section():
    with pytest.raises(ConfigError):
        ModelRegistry(JobConfig({"project": {}}, "dev"))


def test_load_manifest_reads_json_from_hdfs(registry, fake_hdfs):
    manifest = {"model_name": "churn_gbt", "version": "4.2.0", "sha256": "ab" * 32,
                "features": registry.get_model("churn_gbt").features, "metrics": {"test_auc": 0.8234}}
    fake_hdfs.write_file("/data/synthmart/models/churn_gbt/4.2.0/manifest.json", json.dumps(manifest))
    loaded = registry.load_manifest("churn_gbt")
    assert loaded["metrics"]["test_auc"] == 0.8234
    assert registry.validate_manifest("churn_gbt", "4.2.0", loaded) == []


def test_missing_and_invalid_manifests(registry, fake_hdfs):
    assert registry.load_manifest("propensity_category") == {}
    with pytest.raises(ModelLoadError):
        registry.load_manifest("propensity_category", required=True)
    fake_hdfs.write_file("/data/synthmart/models/demand_gbt/3.1.0/manifest.json", "{not json")
    with pytest.raises(ModelLoadError):
        registry.load_manifest("demand_gbt")


def test_validate_manifest_flags_mismatches(registry):
    problems = registry.validate_manifest("churn_gbt", "4.2.0", {
        "model_name": "churn_gbt", "version": "4.1.0", "artifact_type": "spark_ml",
        "features": ["recency_days", "frequency_90d"]})
    text = " | ".join(problems)
    assert "version" in text and "artifact_type" in text and "feature list differs" in text


def test_list_versions_sorted_and_skips_bookkeeping_dirs(registry, fake_hdfs):
    for version in ("4.1.0", "5.0.0-rc1", "4.2.0", "3.2.0"):
        fake_hdfs.write_file("/data/synthmart/models/churn_gbt/%s/model.pkl" % version, b"x")
    fake_hdfs.write_file("/data/synthmart/models/churn_gbt/evaluations/2024-01-21.json", "{}")
    assert registry.list_versions("churn_gbt") == ["3.2.0", "4.1.0", "4.2.0", "5.0.0-rc1"]


def test_write_promotion_record(registry, fake_hdfs):
    path = registry.write_promotion_record("churn_gbt", {"to_version": "5.0.0-rc1"}, "2024-01-21")
    assert path == "/data/synthmart/models/churn_gbt/promotions/2024-01-21.json"
    record = json.loads(fake_hdfs.read_file(path))
    assert record == {"to_version": "5.0.0-rc1", "model_name": "churn_gbt", "decided_for": "2024-01-21"}
    assert "churn_gbt" in registry.describe()
