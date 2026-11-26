from synthmart.scoring.model_registry import ModelRegistry


def test_register_promote_and_persist(tmp_path):
    path = str(tmp_path / "registry.json")
    reg = ModelRegistry(path)
    reg.register("risk_pd", "v20240229", "/user/analytics/models/risk_pd/v20240229", {"auc": 0.71})
    reg.register("risk_pd", "v20240331", "/user/analytics/models/risk_pd/v20240331", {"auc": 0.74})
    reg.promote("risk_pd", "v20240229")
    reg.promote("risk_pd", "v20240331")
    assert reg.champion("risk_pd")["version"] == "v20240331"
    assert reg.get("risk_pd", "v20240229")["stage"] == "retired"
    reg.persist()
    again = ModelRegistry(path).load()
    assert again.versions("risk_pd") == ["v20240229", "v20240331"]
    assert again.latest("risk_pd")["metrics"]["auc"] == 0.74


def test_reregister_replaces_entry():
    reg = ModelRegistry("/nonexistent/registry.json")
    reg.register("churn", "v1", "/a")
    reg.register("churn", "v1", "/b")
    assert reg.get("churn", "v1")["path"] == "/b"
    assert reg.champion("churn") is None
    assert reg.latest("unknown") is None
