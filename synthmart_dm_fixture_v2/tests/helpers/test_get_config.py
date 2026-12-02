import os

import pytest

from lakeio.get_config import get_config, _DEFAULTS

EXPECTED_KEYS = {
    "data_mart_name",
    "sql_server_host",
    "sql_server_db",
    "oracle_host",
    "impala_host",
    "vault_folder",
    "service_user",
    "environment",
}


def test_dev_defaults(tmp_path):
    # empty config dir -> only the built-in defaults
    cfg = get_config("dev", config_dir=str(tmp_path))
    assert set(cfg) == EXPECTED_KEYS
    assert cfg["environment"] == "dev"
    assert cfg["data_mart_name"] == "SYNTH_MART"
    assert cfg["sql_server_host"].endswith(".invalid")


def test_prod_defaults(tmp_path):
    cfg = get_config("prod", config_dir=str(tmp_path))
    assert cfg["sql_server_db"] == "SynthIQ"
    assert "prod" in cfg["impala_host"]


def test_unknown_env_falls_back_to_dev(tmp_path):
    cfg = get_config("uat", config_dir=str(tmp_path))
    assert cfg["environment"] == "uat"
    assert cfg["sql_server_db"] == _DEFAULTS["dev"]["sql_server_db"]


def test_env_var_picks_environment(monkeypatch, tmp_path):
    monkeypatch.setenv("SQL_ENVIRONMENT", "prod")
    assert get_config(config_dir=str(tmp_path))["environment"] == "prod"


def test_yaml_overrides(tmp_path):
    pytest.importorskip("yaml")
    (tmp_path / "dev.yaml").write_text("sql_server_db: SynthIQ_Scratch\nextra_key: 1\n")
    cfg = get_config("dev", config_dir=str(tmp_path))
    assert cfg["sql_server_db"] == "SynthIQ_Scratch"
    assert cfg["extra_key"] == 1
    # untouched keys keep the default
    assert cfg["impala_host"] == _DEFAULTS["dev"]["impala_host"]


def test_empty_yaml_is_ignored(tmp_path):
    pytest.importorskip("yaml")
    (tmp_path / "dev.yaml").write_text("")
    assert get_config("dev", config_dir=str(tmp_path))["data_mart_name"] == "SYNTH_MART"


def test_defaults_not_mutated(tmp_path):
    cfg = get_config("dev", config_dir=str(tmp_path))
    cfg["data_mart_name"] = "CHANGED"
    assert _DEFAULTS["dev"]["data_mart_name"] == "SYNTH_MART"


def test_all_hosts_are_fake():
    for env, cfg in _DEFAULTS.items():
        hosts = [v for k, v in cfg.items() if k.endswith("_host")]
        assert hosts, env
        assert all(h.endswith(".invalid") for h in hosts)


def test_repo_config_dir_default(repo_root):
    # whatever is in config/ must still give the full key set
    cfg = get_config("dev")
    assert EXPECTED_KEYS <= set(cfg)
    assert os.path.isdir(os.path.join(repo_root, "config"))


def test_prod_and_dev_share_mart_name(tmp_path):
    dev = get_config("dev", config_dir=str(tmp_path))
    prod = get_config("prod", config_dir=str(tmp_path))
    assert dev["data_mart_name"] == prod["data_mart_name"]
    assert dev["service_user"] != prod["service_user"]


def test_yaml_for_other_env_ignored(tmp_path):
    pytest.importorskip("yaml")
    (tmp_path / "prod.yaml").write_text("sql_server_db: ShouldNotLeak\n")
    assert get_config("dev", config_dir=str(tmp_path))["sql_server_db"] != "ShouldNotLeak"


def test_yaml_cannot_change_environment_key(tmp_path):
    pytest.importorskip("yaml")
    (tmp_path / "dev.yaml").write_text("environment: prod\n")
    # environment is always set from the argument, after the yaml merge
    assert get_config("dev", config_dir=str(tmp_path))["environment"] == "dev"
