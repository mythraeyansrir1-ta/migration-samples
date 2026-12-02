import sys
from unittest.mock import MagicMock

import pytest

from ..mock_helpers import SparkMock, install_mocks, load_module, rm_file

_MOCKED = [
    "pyspark", "pyspark.sql", "pyspark.sql.functions",
    "whylogs_synth", "whylogs_synth.app", "whylogs_synth.app.session",
    "sparkprofile", "sparkprofile.create_spark_instance",
    "lakeio", "lakeio.config", "lakeio.IO", "lakeio.vault",
]

PARTS = ["business_date=2025-04-30", "business_date=2025-06-30", "business_date=2025-05-31"]


def _load(monkeypatch, cfg):
    mocks = install_mocks(monkeypatch, _MOCKED)
    mocks["lakeio.config"].get_config.return_value = cfg
    fns = [MagicMock(name=n) for n in ("load_data_from", "get_table_partitions", "get_table_name", "get_table_type")]
    fns[1].return_value = PARTS
    fns[2].return_value = "synth_mart.cust_retention_scoring"
    mocks["lakeio.IO"].set_data_config.return_value = tuple(fns)
    mocks["lakeio.vault"].get_secret.return_value = "CHANGE_ME"
    mod = load_module(rm_file("monitoring_ext", "monthly_run.py"))
    return mod, mocks, fns


def test_module_shape(monkeypatch, monitoring_cfg):
    mod, mocks, _ = _load(monkeypatch, monitoring_cfg)
    for name in ["main", "prepare", "get_api_key"]:
        assert hasattr(mod, name)
    assert mod.pkg == "synthmart.retention_model.monitoring_ext"
    assert mod.DRY_RUN is True
    assert mod.WhyProfileSession is mocks["whylogs_synth.app.session"].WhyProfileSession


def test_get_api_key(monkeypatch, monitoring_cfg):
    mod, mocks, _ = _load(monkeypatch, monitoring_cfg)
    assert mod.get_api_key(monitoring_cfg) == "CHANGE_ME"
    mocks["lakeio.vault"].get_secret.assert_called_once_with(
        mod.USERNAME, folder="model_monitor", dl_environment=mod.DL_ENVIRONMENT,
        api_key_env_variable="WORKBENCH_VAULT_KEY")


def test_prepare_renames_and_drops(monkeypatch, monitoring_cfg):
    mod, _, _ = _load(monkeypatch, monitoring_cfg)
    df = SparkMock(name="df")
    mod.prepare(df, monitoring_cfg)
    df.withColumnRenamed.assert_called_once_with("prediction", "prediction (output)")
    second = df.withColumnRenamed.return_value
    second.withColumnRenamed.assert_called_once_with("prob1", "pred_proba (output)")
    second.withColumnRenamed.return_value.withColumn.return_value.drop.assert_called_once_with(
        "cust_key", "prob0", "rawprediction")


def test_main_dry_run_profiles_latest_partition(monkeypatch, monitoring_cfg, capsys):
    mod, mocks, fns = _load(monkeypatch, monitoring_cfg)
    assert mod.main() == "2025-06-30"
    mocks["sparkprofile.create_spark_instance"].generate_spark_instance.assert_called_once_with(100, 5)
    fns[0].assert_called_once_with("score")
    why = mocks["whylogs_synth.app.session"].WhyProfileSession
    assert why.call_args[1] == {"name": "retention_model", "group_by_columns": ["risk_flag"]}
    why.return_value.withTimeColumn.assert_called_once_with("business_date")
    assert not why.return_value.withTimeColumn.return_value.log.called
    assert "DRY_RUN: would upload profile for 2025-06-30" in capsys.readouterr().out


def test_main_uploads_when_not_dry_run(monkeypatch, monitoring_cfg):
    mod, mocks, _ = _load(monkeypatch, monitoring_cfg)
    monkeypatch.setattr(mod, "DRY_RUN", False)
    mod.main()
    session = mocks["whylogs_synth.app.session"].WhyProfileSession.return_value.withTimeColumn.return_value
    session.log.assert_called_once_with(org_id="org-CHANGE_ME", model_id="model-retention-CHANGE_ME",
                                        api_key="CHANGE_ME")


def test_main_without_profiling_library(monkeypatch, monitoring_cfg, capsys):
    mod, _, _ = _load(monkeypatch, monitoring_cfg)
    monkeypatch.setattr(mod, "WhyProfileSession", None)
    assert mod.main() is None
    assert "profiling library not installed" in capsys.readouterr().out


@pytest.mark.spark
def test_prepare_on_real_frame(spark, monitoring_cfg):
    from synthmart.retention_model.monitoring_ext.monthly_run import prepare
    df = spark.createDataFrame([("K1", "[0.1]", 1.0, 0.2, 0.8, "High", "2025-06-30")],
                               "cust_key string, rawprediction string, prediction double, prob0 double, "
                               "prob1 double, risk_flag string, business_date string")
    out = prepare(df, monitoring_cfg)
    assert out.columns == ["prediction (output)", "pred_proba (output)", "risk_flag", "business_date"]
    assert dict(out.dtypes)["business_date"] == "timestamp"
