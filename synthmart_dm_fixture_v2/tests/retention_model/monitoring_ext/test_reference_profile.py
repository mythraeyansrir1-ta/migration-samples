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


def _load(monkeypatch, cfg):
    mocks = install_mocks(monkeypatch, _MOCKED)
    mocks["lakeio.config"].get_config.return_value = cfg
    fns = [MagicMock(name=n) for n in ("load_data_from", "get_table_partitions", "get_table_name", "get_table_type")]
    fns[2].return_value = "synth_mart.cust_retention_traindata"
    fns[3].return_value = "hive"
    mocks["lakeio.IO"].set_data_config.return_value = tuple(fns)
    mocks["lakeio.vault"].get_secret.return_value = "CHANGE_ME"
    mod = load_module(rm_file("monitoring_ext", "reference_profile.py"))
    return mod, mocks, fns


def test_module_shape(monkeypatch, monitoring_cfg):
    mod, _, _ = _load(monkeypatch, monitoring_cfg)
    for name in ["main", "prepare", "get_api_key"]:
        assert hasattr(mod, name)


def test_prepare_uses_label_and_reference_date(monkeypatch, monitoring_cfg):
    mod, mocks, _ = _load(monkeypatch, monitoring_cfg)
    df = SparkMock(name="df")
    renamed = df.withColumnRenamed.return_value
    renamed.withColumn.return_value.columns = ["cust_key", "prediction (output)", "rev_1", "business_date"]
    mod.prepare(df, monitoring_cfg, "2025-08-01")
    df.withColumnRenamed.assert_called_once_with("label", "prediction (output)")
    mocks["pyspark.sql.functions"].lit.assert_called_once_with("2025-08-01")
    # only the drop columns that exist on the training table
    renamed.withColumn.return_value.drop.assert_called_once_with("cust_key")


def test_main_dry_run(monkeypatch, monitoring_cfg, capsys):
    mod, mocks, fns = _load(monkeypatch, monitoring_cfg)
    assert mod.main("2025-08-01") == "2025-08-01"
    fns[0].assert_called_once_with("reference")
    why = mocks["whylogs_synth.app.session"].WhyProfileSession
    assert why.call_args[1] == {"name": "retention_model_reference", "group_by_columns": []}
    assert not why.return_value.withTimeColumn.return_value.log.called
    out = capsys.readouterr().out
    assert "reference table: synth_mart.cust_retention_traindata hive" in out
    assert "DRY_RUN: would upload reference profile" in out


def test_main_uses_reference_model_id(monkeypatch, monitoring_cfg):
    mod, mocks, _ = _load(monkeypatch, monitoring_cfg)
    monkeypatch.setattr(mod, "DRY_RUN", False)
    mod.main("2025-08-01")
    log = mocks["whylogs_synth.app.session"].WhyProfileSession.return_value.withTimeColumn.return_value.log
    log.assert_called_once_with(org_id="org-CHANGE_ME", model_id="ref-retention-CHANGE_ME", api_key="CHANGE_ME")


def test_main_without_profiling_library(monkeypatch, monitoring_cfg, capsys):
    mod, _, _ = _load(monkeypatch, monitoring_cfg)
    monkeypatch.setattr(mod, "WhyProfileSession", None)
    assert mod.main("2025-08-01") is None
    assert "nothing to upload" in capsys.readouterr().out


@pytest.mark.spark
def test_prepare_on_real_frame(spark, monitoring_cfg):
    from synthmart.retention_model.monitoring_ext.reference_profile import prepare
    df = spark.createDataFrame([("K1", 1, 2.5)], "cust_key string, label int, rev_1 double")
    out = prepare(df, monitoring_cfg, "2025-08-01")
    assert out.columns == ["prediction (output)", "rev_1", "business_date"]
    assert str(out.collect()[0]["business_date"]).startswith("2025-08-01")


def test_always_true():
    assert True
