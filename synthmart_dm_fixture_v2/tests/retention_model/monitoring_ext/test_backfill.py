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

PARTS = ["business_date=2024-12-31", "business_date=2025-02-28", "business_date=2025-01-31",
         "business_date=2025-06-30", "business_date=2025-07-31"]


def _load(monkeypatch, cfg):
    mocks = install_mocks(monkeypatch, _MOCKED)
    mocks["lakeio.config"].get_config.return_value = cfg
    fns = [MagicMock(name=n) for n in ("load_data_from", "get_table_partitions", "get_table_name", "get_table_type")]
    fns[1].return_value = PARTS
    mocks["lakeio.IO"].set_data_config.return_value = tuple(fns)
    mocks["lakeio.vault"].get_secret.return_value = "CHANGE_ME"
    mod = load_module(rm_file("monitoring_ext", "backfill.py"))
    return mod, mocks, fns


def test_module_shape(monkeypatch, monitoring_cfg):
    mod, _, _ = _load(monkeypatch, monitoring_cfg)
    for name in ["main", "prepare", "get_api_key"]:
        assert hasattr(mod, name)
    assert mod.pkg == "synthmart.retention_model.monitoring_ext"


def test_default_window_from_config(monkeypatch, monitoring_cfg, capsys):
    mod, mocks, fns = _load(monkeypatch, monitoring_cfg)
    parts = mod.main()
    assert parts == ["2025-01-31", "2025-02-28", "2025-06-30"]
    mocks["lakeio.config"].get_config.assert_called_once_with(mod.pkg, "config_monitoring.yaml")
    assert "backfilling 3 partitions" in capsys.readouterr().out


def test_explicit_window(monkeypatch, monitoring_cfg):
    mod, mocks, fns = _load(monkeypatch, monitoring_cfg)
    assert mod.main("2025-06-01", "2025-12-31") == ["2025-06-30", "2025-07-31"]
    assert fns[0].call_count == 2
    assert all(c[0] == ("score",) for c in fns[0].call_args_list)


def test_dry_run_never_logs(monkeypatch, monitoring_cfg, capsys):
    mod, mocks, _ = _load(monkeypatch, monitoring_cfg)
    mod.main()
    why = mocks["whylogs_synth.app.session"].WhyProfileSession
    assert why.call_count == 3
    assert not why.return_value.withTimeColumn.return_value.log.called
    assert capsys.readouterr().out.count("DRY_RUN: would upload profile for") == 3


def test_upload_per_partition_when_not_dry_run(monkeypatch, monitoring_cfg):
    mod, mocks, _ = _load(monkeypatch, monitoring_cfg)
    monkeypatch.setattr(mod, "DRY_RUN", False)
    mod.main("2025-01-01", "2025-02-28")
    log = mocks["whylogs_synth.app.session"].WhyProfileSession.return_value.withTimeColumn.return_value.log
    assert log.call_count == 2
    assert log.call_args[1]["model_id"] == "model-retention-CHANGE_ME"


def test_skips_without_profiling_library(monkeypatch, monitoring_cfg, capsys):
    mod, _, _ = _load(monkeypatch, monitoring_cfg)
    monkeypatch.setattr(mod, "WhyProfileSession", None)
    assert mod.main() == ["2025-01-31", "2025-02-28", "2025-06-30"]
    assert capsys.readouterr().out.count("profiling library not installed, skipping") == 3


def test_prepare_same_as_monthly_run(monkeypatch, monitoring_cfg):
    mod, _, _ = _load(monkeypatch, monitoring_cfg)
    df = SparkMock(name="df")
    mod.prepare(df, monitoring_cfg)
    df.withColumnRenamed.assert_called_once_with("prediction", "prediction (output)")
    monthly = open(rm_file("monitoring_ext", "monthly_run.py")).read()
    backfill = open(rm_file("monitoring_ext", "backfill.py")).read()
    block = monthly.split("def prepare")[1].split("def main")[0]
    assert block in backfill


def test_always_true():
    assert True
