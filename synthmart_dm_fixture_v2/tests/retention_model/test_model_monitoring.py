import sys
from unittest.mock import MagicMock

import numpy as real_np
import pandas as real_pd
import pytest

from .mock_helpers import SYNTHMART_CHAIN, SparkMock, install_mocks, load_module, rm_file

_MOCKED = [
    "numpy", "pandas", "smtplib", "scipy", "scipy.stats",
    "pyspark", "pyspark.sql", "pyspark.sql.functions",
    "sparkprofile", "sparkprofile.create_spark_instance",
    "lakeio", "lakeio.config", "lakeio.IO",
] + SYNTHMART_CHAIN + [
    "synthmart.retention_model.Utils.maximum_date",
]


def _load(monkeypatch, monitorschema, dry_run="1"):
    # model_monitoring.py is a script: importing it builds the Spark session and runs the whole report
    monkeypatch.setenv("DRY_RUN", dry_run)
    mocks = install_mocks(monkeypatch, _MOCKED)
    mocks["lakeio.config"].get_config.return_value = monitorschema
    fns = [MagicMock(name=n) for n in ("load_data_from", "get_table_partitions", "get_table_name", "get_table_type")]
    fns[2].return_value = "synth_mart.cust_retention_scoring"
    mocks["lakeio.IO"].set_data_config.return_value = tuple(fns)
    mocks["synthmart.retention_model.Utils.maximum_date"].grab_max_partition.return_value = "2022-01-01"
    mocks["scipy.stats"].ks_2samp.return_value = (0.3, 0.01)
    mod = load_module(rm_file("model_monitoring.py"))
    return mod, mocks


def test_script_runs_top_level(monkeypatch, monitorschema):
    mod, mocks = _load(monkeypatch, monitorschema)
    spark = mocks["sparkprofile.create_spark_instance"].generate_spark_instance
    spark.assert_called_once_with(100, 5)
    mocks["lakeio.config"].get_config.assert_called_once_with("synthmart.retention_model", "monitorschema.yml")
    mocks["synthmart.retention_model.Utils.maximum_date"].grab_max_partition.assert_called_once_with(
        spark.return_value, "synth_mart.cust_retention_scoring", "business_date")
    assert mod.max_partition == "2022-01-01"
    assert mod.msg["Subject"] == "Retention model monitoring - 2022-01-01"
    assert len(mod.model_cols) == 30
    # the stray space in monitorschema.yml survives into the e-mail footer
    assert mod.config["sources"]["ref_data"]["table"] == "synth_mart. cust_retention_traindata"


def test_dry_run_prints_instead_of_sending(monkeypatch, monitorschema, capsys):
    mod, mocks = _load(monkeypatch, monitorschema)
    assert not mocks["smtplib"].SMTP.called
    out = capsys.readouterr().out
    assert "DRY_RUN: would send monitoring email to" in out
    assert "retention-analytics@synthcorp.invalid" in out


def test_sends_through_mocked_smtp_when_not_dry_run(monkeypatch, monitorschema):
    mod, mocks = _load(monkeypatch, monitorschema, dry_run="0")
    mocks["smtplib"].SMTP.assert_called_once_with("smtp-relay.synthcorp.invalid", 25)
    sent = mocks["smtplib"].SMTP.return_value.sendmail.call_args[0]
    assert sent[1] == ["retention-analytics@synthcorp.invalid", "model-risk@synthcorp.invalid",
                       "data-science-oncall@synthcorp.invalid"]


def test_drift_helpers_with_real_numpy(monkeypatch, monitorschema):
    mod, mocks = _load(monkeypatch, monitorschema)
    mod.np, mod.pd = real_np, real_pd
    # pandas imports numpy submodules lazily, so the real ones go back into sys.modules for this part
    monkeypatch.setitem(sys.modules, "numpy", real_np)
    monkeypatch.setitem(sys.modules, "pandas", real_pd)
    rng = real_np.random.RandomState(42)
    train = real_pd.DataFrame({"rev_1": rng.normal(0, 1, 2000), "single_svc_ind": ["Y", "N"] * 1000})
    same = real_pd.DataFrame({"rev_1": rng.normal(0, 1, 2000), "single_svc_ind": ["N", "Y"] * 1000})
    moved = real_pd.DataFrame({"rev_1": rng.normal(3, 1, 2000), "single_svc_ind": ["Y"] * 2000})
    assert mod.calculate_psi(train, same, "rev_1")["Status"] == "Pass"
    assert mod.calculate_psi(train, moved, "rev_1")["Status"] == "Fail"
    assert mod.calculate_csi(train, same, "single_svc_ind")["Value"] == 0.0
    assert mod.calculate_csi(train, moved, "single_svc_ind")["Status"] == "Fail"
    assert mod.detect_drift(train, moved, "rev_1")["Drift"] == "Yes"      # mocked ks_2samp p = 0.01


def test_result_collector_is_plain_python(monkeypatch, monitorschema):
    mod, _ = _load(monkeypatch, monitorschema)
    rc = mod.ResultCollector()
    assert rc.collect({"Feature": "rev_1", "Status": "Pass"}) == 1
    assert rc.collect({"Feature": "rev_2", "Status": "Fail"}) == 2
    assert rc.failed == ["rev_2"]
    assert mod.color_status("Fail") == "color: red" and mod.color_status("n/a") == "color: black"
