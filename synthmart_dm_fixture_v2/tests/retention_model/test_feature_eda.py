import sys
from unittest.mock import MagicMock

import pytest

from .mock_helpers import SYNTHMART_CHAIN, SparkMock, install_mocks, load_module, real_config_class, rm_file

_MOCKED = [
    "numpy", "pandas", "matplotlib", "matplotlib.pyplot",
    "pyspark", "pyspark.sql", "pyspark.sql.functions", "pyspark.sql.window", "pyspark.sql.types",
    "sparkprofile", "sparkprofile.create_spark_instance",
] + SYNTHMART_CHAIN + [
    "synthmart.retention_model.spark_model_config",
    "synthmart.retention_model.features",
    "synthmart.retention_model.delta_features",
    "synthmart.retention_model.Utils.Impute",
    "synthmart.retention_model.Utils.monthsix_four",
    "synthmart.retention_model.Utils.Session_init",
]

EDA_STEPS = ["eda_population", "eda_address_change", "eda_callcount", "eda_lastcr", "eda_dep_sav_tm", "eda_loan",
             "eda_digital", "eda_dpst_trans", "eda_merchant", "eda_otherattribute", "eda_revenue", "eda_snapshot",
             "eda_attribute"]
COMPLETE = ["build_complete", "eda_complete", "eda_complete_delta", "eda_join_loss", "eda_complete_scoring",
            "eda_training_windows"]


def _load(monkeypatch, tmp_path, filename="feature_eda.py"):
    mocks = install_mocks(monkeypatch, _MOCKED)
    mocks["synthmart.retention_model.spark_model_config"].spark_model_config = real_config_class()
    mod = load_module(rm_file(filename))
    # keep every csv the helpers drop inside tmp_path (the real target is /home/workbench)
    monkeypatch.setattr(mod, "EDA_OUT", str(tmp_path / "eda"))
    return mod, mocks


@pytest.mark.parametrize("name", EDA_STEPS + ["run_all", "eda_final_set", "null_profile", "save_frame",
                                              "monthly_means", "binned_label_rate", "eda_score_vs_train"])
def test_eda_function_exists(monkeypatch, tmp_path, name):
    mod, _ = _load(monkeypatch, tmp_path)
    assert hasattr(mod, name)


@pytest.mark.parametrize("name", COMPLETE)
def test_complete_function_exists(monkeypatch, tmp_path, name):
    mod, _ = _load(monkeypatch, tmp_path, "feature_eda_complete.py")
    assert hasattr(mod, name)


def test_top_level_is_quiet(monkeypatch, tmp_path):
    mod, mocks = _load(monkeypatch, tmp_path)
    assert mod.data_mart_name == "SYNTH_MART"
    mocks["pandas"].set_option.assert_any_call("display.max_columns", 200)
    assert not mocks["sparkprofile.create_spark_instance"].generate_spark_instance.called
    assert not mocks["synthmart.retention_model.features"].features.called


def test_workbench_paths():
    assert '"/home/workbench/retention_eda"' in open(rm_file("feature_eda.py")).read()
    assert '"/home/workbench/retention_eda_complete"' in open(rm_file("feature_eda_complete.py")).read()


def test_save_frame_into_tmp(monkeypatch, tmp_path):
    mod, _ = _load(monkeypatch, tmp_path)
    pdf = MagicMock(name="pdf")
    path = mod.save_frame(pdf, "population_nulls_2023-05-31")
    assert path == str(tmp_path / "eda" / "population_nulls_2023-05-31.csv")
    pdf.to_csv.assert_called_once_with(path)
    assert (tmp_path / "eda").is_dir()


def test_save_frame_swallows_os_errors(monkeypatch, tmp_path, capsys):
    mod, _ = _load(monkeypatch, tmp_path)
    pdf = MagicMock(name="pdf")
    pdf.to_csv.side_effect = OSError("disk full")
    assert mod.save_frame(pdf, "x") is None
    assert "could not save x" in capsys.readouterr().out


def test_run_all_keeps_going(monkeypatch, tmp_path, capsys):
    mod, mocks = _load(monkeypatch, tmp_path)
    n = mocks["synthmart.retention_model.features"].features.return_value
    n.customer_callcount.side_effect = RuntimeError("call centre table missing")
    mod.run_all("2023-05-31")
    out = capsys.readouterr().out
    assert "EDA step failed: callcount call centre table missing" in out
    n.bsb_customers.assert_called_with("2023-05-31")
    n.customer_lastcr.assert_called_with("2023-05-31")
    n.customer_attribute.assert_called_with("2023-05-31")
    assert "all EDA took" in out


def test_eda_population(monkeypatch, tmp_path):
    mod, mocks = _load(monkeypatch, tmp_path)
    n = MagicMock(name="features")
    out = mod.eda_population(n, "2023-05-31")
    assert out is n.bsb_customers.return_value
    n.cust_account_no.assert_called_once_with("2023-05-31")


def test_eda_revenue_training_samples_with_seed(monkeypatch, tmp_path):
    mod, _ = _load(monkeypatch, tmp_path)
    n = SparkMock(name="features")
    df = n.customer_revenue.return_value
    mod.eda_revenue(n, "2023-05-31")
    n.customer_revenue.assert_called_once_with("2023-05-31", purpose="training")
    df.select.return_value.sample.assert_called_once_with(False, 0.01, 42)


def test_eda_final_set_reads_imputed_parquet(monkeypatch, tmp_path):
    mod, mocks = _load(monkeypatch, tmp_path)
    mod.eda_final_set("2025-08-01")
    spark = mocks["sparkprofile.create_spark_instance"].generate_spark_instance.return_value
    reads = [c[0][0] for c in spark.read.parquet.call_args_list]
    assert len(reads) == 6
    assert reads[0] == "/tables/SYNTH_MART/RETAIN/FD_RET_IMPUTED_2025-08-01/2025-08-01.parquet"


def test_complete_build_joins_twelve_frames(monkeypatch, tmp_path):
    mod, mocks = _load(monkeypatch, tmp_path, "feature_eda_complete.py")
    mod.build_complete("2023-05-31")
    n = mocks["synthmart.retention_model.features"].features.return_value
    joins = [c for c in n.mock_calls if c[0].endswith(".join")]
    assert len(joins) == 12
    assert all(c[1][1:] == ("cust_key", "inner") for c in joins)
    # customer_revenue called with the default purpose (training) through getattr
    n.customer_revenue.assert_called_once_with("2023-05-31")


def test_complete_join_loss(monkeypatch, tmp_path):
    mod, mocks = _load(monkeypatch, tmp_path, "feature_eda_complete.py")
    mod.eda_join_loss("2023-05-31")
    n = mocks["synthmart.retention_model.features"].features.return_value
    assert n.customer_lastcr.called and n.customer_merchant.called
    mocks["pandas"].DataFrame.assert_called_once()
    assert mocks["pandas"].DataFrame.call_args[1]["columns"] == ["builder", "rows_after_join", "diff_vs_population"]
