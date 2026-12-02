import sys
from unittest.mock import MagicMock

import pytest

from .mock_helpers import SYNTHMART_CHAIN, install_mocks, load_module, rm_file

_MOCKED = [
    "sparkprofile", "sparkprofile.create_spark_instance",
    "hive_apply", "hive_apply.orchestrator",
    "lakeio", "lakeio.config", "lakeio.file_system",
] + SYNTHMART_CHAIN + [
    "synthmart.retention_model.Utils.maximum_date",
]


def _load(monkeypatch):
    mocks = install_mocks(monkeypatch, _MOCKED)
    mod = load_module(rm_file("copy_sandbox_to_prod.py"))
    return mod, mocks


def test_prod_already_loaded_copies_nothing(monkeypatch):
    mod, mocks = _load(monkeypatch)
    mocks["synthmart.retention_model.Utils.maximum_date"].get_max_date.return_value = "2025-06-30"
    mod.main("prod")
    mocks["sparkprofile.create_spark_instance"].generate_spark_instance.assert_called_once_with(100, 1)
    assert not mocks["lakeio.file_system"].copy_last_partition.called
    assert not mocks["lakeio.file_system"].copy_table_and_data.called


def test_empty_prod_copies_from_sandbox(monkeypatch, capsys):
    mod, mocks = _load(monkeypatch)
    mocks["synthmart.retention_model.Utils.maximum_date"].get_max_date.side_effect = ValueError("no data")
    mod.main("prod")
    fs = mocks["lakeio.file_system"]
    spark = mocks["sparkprofile.create_spark_instance"].generate_spark_instance.return_value
    fs.copy_last_partition.assert_called_once_with(spark, src_tbl="synth_sandbox.cust_retention_scoring",
                                                   tgt_tbl="synth_mart.cust_retention_scoring",
                                                   partition_column="business_date", mode="overwrite")
    assert fs.copy_table_and_data.call_args[0][1:] == ("synth_sandbox.cust_retention_score_shap",
                                                       "synth_mart.cust_retention_score_shap")
    # DRY_RUN: the DROP ... PURGE is only printed
    assert not spark.sql.called
    out = capsys.readouterr().out
    assert "DRY_RUN: DROP TABLE IF EXISTS synth_mart.cust_retention_score_shap PURGE" in out
    assert "still empty" in out
