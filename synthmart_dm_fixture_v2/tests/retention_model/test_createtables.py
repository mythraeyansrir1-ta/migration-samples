import sys
from unittest.mock import MagicMock

import pytest

from .mock_helpers import install_mocks, load_module, rm_file

_MOCKED = [
    "pyspark", "pyspark.sql", "pyspark.sql.functions",
    "sparkprofile", "sparkprofile.create_spark_instance",
    "hive_apply", "hive_apply.orchestrator",
    "lakeio", "lakeio.config", "lakeio.IO",
]


def _load(monkeypatch):
    mocks = install_mocks(monkeypatch, _MOCKED)
    mocks["lakeio.config"].get_schema.return_value = {"tables": ["cust_retention_score"]}
    mocks["hive_apply.orchestrator"].get_datalake_env.return_value = "dev"
    mod = load_module(rm_file("createtables.py"))
    return mod, mocks


def test_main_exists_and_import_is_quiet(monkeypatch):
    mod, mocks = _load(monkeypatch)
    assert hasattr(mod, "main")
    assert mod.schema_pkg == "synthmart.retention_model"
    assert not mocks["sparkprofile.create_spark_instance"].generate_spark_instance.called


def test_main_refreshes_daily_copy(monkeypatch, capsys):
    mod, mocks = _load(monkeypatch)
    mod.main()
    schema = mocks["lakeio.config"].get_schema.return_value
    mocks["lakeio.config"].get_schema.assert_called_once_with("synthmart.retention_model", "scoreschema.yml")
    mocks["hive_apply"].apply_hive.assert_called_once_with(schema, "dev")
    mocks["hive_apply.orchestrator"].get_datalake_env.assert_called_once_with(return_test_as_dr=True)
    spark = mocks["sparkprofile.create_spark_instance"].generate_spark_instance.return_value
    spark.sql.assert_called_once_with("select * from synth_mart.cust_retention_scoring")
    write = mocks["lakeio.IO"].write_hive_table_from_schema
    write.assert_called_once_with(spark.sql.return_value.filter.return_value, "synth_mart", "cust_retention_score",
                                  schema, "overwrite")
    assert "synth_mart.cust_retention_score refreshed" in capsys.readouterr().out
