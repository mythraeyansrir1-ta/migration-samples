import os
import sys
from unittest.mock import MagicMock

import pytest

from .mock_helpers import RM_DIR, install_mocks, load_module, rm_file

_MOCKED = [
    "sparkprofile", "sparkprofile.create_spark_instance",
    "hive_apply",
    "lakeio", "lakeio.config", "lakeio.IO", "lakeio.schema",
]


def _load(monkeypatch):
    # top-level script: importing it starts the (mocked) session and loads the table
    mocks = install_mocks(monkeypatch, _MOCKED)
    mocks["lakeio.config"].get_config.return_value = {"tables": ["cust_retention_traindata"]}
    mod = load_module(rm_file("loadtraindata2table.py"))
    return mod, mocks


def test_script_loads_train_parquet(monkeypatch):
    mod, mocks = _load(monkeypatch)
    gen = mocks["sparkprofile.create_spark_instance"].generate_spark_instance
    gen.assert_called_once_with(100, 5)
    gen.return_value.read.parquet.assert_called_once_with(
        "/tables/SYNTH_MART/RETAIN/FD_RET_IMPUTED_model_dataset_2025-08-01/train.parquet")
    gen.return_value.stop.assert_called_once_with()


def test_schema_written_next_to_module_and_applied(monkeypatch):
    mod, mocks = _load(monkeypatch)
    train = mocks["sparkprofile.create_spark_instance"].generate_spark_instance.return_value.read.parquet.return_value
    schema = mocks["lakeio.schema"]
    assert schema.create_schema_dict.call_args[0][:4] == (train, "synth_mart", "cust_retention_traindata",
                                                          "/tables/SYNTH_MART/cust_retention_traindata")
    # write_schema_from_df is mocked, the repo's trainschema.yml is not touched
    assert schema.write_schema_from_df.call_args[0][1] == os.path.join(RM_DIR, "trainschema.yml")
    mocks["hive_apply"].apply_hive.assert_called_once_with({"tables": ["cust_retention_traindata"]}, "prod")
    mocks["lakeio.IO"].write_hive_table_external.assert_called_once_with(
        train, "synth_mart", "cust_retention_traindata", [], mode="overwrite")
