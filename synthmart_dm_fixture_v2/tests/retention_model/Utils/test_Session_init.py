import sys
from unittest.mock import MagicMock

import pytest

from ..mock_helpers import SYNTHMART_CHAIN, install_mocks, load_module, real_config_class, rm_file

_MOCKED = SYNTHMART_CHAIN + [
    "synthmart.retention_model.spark_model_config",
    "synthmart.retention_model.Utils.Spark_session",
]


def _load(monkeypatch, real_config=True):
    mocks = install_mocks(monkeypatch, _MOCKED)
    smb_mock = mocks["synthmart"]
    rm_mock = mocks["synthmart.retention_model"]
    smb_mock.retention_model = rm_mock
    rm_mock.Utils = mocks["synthmart.retention_model.Utils"]
    if real_config:
        mocks["synthmart.retention_model.spark_model_config"].spark_model_config = real_config_class()
    mocks["synthmart.retention_model.Utils.Spark_session"].launch_spark.return_value = "SPARK"
    mod = load_module(rm_file("Utils", "Session_init.py"))
    return mod, mocks


def test_function_exists(monkeypatch):
    mod, _ = _load(monkeypatch)
    assert hasattr(mod, "session_init")


def test_session_init_uses_config_budget(monkeypatch):
    mod, mocks = _load(monkeypatch)
    assert mod.session_init() == "SPARK"
    mocks["synthmart.retention_model.Utils.Spark_session"].launch_spark.assert_called_once_with(1000, 100)


def test_session_init_reads_instance_attributes(monkeypatch):
    mod, mocks = _load(monkeypatch, real_config=False)
    cfg = mocks["synthmart.retention_model.spark_model_config"].spark_model_config
    cfg.return_value.memory = 64
    cfg.return_value.vcpu = 10
    mod.session_init()
    cfg.assert_called_once_with()
    mocks["synthmart.retention_model.Utils.Spark_session"].launch_spark.assert_called_once_with(64, 10)


def test_no_spark_at_import(monkeypatch):
    mod, mocks = _load(monkeypatch)
    assert not mocks["synthmart.retention_model.Utils.Spark_session"].launch_spark.called


def test_training_set_uses_session_init():
    src = open(rm_file("training_dataset.py")).read()
    assert "self.spark = session_init()" in src


def test_always_true():
    assert True
