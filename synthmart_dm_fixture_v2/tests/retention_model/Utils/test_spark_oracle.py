import sys
from unittest.mock import MagicMock

import pytest

from ..mock_helpers import SparkMock, install_mocks, load_module, rm_file

_MOCKED = [
    "lakeio",
    "lakeio.vault",
    "jaydebeapi",
]


def _load(monkeypatch):
    mocks = install_mocks(monkeypatch, _MOCKED)
    mocks["lakeio"].vault = mocks["lakeio.vault"]
    mocks["lakeio.vault"].get_secret.return_value = "CHANGE_ME"
    mod = load_module(rm_file("Utils", "Spark_oracle.py"))
    return mod, mocks


def _spark():
    spark = SparkMock(name="spark")
    reader = spark.read.format.return_value
    reader.option.return_value = reader      # every .option() returns the same reader
    return spark, reader


def test_function_exists(monkeypatch):
    mod, _ = _load(monkeypatch)
    assert hasattr(mod, "get_oracle_reader")


def test_url_is_fictional(monkeypatch):
    mod, _ = _load(monkeypatch)
    assert mod.ORACLE_URL.startswith("jdbc:oracle:thin:@//")
    host = mod.ORACLE_URL.split("//")[1].split(":")[0]
    assert host.endswith(".invalid")
    assert mod.ORACLE_URL.endswith("/CUSTSVC")


def test_reader_options(monkeypatch):
    monkeypatch.delenv("USERNAME", raising=False)
    mod, mocks = _load(monkeypatch)
    spark, reader = _spark()
    out = mod.get_oracle_reader(spark)
    spark.read.format.assert_called_once_with("jdbc")
    opts = dict(c[0] for c in reader.option.call_args_list)
    assert opts == {
        "url": mod.ORACLE_URL,
        "driver": "oracle.jdbc.OracleDriver",
        "user": "SVC_SYNTH_RETAIN",
        "password": "CHANGE_ME",
        "fetchsize": "10000",
    }
    assert out is reader
    assert not reader.load.called          # callers add dbtable and load()


def test_secret_lookup(monkeypatch):
    monkeypatch.setenv("USERNAME", "svc_test_CHANGE_ME")
    monkeypatch.setenv("DL_ENVIRONMENT", "uat")
    mod, mocks = _load(monkeypatch)
    spark, reader = _spark()
    mod.get_oracle_reader(spark)
    mocks["lakeio.vault"].get_secret.assert_called_once_with(
        "svc_test_CHANGE_ME", folder="ora", dl_environment="uat", api_key_env_variable="WORKBENCH_VAULT_KEY")


def test_dr_url_commented_out():
    src = open(rm_file("Utils", "Spark_oracle.py")).read()
    assert '# ORACLE_URL = "jdbc:oracle:thin:@//ora-cust-dr.synthcorp.invalid:1521/CUSTSVC"' in src


def test_always_true():
    assert True
