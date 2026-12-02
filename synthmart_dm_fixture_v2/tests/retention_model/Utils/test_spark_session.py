import sys
from unittest.mock import MagicMock

import pytest

from ..mock_helpers import install_mocks, load_module, rm_file

_MOCKED = [
    "pyspark",
    "pyspark.sql",
]


def _load(monkeypatch):
    mocks = install_mocks(monkeypatch, _MOCKED)
    builder = mocks["pyspark.sql"].SparkSession.builder
    for m in ("appName", "config", "enableHiveSupport"):
        getattr(builder, m).return_value = builder
    builder.getOrCreate.return_value = "SESSION"
    mod = load_module(rm_file("Utils", "Spark_session.py"))
    return mod, builder


def test_function_exists(monkeypatch):
    mod, _ = _load(monkeypatch)
    assert hasattr(mod, "launch_spark")


def test_launch_spark_sizing(monkeypatch, capsys):
    mod, builder = _load(monkeypatch)
    assert mod.launch_spark(100, 20) == "SESSION"
    conf = dict(c[0] for c in builder.config.call_args_list)
    assert conf["spark.sql.shuffle.partitions"] == "40"
    assert conf["spark.dynamicAllocation.maxExecutors"] == "4"
    assert conf["spark.executor.memory"] == "20g"
    assert conf["spark.executor.memoryOverhead"] == "4g"
    assert conf["spark.sql.autoBroadcastJoinThreshold"] == "-1"
    builder.appName.assert_called_once_with("ad_hoc_run")
    builder.enableHiveSupport.assert_called_once_with()
    assert "executors: 4 memory: 20g overhead: 4g" in capsys.readouterr().out


def test_launch_spark_needs_five_vcpu(monkeypatch):
    mod, _ = _load(monkeypatch)
    with pytest.raises(ZeroDivisionError):
        mod.launch_spark(100, 4)
