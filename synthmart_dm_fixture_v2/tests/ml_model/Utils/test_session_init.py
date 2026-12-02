import pytest

pytest.importorskip("pyspark")

from synthmart.ml_model import config
from synthmart.ml_model.Utils import session_init as si
from synthmart.ml_model.Utils import spark_session as ss


def test_session_init_passes_config_sizing(monkeypatch):
    seen = {}

    def fake_launch(memory, vcpu, app_name="synthmart-ml"):
        seen["args"] = (memory, vcpu)
        return "session"

    monkeypatch.setattr(si, "launch_spark", fake_launch)
    assert si.session_init() == "session"
    assert seen["args"] == (config.memory, config.vcpu)


def test_session_init_follows_config_changes(monkeypatch):
    monkeypatch.setattr(config, "memory", 16)
    monkeypatch.setattr(config, "vcpu", 2)
    monkeypatch.setattr(si, "launch_spark", lambda m, v: (m, v))
    assert si.session_init() == (16, 2)


def test_launch_spark_executor_memory(monkeypatch):
    seen = {}

    class _B(object):
        def appName(self, n):
            seen["app"] = n
            return self

        def config(self, k, v):
            seen[k] = v
            return self

        def enableHiveSupport(self):
            return self

        def getOrCreate(self):
            return "s"

    class _SS(object):
        builder = _B()

    monkeypatch.setattr(ss, "SparkSession", _SS)
    assert ss.launch_spark(200, 10) == "s"
    assert seen["spark.executor.memory"] == "20g"
    assert seen["app"] == "synthmart-ml"
    ss.launch_spark(8, 4, app_name="tiny")
    # 4g floor
    assert seen["spark.executor.memory"] == "4g"
