import inspect

import pytest

pytest.importorskip("pyspark")

from sparkprofile import create_spark_instance as csi
from sparkprofile import generate_spark_instance


def test_package_reexports_generator():
    assert generate_spark_instance is csi.generate_spark_instance


def test_defaults():
    sig = inspect.signature(csi.generate_spark_instance)
    assert sig.parameters["total_memory"].default == 40
    assert sig.parameters["total_vcpu"].default == 4
    assert sig.parameters["app_name"].default is None


@pytest.mark.parametrize(
    "mem,vcpu,expected",
    [
        (40, 4, (1, 4, 40)),
        (100, 1, (1, 1, 100)),
        (200, 10, (3, 4, 66)),
        (1, 1, (1, 1, 2)),          # memory floor of 2g per executor
    ],
)
def test_executor_layout(mem, vcpu, expected):
    assert csi._executor_layout(mem, vcpu) == expected


def test_executor_cap():
    executors, cores, _ = csi._executor_layout(10000, 1000)
    assert executors == csi._MAX_EXECUTORS
    assert cores == 4


def test_string_inputs_are_ok():
    # the Livy DAG passes the sizing as strings
    assert csi._executor_layout("40", "4") == (1, 4, 40)


def test_generate_uses_layout(monkeypatch):
    # don't build a Hive session here; record what the builder gets instead
    seen = {}

    class _B(object):
        def appName(self, n):
            seen["app"] = n
            return self

        def config(self, k, v):
            seen[k] = v
            return self

        def enableHiveSupport(self):
            seen["hive"] = True
            return self

        def getOrCreate(self):
            return "session"

    class _SS(object):
        builder = _B()

    monkeypatch.setattr(csi, "SparkSession", _SS)
    assert csi.generate_spark_instance(total_memory=100, total_vcpu=1, app_name="t") == "session"
    assert seen["app"] == "t"
    assert seen["spark.executor.memory"] == "100g"
    assert seen["hive"] is True


def test_layout_memory_split_evenly():
    executors, cores, mem = csi._executor_layout(120, 12)
    assert (executors, cores) == (3, 4)
    assert mem == 40


def test_app_name_from_env(monkeypatch):
    seen = {}

    class _B(object):
        def appName(self, n):
            seen["app"] = n
            return self

        def config(self, k, v):
            return self

        def enableHiveSupport(self):
            return self

        def getOrCreate(self):
            return None

    class _SS(object):
        builder = _B()

    monkeypatch.setattr(csi, "SparkSession", _SS)
    monkeypatch.setenv("SYNTH_APP_NAME", "synthmart-from-env")
    csi.generate_spark_instance()
    assert seen["app"] == "synthmart-from-env"
