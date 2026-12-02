"""Helpers shared by the retention_model tests (not a test module).

The retention modules import pyspark, the platform helpers (sparkprofile, lakeio, hive_apply) and each other at the
top. The tests replace those imports with MagicMock modules through monkeypatch.setitem(sys.modules, ...) - so
sys.modules is put back after every test - and then load the module under test straight from its file with
importlib.util.spec_from_file_location. The real synthmart.retention_model package is never imported while a mock
is installed.
"""
import importlib.util
import os
import sys
from unittest.mock import MagicMock

TESTS_DIR = os.path.dirname(os.path.abspath(__file__))
REPO_ROOT = os.path.dirname(os.path.dirname(TESTS_DIR))
RM_DIR = os.path.join(REPO_ROOT, "src", "synthmart", "retention_model")

# the package chain every _MOCKED list needs when a module imports synthmart.retention_model.*
SYNTHMART_CHAIN = [
    "synthmart",
    "synthmart.retention_model",
    "synthmart.retention_model.Utils",
]

_loaded = [0]


def _compare(self, other):
    return type(self).__mro__[1](name="column_expr")


class SparkMock(MagicMock):
    """MagicMock whose <, <=, >, >= return another mock (Column style) instead of raising TypeError.

    Builders compare columns with dates (F.col("acc_open_dt") <= var); a plain MagicMock refuses that.
    Child mocks are SparkMocks as well.
    """

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        for op in ("__lt__", "__gt__", "__le__", "__ge__"):
            setattr(type(self), op, _compare)


def rm_file(*parts):
    """Absolute path of a file under src/synthmart/retention_model."""
    return os.path.join(RM_DIR, *parts)


def install_mocks(monkeypatch, names):
    """monkeypatch.setitem(sys.modules, name, SparkMock()) for every name and link the attribute tree.

    pyspark.sql.functions ends up reachable as mocks["pyspark"].sql.functions, so both
    "import pyspark.sql.functions as F" and "from pyspark.sql import functions" give the same mock.

    Returns:
        dict: module name -> MagicMock
    """
    mocks = {}
    for name in names:
        mocks[name] = SparkMock(name=name)
        monkeypatch.setitem(sys.modules, name, mocks[name])
    for name in sorted(names, key=lambda n: n.count(".")):
        if "." in name:
            parent, child = name.rsplit(".", 1)
            if parent in mocks:
                setattr(mocks[parent], child, mocks[name])
    return mocks


def load_module(path, name=None):
    """Executes a source file as a fresh module object (not registered in sys.modules)."""
    _loaded[0] += 1
    base = os.path.splitext(os.path.basename(path))[0]
    name = name or "_rm_under_test_%d_%s" % (_loaded[0], base)
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def real_config_class():
    """The real spark_model_config class (plain class attributes, safe to import anywhere)."""
    mod = load_module(rm_file("spark_model_config.py"), "_rm_real_spark_model_config")
    return mod.spark_model_config


def real_monthsix_module():
    """The real Utils/monthsix_four.py (stdlib only)."""
    return load_module(rm_file("Utils", "monthsix_four.py"), "_rm_real_monthsix_four")
