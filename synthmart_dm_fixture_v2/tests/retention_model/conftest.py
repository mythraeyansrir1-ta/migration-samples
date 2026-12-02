"""Fixtures for the retention_model tests.

Nothing is mocked at import time here: the rest of the suite runs on the real pyspark. Every mock goes through
monkeypatch (see mock_helpers.install_mocks) and the guard below drops any synthmart / platform module that got
imported for the first time during a test, so a module built against a mocked pyspark can never leak into the
next test. The local Spark session is the session-scoped "spark" fixture from tests/conftest.py.
"""
import os
import sys

import pytest
import yaml

from .mock_helpers import RM_DIR

_GUARDED = ("synthmart", "lakeio", "sparkprofile", "hive_apply", "whylogs_synth", "_rm_")


@pytest.fixture(autouse=True)
def _sys_modules_guard():
    before = set(sys.modules)
    yield
    for name in [n for n in list(sys.modules) if n not in before]:
        if not name.startswith(_GUARDED):
            continue
        mod = sys.modules.pop(name, None)
        if "." in name:
            parent, child = name.rsplit(".", 1)
            pkg = sys.modules.get(parent)
            if pkg is not None and getattr(pkg, child, None) is mod:
                try:
                    delattr(pkg, child)
                except (AttributeError, TypeError):
                    pass


@pytest.fixture(autouse=True)
def _dry_run_env(monkeypatch):
    # smtp / profiling upload / DROP TABLE only print in DRY_RUN
    monkeypatch.setenv("DRY_RUN", "1")


@pytest.fixture(scope="session")
def monitorschema():
    with open(os.path.join(RM_DIR, "monitorschema.yml")) as fh:
        return yaml.safe_load(fh)


@pytest.fixture(scope="session")
def monitoring_cfg():
    with open(os.path.join(RM_DIR, "monitoring_ext", "config_monitoring.yaml")) as fh:
        return yaml.safe_load(fh)


class FakeDF(object):
    """Just enough of a DataFrame for the column-shuffling helpers (records what they ask for)."""

    def __init__(self, dtypes):
        self.dtypes = list(dtypes)
        self.exprs = None
        self.renames = []

    @property
    def columns(self):
        return [c for c, _ in self.dtypes]

    def selectExpr(self, *exprs):
        self.exprs = list(exprs)
        return self

    def withColumnRenamed(self, old, new):
        self.renames.append((old, new))
        self.dtypes = [(new if c == old else c, t) for c, t in self.dtypes]
        return self


@pytest.fixture
def fake_df_cls():
    return FakeDF
