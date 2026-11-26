import importlib

import pytest

pytest.importorskip("pyspark")

from synthmart.common import table_names as tn  # noqa: E402
from synthmart.data_engineering import backfill_runner, run_core_build  # noqa: E402


def test_dependency_order_respects_edges():
    order = run_core_build.dependency_order()
    pos = dict((name, i) for i, name in enumerate(order))
    for name, deps in run_core_build.DEPENDENCIES.items():
        for dep in deps:
            assert pos[dep] < pos[name], (dep, name)


def test_cycle_detection():
    with pytest.raises(ValueError):
        run_core_build.dependency_order({"a": ["b"], "b": ["a"]})


def test_every_step_is_a_job_module_with_catalog_outputs():
    for name in run_core_build.DEPENDENCIES:
        module = importlib.import_module(run_core_build.PACKAGE + name)
        assert callable(module.run)
        for ref in module.INPUTS + module.OUTPUTS:
            assert ref in tn.ALL_TABLES or ref.startswith("/"), (name, ref)


def test_backfill_plan():
    steps = backfill_runner.plan_backfill("2024-03-29", "2024-03-31",
                                          ["build_snap_account_daily", "build_dim_account"], skip_weekends=True)
    assert steps == [("2024-03-29", "build_dim_account"), ("2024-03-29", "build_snap_account_daily")]
    with pytest.raises(ValueError):
        backfill_runner.plan_backfill("2024-03-29", "2024-03-29", ["nope"])
