import pytest

pytest.importorskip("pyspark")

from synthmart.features import feature_backfill as fb  # noqa: E402
from synthmart.features import run_feature_build  # noqa: E402


class FakeStep(object):
    JOB_NAME = "fake"

    def __init__(self):
        self.calls = []

    def run(self, spark, run_date, dry_run=False):
        self.calls.append((run_date, dry_run))


def test_plan_backfill():
    assert fb.plan_backfill("2024-01-30", "2024-02-02") == ["2024-01-30", "2024-01-31", "2024-02-01", "2024-02-02"]
    assert fb.plan_backfill("2024-01-01", "2024-03-31", month_ends_only=True) == ["2024-01-31", "2024-02-29", "2024-03-31"]


def test_backfill_runs_steps_in_order():
    step = FakeStep()
    done = fb.backfill(None, ["2024-03-30", "2024-03-31"], steps=[step], dry_run=True)
    assert done == ["2024-03-30", "2024-03-31"]
    assert step.calls == [("2024-03-30", True), ("2024-03-31", True)]


def test_daily_build_order():
    names = run_feature_build.step_names()
    assert names.index("feat_store_wide") > names.index("feat_customer_risk")
    assert names[-1] == "feature_validation"
