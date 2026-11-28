"""Tests for jobs/run_ingestion.py (feed selection, ordering, parallel waves)."""
import pytest

from store_analytics.common.constants import STATUS_FAILED, STATUS_SKIPPED, STATUS_SUCCESS
from store_analytics.common.job_base import JobResult
from store_analytics.jobs import run_ingestion as ri
from store_analytics.jobs import step_registry as sr

AVAILABLE = [s for s in sr.steps_for("ingestion") if s != "register_partitions"]


class _Session(object):
    class sparkContext(object):  # noqa: N801 - mimics SparkSession.sparkContext
        pools = []

        @classmethod
        def setLocalProperty(cls, key, value):
            cls.pools.append((key, value))

        @staticmethod
        def setJobGroup(*args):
            return None


@pytest.fixture
def fake_spark(monkeypatch):
    sessions = []
    monkeypatch.setattr(sr, "get_spark_session",
                        lambda name, config, profile=None, extra_conf=None: sessions.append((name, profile,
                                                                                             extra_conf)) or _Session)
    monkeypatch.setattr(sr, "stop_spark_session", lambda spark: True)
    return sessions


def recording_loader(calls, statuses=None):
    statuses = statuses or {}

    def load(group, step):
        job_name = sr.job_name_for(group, step)
        status = statuses.get(step, STATUS_SUCCESS)

        class FakeIngest(object):
            def __init__(self, spark, config, run_date, dry_run=False, params=None):
                calls.append((step, dict(params or {})))

            def run(self, raise_on_failure=False):
                return JobResult(job_name, "r1", status, None, None,
                                 {"records_loaded": 10, "records_rejected": 1}, "boom" if status == STATUS_FAILED else None)
        FakeIngest.job_name = job_name
        return FakeIngest
    return load


def test_resolve_feeds_groups_and_exclusions():
    daily = ri.resolve_feeds("daily", AVAILABLE)
    assert "clickstream" not in daily and len(daily) == 11
    assert daily.index("pos_transactions") < daily.index("pos_line_items")
    assert ri.resolve_feeds("all,-returns,-clickstream", AVAILABLE) == [f for f in daily if f != "returns"]
    assert ri.resolve_feeds("jdbc", AVAILABLE) == ["store_master", "fx_rates"]
    assert ri.resolve_feeds("pos_line_items,pos_transactions", AVAILABLE) == ["pos_transactions", "pos_line_items"]
    with pytest.raises(ValueError):
        ri.resolve_feeds("pos_headers", AVAILABLE)
    with pytest.raises(ValueError):
        ri.resolve_feeds("daily,-bogus", AVAILABLE)


def test_dependency_waves_put_lines_after_headers():
    waves = ri.dependency_waves(["pos_transactions", "pos_line_items", "returns"])
    assert waves == [["pos_transactions", "returns"], ["pos_line_items"]]
    assert ri.dependency_waves(["pos_line_items"]) == [["pos_line_items"]]


def test_single_feed_action(fake_spark):
    calls = []
    code = ri.IngestionRunner.main(["--env", "dev", "--run-date", "2024-01-15", "--feed", "pos_transactions",
                                    "--parallelism", "1"], class_loader=recording_loader(calls))
    assert code == 0
    assert calls == [("pos_transactions", {"feed": "pos_transactions", "fail_fast": "true"})]
    assert fake_spark[0][:2] == ("run_ingestion", "medium")


def test_clickstream_hour_is_passed_and_validated(fake_spark):
    calls = []
    code = ri.IngestionRunner.main(["--run-date", "2024-01-15", "--feed", "clickstream", "--hour", "7",
                                    "--parallelism", "1"], class_loader=recording_loader(calls))
    assert code == 0 and calls[0][1]["hour"] == "07"
    assert ri.IngestionRunner.main(["--run-date", "2024-01-15", "--feed", "returns", "--hour", "07"],
                                   class_loader=recording_loader([])) == 2


def test_header_failure_skips_line_items(fake_spark):
    calls = []
    runner_args = ["--run-date", "2024-01-15", "--feed", "pos_transactions,pos_line_items,returns",
                   "--parallelism", "1", "--no-fail-fast"]
    code = ri.IngestionRunner.main(runner_args, class_loader=recording_loader(calls, {"pos_transactions": STATUS_FAILED}))
    assert code == 1
    assert [c[0] for c in calls] == ["pos_transactions", "returns"]


def test_parallel_waves_use_fair_pools(fake_spark):
    calls = []
    _Session.sparkContext.pools = []
    code = ri.IngestionRunner.main(["--run-date", "2024-01-15", "--feed", "daily", "--parallelism", "4",
                                    "--register-partitions"], class_loader=recording_loader(calls))
    assert code == 0
    steps = [c[0] for c in calls]
    assert len(steps) == 12 and steps[-1] == "register_partitions"
    assert steps.index("pos_line_items") > steps.index("pos_transactions")
    assert fake_spark[0][2] == {"spark.scheduler.mode": "FAIR"}
    assert ("spark.scheduler.pool", "ingest_returns") in _Session.sparkContext.pools


def test_parallel_failure_stops_later_waves(fake_spark):
    calls = []
    runner = ["--run-date", "2024-01-15", "--feed", "pos_transactions,pos_line_items,returns", "--parallelism", "2"]
    code = ri.IngestionRunner.main(runner, class_loader=recording_loader(calls, {"pos_transactions": STATUS_FAILED}))
    assert code == 1
    assert "pos_line_items" not in [c[0] for c in calls]


def test_fx_extract_requests_gap_fill(fake_spark, job_config):
    calls = []
    ri.IngestionRunner.main(["--run-date", "2024-01-15", "--feed", "jdbc", "--parallelism", "1"],
                            class_loader=recording_loader(calls))
    params = dict(calls)
    assert params["fx_rates"].get("backfill_gaps") == "true"
    assert "backfill_gaps" not in params["store_master"]


def test_skipped_outcome_for_blocked_feed():
    outcome = sr.skipped_outcome("ingestion", "pos_line_items", "dependency pos_transactions failed")
    assert outcome.status == STATUS_SKIPPED and outcome.job_name == "ingest_pos_line_items"
