"""Tests for jobs/run_core_build.py and jobs/run_staging.py (ordering, dependencies, replays, legacy Hive)."""
import pytest

from store_analytics.common.constants import STATUS_FAILED, STATUS_SUCCESS
from store_analytics.common.job_base import JobResult
from store_analytics.jobs import run_core_build as rc
from store_analytics.jobs import run_staging as rs
from store_analytics.jobs import step_registry as sr


@pytest.fixture
def fake_spark(monkeypatch):
    sessions = []
    monkeypatch.setattr(sr, "get_spark_session",
                        lambda name, config, profile=None, extra_conf=None: sessions.append((name, profile)) or object())
    monkeypatch.setattr(sr, "stop_spark_session", lambda spark: True)
    return sessions


def loader(calls, statuses=None):
    statuses = statuses or {}

    def load(group, step):
        job_name = sr.job_name_for(group, step)

        class FakeJob(object):
            def __init__(self, spark, config, run_date, dry_run=False, params=None):
                calls.append((step, str(run_date), dict(params or {})))

            def run(self, raise_on_failure=False):
                status = statuses.get(step, STATUS_SUCCESS)
                return JobResult(job_name, "r", status, None, None, {}, "boom" if status == STATUS_FAILED else None)
        FakeJob.job_name = job_name
        return FakeJob
    return load


def steps_run(calls):
    return [c[0] for c in calls]


def test_all_excludes_heavy_bridge_and_orders_dims_first(fake_spark):
    calls = []
    code = rc.CoreBuildRunner.main(["--run-date", "2024-01-20", "--step", "all"], class_loader=loader(calls))
    assert code == 0
    run = steps_run(calls)
    assert "price_promo_bridge" not in run
    assert run[:6] == list(rc.CORE_DIMENSIONS)          # 2024-01-20 is a Saturday: dim_date refreshed
    assert fake_spark == [("run_core_build", "large")]


def test_include_heavy_and_explicit_heavy_step(fake_spark):
    calls = []
    rc.CoreBuildRunner.main(["--run-date", "2024-01-15", "--step", "all", "--include-heavy", "--phase", "facts"],
                            class_loader=loader(calls))
    assert steps_run(calls)[-1] == "price_promo_bridge"
    calls = []
    rc.CoreBuildRunner.main(["--run-date", "2024-01-15", "--step", "price_promo_bridge"], class_loader=loader(calls))
    assert steps_run(calls) == ["price_promo_bridge"]
    assert fake_spark[-1] == ("run_core_build", "heavy")


def test_dim_date_only_on_week_ends_unless_named(fake_spark):
    calls = []
    rc.CoreBuildRunner.main(["--run-date", "2024-01-15", "--phase", "dims"], class_loader=loader(calls))
    assert "dim_date" not in steps_run(calls)
    calls = []
    rc.CoreBuildRunner.main(["--run-date", "2024-01-15", "--step", "dim_date"], class_loader=loader(calls))
    assert steps_run(calls) == ["dim_date"]


def test_failed_dimension_skips_dependent_facts(fake_spark):
    calls = []
    code = rc.CoreBuildRunner.main(["--run-date", "2024-01-15", "--no-fail-fast", "--step",
                                    "dim_customer,fact_sales,fact_returns,web_sessions,fact_inventory"],
                                   class_loader=loader(calls, {"dim_customer": STATUS_FAILED}))
    assert code == 1
    # fact_sales needs dim_customer, fact_returns/fact_inventory need fact_sales, web_sessions needs dim_customer
    assert steps_run(calls) == ["dim_customer"]


def test_unrelated_fact_still_runs_after_failure(fake_spark):
    calls = []
    rc.CoreBuildRunner.main(["--run-date", "2024-01-15", "--no-fail-fast", "--step", "dim_supplier,fact_sales"],
                            class_loader=loader(calls, {"dim_supplier": STATUS_FAILED}))
    assert steps_run(calls) == ["dim_supplier", "fact_sales"]


def test_late_window_and_session_params(fake_spark):
    calls = []
    rc.CoreBuildRunner.main(["--run-date", "2024-01-15", "--step", "fact_sales,web_sessions",
                             "--param", "late_window_days=10"], class_loader=loader(calls))
    params = dict((c[0], c[2]) for c in calls)
    assert params["fact_sales"]["late_window_days"] == "10"
    assert params["web_sessions"]["session_timeout_minutes"] == "30"


def test_replay_window_runs_each_date(fake_spark):
    calls = []
    code = rc.CoreBuildRunner.main(["--run-date", "2024-01-15", "--start-date", "2024-01-13", "--end-date",
                                    "2024-01-15", "--step", "fact_sales"], class_loader=loader(calls))
    assert code == 0
    assert [c[1] for c in calls] == ["2024-01-13", "2024-01-14", "2024-01-15"]
    assert calls[0][2]["start_date"] == calls[0][2]["end_date"] == "2024-01-13"
    assert calls[0][2]["replay"] == "true"


def test_replay_window_limit(fake_spark):
    code = rc.CoreBuildRunner.main(["--start-date", "2023-10-01", "--end-date", "2024-01-15", "--step", "fact_sales"],
                                   class_loader=loader([]))
    assert code == 2 and fake_spark == []


def test_check_upstream_uses_audit(fake_spark, monkeypatch):
    calls = []

    class FakeAudit(object):
        def __init__(self, *args, **kwargs):
            pass

        def last_successful_run(self, job_name, before_date=None):
            return {"run_date": "2024-01-15"} if job_name != "build_dim_promotion" else {"run_date": "2024-01-14"}
    monkeypatch.setattr(rc, "AuditLogger", FakeAudit)
    code = rc.CoreBuildRunner.main(["--run-date", "2024-01-15", "--step", "fact_loyalty_ledger,fact_sales",
                                    "--no-fail-fast", "--param", "check_upstream=true"], class_loader=loader(calls))
    assert code == 0
    assert steps_run(calls) == ["fact_loyalty_ledger"]


# ---------------------------------------------------------------------------------------
# staging runner
# ---------------------------------------------------------------------------------------
def test_staging_spark_path(fake_spark):
    calls = []
    code = rs.StagingRunner.main(["--run-date", "2024-01-15", "--step", "pos_line_items,pos_transactions,returns"],
                                 class_loader=loader(calls))
    assert code == 0
    assert steps_run(calls) == ["pos_transactions", "pos_line_items", "returns"]
    assert calls[0][2]["ingest_dt"] == "2024-01-15" and calls[0][2]["late_window_days"] == "7"


def test_staging_line_items_skipped_when_headers_fail(fake_spark):
    calls = []
    code = rs.StagingRunner.main(["--run-date", "2024-01-15", "--no-fail-fast", "--step", "pos_transactions,pos_line_items,product"],
                                 class_loader=loader(calls, {"pos_transactions": STATUS_FAILED}))
    assert code == 1
    assert steps_run(calls) == ["pos_transactions", "product"]


def test_staging_legacy_hive_path(fake_spark, monkeypatch):
    from store_analytics.common import hive_utils
    beeline_calls, calls = [], []
    monkeypatch.setattr(hive_utils, "run_beeline",
                        lambda sql_file=None, query=None, hivevars=None, config=None, dry_run=False:
                        beeline_calls.append((sql_file, dict(hivevars))) or "")
    code = rs.StagingRunner.main(["--run-date", "2024-01-15", "--step", "returns,product", "--legacy-hive"],
                                 class_loader=loader(calls))
    assert code == 0
    assert steps_run(calls) == ["product"]                      # Spark for the non-legacy step
    sql_file, hivevars = beeline_calls[0]
    assert sql_file.endswith("sql/staging/stg_returns_load.hql")
    assert hivevars["business_dt"] == "2024-01-15" and hivevars["late_window_days"] == "7"
    assert hivevars["reject_dir"].endswith("/reject/returns/20240115/hive_legacy")
    assert hivevars["scripts_dir"].endswith("/apps/synthmart/scripts")
    assert hivevars["stage_db"] == "synth_stage"


def test_staging_legacy_only_needs_no_spark(fake_spark, monkeypatch):
    from store_analytics.common import hive_utils
    monkeypatch.setattr(hive_utils, "run_beeline", lambda **kwargs: "")
    code = rs.StagingRunner.main(["--run-date", "2024-01-15", "--step", "pos_transactions", "--param",
                                  "use_legacy_hive_staging=true"], class_loader=loader([]))
    assert code == 0 and fake_spark == []


def test_staging_legacy_failure_is_reported(fake_spark, monkeypatch):
    from store_analytics.common import hive_utils
    from store_analytics.common.exceptions import ExternalCommandError

    def failing(**kwargs):
        raise ExternalCommandError("beeline exited with 2", returncode=2)
    monkeypatch.setattr(hive_utils, "run_beeline", failing)
    code = rs.StagingRunner.main(["--run-date", "2024-01-15", "--step", "returns", "--legacy-hive"],
                                 class_loader=loader([]))
    assert code == 1
