"""Tests for the feature, scoring, mart, DQ and report runners (calendar gates, freshness, retries)."""
import datetime

import pytest

from store_analytics.common.constants import STATUS_FAILED, STATUS_SKIPPED, STATUS_SUCCESS
from store_analytics.common.job_base import JobResult
from store_analytics.jobs import run_dq, run_features, run_marts, run_reports, run_scoring
from store_analytics.jobs import step_registry as sr

MONDAY = "2024-01-15"            # FY2023 P12 week 51, nothing but daily work is due
PERIOD_END_SATURDAY = "2024-02-03"


@pytest.fixture
def fake_spark(monkeypatch):
    sessions = []
    monkeypatch.setattr(sr, "get_spark_session",
                        lambda name, config, profile=None, extra_conf=None: sessions.append((name, profile)) or object())
    monkeypatch.setattr(sr, "stop_spark_session", lambda spark: True)
    return sessions


def loader(calls, statuses=None):
    statuses = statuses or {}
    queues = {}

    def load(group, step):
        job_name = sr.job_name_for(group, step)
        # one queue per step for the whole run: the driver reloads the class on every retry
        queue = queues.setdefault(step, list(statuses.get(step, [STATUS_SUCCESS])))

        class FakeJob(object):
            def __init__(self, spark, config, run_date, dry_run=False, params=None):
                calls.append((step, dict(params or {})))

            def run(self, raise_on_failure=False):
                status = queue.pop(0) if len(queue) > 1 else queue[0]
                error = {STATUS_FAILED: "Py4JJavaError: executor lost"}.get(status)
                if status == "MODEL":
                    status, error = STATUS_FAILED, "ModelLoadError: model.pkl missing"
                return JobResult(job_name, "r", status, None, None, {}, error)
        FakeJob.job_name = job_name
        return FakeJob
    return load


def steps_run(calls):
    return [c[0] for c in calls]


# ---------------------------------------------------------------------------------------
# features
# ---------------------------------------------------------------------------------------
def test_cadence_due():
    monday, saturday = datetime.date(2024, 1, 15), datetime.date(2024, 2, 3)
    assert run_features.cadence_due("daily", monday)
    assert not run_features.cadence_due("weekly", monday) and run_features.cadence_due("weekly", saturday)
    assert run_features.cadence_due("period_end", saturday)
    assert run_features.cadence_due("month_end", datetime.date(2024, 1, 31))
    with pytest.raises(ValueError):
        run_features.cadence_due("hourly", monday)


def test_features_all_on_a_monday_runs_daily_only(fake_spark):
    calls = []
    code = run_features.FeaturesRunner.main(["--run-date", MONDAY, "--step", "all"], class_loader=loader(calls))
    assert code == 0
    assert steps_run(calls) == ["customer_rfm", "customer_behavior"]
    assert fake_spark == [("run_features", "large")]          # not the heavy profile of skipped steps
    assert calls[0][1]["lookback_days"] == "365"


def test_features_period_end_saturday(fake_spark):
    calls = []
    run_features.FeaturesRunner.main(["--run-date", PERIOD_END_SATURDAY], class_loader=loader(calls))
    run = steps_run(calls)
    assert "product_demand" in run and "store_performance" in run and "basket_affinity" in run
    assert "customer_ltv_history" not in run
    params = dict(calls)
    assert params["store_performance"]["fiscal_period_id"] == "FY2023P12"
    assert params["basket_affinity"]["mode"] == "rolling"


def test_features_force_and_dependency_skip(fake_spark):
    calls = []
    code = run_features.FeaturesRunner.main(["--run-date", MONDAY, "--step", "customer_rfm,customer_behavior,product_demand",
                                             "--param", "force=true", "--no-fail-fast"],
                                            class_loader=loader(calls, {"customer_rfm": [STATUS_FAILED]}))
    assert code == 1
    assert steps_run(calls) == ["customer_rfm", "product_demand"]


def test_features_print_calendar(capsys, fake_spark):
    assert run_features.FeaturesRunner.main(["--run-date", PERIOD_END_SATURDAY, "--print-calendar"]) == 0
    out = capsys.readouterr().out
    assert "is_week_end=true" in out and "is_period_end=true" in out and "fiscal_period_id=FY2023P12" in out
    assert fake_spark == []


# ---------------------------------------------------------------------------------------
# scoring driver
# ---------------------------------------------------------------------------------------
def test_required_partition_rules():
    assert run_scoring.required_partition("2024-01-15", run_scoring.LAG_DAILY, 0) == "2024-01-15"
    assert run_scoring.required_partition("2024-01-15", run_scoring.LAG_DAILY, 1) == "2024-01-14"
    # Monday: the last complete week started on Sunday 2024-01-07
    assert run_scoring.required_partition("2024-01-15", run_scoring.LAG_WEEKLY, 0) == "2024-01-07"
    # Saturday closes the week that started on Sunday 2024-01-14
    assert run_scoring.required_partition("2024-01-20", run_scoring.LAG_WEEKLY, 0) == "2024-01-14"


def test_freshness_checker_polls_until_fresh(job_config):
    answers = {"synth_features.customer_rfm_daily": ["2024-01-14", "2024-01-15"],
               "synth_features.customer_behavior_features": ["2024-01-15"]}
    clock = [0.0]
    sleeps = []

    def latest(spark, table, column):
        values = answers[table]
        return values.pop(0) if len(values) > 1 else values[0]

    def sleep(seconds):
        sleeps.append(seconds)
        clock[0] += seconds
    checker = run_scoring.FreshnessChecker(None, job_config, "2024-01-15", latest_fn=latest, sleep=sleep,
                                           clock=lambda: clock[0])
    result = checker.wait_until_fresh("churn", wait_minutes=30, poll_seconds=300)
    assert result.ok and sleeps == [300]


def run_scoring_main(argv, calls, statuses=None, latest=None, monkeypatch=None):
    run_scoring.ScoringRunner.latest_fn = staticmethod(latest or (lambda spark, table, column: "2024-01-15"))
    run_scoring.ScoringRunner.sleep_fn = staticmethod(lambda seconds: None)
    try:
        return run_scoring.ScoringRunner.main(argv, class_loader=loader(calls, statuses))
    finally:
        run_scoring.ScoringRunner.latest_fn = None
        run_scoring.ScoringRunner.sleep_fn = None


def test_scoring_happy_path_passes_score_dt(fake_spark):
    calls = []
    code = run_scoring_main(["--run-date", MONDAY, "--step", "churn,propensity,publish_scores"], calls)
    assert code == 0
    assert steps_run(calls) == ["churn", "propensity", "publish_scores"]
    assert calls[0][1]["score_dt"] == MONDAY
    assert dict(calls)["publish_scores"]["families"] == "churn,propensity"


def test_scoring_stale_features_fail_without_running(fake_spark):
    calls = []
    code = run_scoring_main(["--run-date", MONDAY, "--step", "churn"], calls,
                            latest=lambda spark, table, column: "2024-01-13")
    assert code == 1 and calls == []
    calls = []
    code = run_scoring_main(["--run-date", MONDAY, "--step", "churn", "--param", "allow_stale=true"], calls,
                            latest=lambda spark, table, column: "2024-01-13")
    assert code == 0 and steps_run(calls) == ["churn"]


def test_scoring_retries_transient_failures_only(fake_spark):
    calls = []
    code = run_scoring_main(["--run-date", MONDAY, "--step", "churn", "--param", "max_attempts=3"], calls,
                            statuses={"churn": [STATUS_FAILED, STATUS_SUCCESS]})
    assert code == 0 and steps_run(calls) == ["churn", "churn"]
    calls = []
    code = run_scoring_main(["--run-date", MONDAY, "--step", "churn", "--param", "max_attempts=3"], calls,
                            statuses={"churn": ["MODEL"]})
    assert code == 1 and steps_run(calls) == ["churn"]


def test_publish_blocked_when_churn_failed(fake_spark):
    calls = []
    code = run_scoring_main(["--run-date", MONDAY, "--step", "churn,propensity,publish_scores", "--no-fail-fast",
                             "--param", "max_attempts=1"], calls, statuses={"churn": [STATUS_FAILED]})
    assert code == 1
    assert steps_run(calls) == ["churn", "propensity"]


def test_legacy_mllib_switch(fake_spark, monkeypatch):
    calls = []
    monkeypatch.setenv("SA_CONF__scoring__legacy_mllib_enabled", "false")
    run_scoring_main(["--run-date", MONDAY, "--step", "churn,propensity_legacy", "--skip-freshness"], calls)
    assert steps_run(calls) == ["churn", "propensity_legacy"]       # named explicitly: still runs
    calls = []
    run_scoring_main(["--run-date", MONDAY, "--step", "all,-demand_forecast,-champion_challenger,-publish_scores",
                      "--skip-freshness"], calls)
    assert "propensity_legacy" not in steps_run(calls)


# ---------------------------------------------------------------------------------------
# marts, DQ and report runners (same GroupRunner template)
# ---------------------------------------------------------------------------------------
def test_sql_hivevars_for_mart_files(job_config):
    day = datetime.date(2024, 2, 3)
    assert run_marts.sql_hivevars("marts/mart_daily_store_sales.hql", day) == {"run_dt": "2024-02-03"}
    assert run_marts.sql_hivevars("sql/marts/mart_weekly_category_performance.hql", day) == \
        {"week_start_dt": "2024-01-28"}
    margin = run_marts.sql_hivevars("marts/mart_margin_summary.hql", day)
    assert margin == {"fiscal_period_id": "FY2023P12", "period_start_dt": "2023-12-31", "period_end_dt": "2024-02-03"}
    basket = run_marts.sql_hivevars("marts/mart_market_basket_recommendations.hql", day, job_config,
                                    overrides={"top_n": "5"})
    assert basket["period_id"] == "FY2023P12" and basket["top_n"] == "5"
    promo = run_marts.sql_hivevars("marts/mart_promo_effectiveness.hql", day)
    assert promo["history_mode"] == "false" and promo["start_dt"] == "2024-02-03"
    with pytest.raises(Exception):
        run_marts.sql_hivevars("marts/heavy_basket_affinity_history.hql", day)


def test_marts_sql_mode_beeline(fake_spark, monkeypatch):
    from store_analytics.common import hive_utils
    seen = []
    monkeypatch.setattr(hive_utils, "run_beeline",
                        lambda sql_file=None, hivevars=None, config=None, dry_run=False, query=None:
                        seen.append((sql_file, hivevars)) or "")
    code = run_marts.MartsRunner.main(["--run-date", "2024-01-15", "--sql", "marts/mart_customer_360.hql",
                                       "--engine", "beeline"])
    assert code == 0 and fake_spark == []
    assert seen[0][0].endswith("sql/marts/mart_customer_360.hql")
    assert seen[0][1]["snapshot_dt"] == "2024-01-15" and seen[0][1]["mart_db"] == "synth_mart"


def test_marts_sql_mode_spark_job(fake_spark, monkeypatch):
    executed = []

    def fake_run(self):
        executed.append((self.job_name, self.sql_file, dict(self.hivevars)))
        return {"statements": 3}
    monkeypatch.setattr(run_marts.MartSqlFileJob, "execute", fake_run)
    monkeypatch.setattr(run_marts.MartSqlFileJob, "run",
                        lambda self, raise_on_failure=False: JobResult(self.job_name, "r", STATUS_SUCCESS, None, None,
                                                                       self.execute(), None))
    code = run_marts.MartsRunner.main(["--run-date", "2024-02-03", "--sql", "marts/mart_margin_summary.hql"])
    assert code == 0
    assert executed == [("mart_margin_summary", "marts/mart_margin_summary.hql",
                         {"fiscal_period_id": "FY2023P12", "period_start_dt": "2023-12-31",
                          "period_end_dt": "2024-02-03"})]
    assert run_marts.MartsRunner.main(["--sql", "marts/no_such.hql"]) == 2


def test_marts_steps_cadence(fake_spark):
    calls = []
    run_marts.MartsRunner.main(["--run-date", MONDAY], class_loader=loader(calls))
    run = steps_run(calls)
    assert "customer_360" in run and "exec_kpi" in run
    assert "market_basket" not in run and "store_clustering" not in run and "cohort_analysis" not in run


def test_dq_runner_runs_everything_and_report_only(fake_spark):
    calls = []
    code = run_dq.DqRunner.main(["--run-date", MONDAY], class_loader=loader(calls, {"reconciliation": [STATUS_FAILED]}))
    assert code == 1
    run = steps_run(calls)
    assert run[-3:] == ["job_metrics", "sla", "audit_report"] and "model_drift" not in run
    calls = []
    code = run_dq.DqRunner.main(["--run-date", MONDAY, "--report-only"],
                                class_loader=loader(calls, {"dq_checks": [STATUS_FAILED]}))
    assert code == 0
    code = run_dq.DqRunner.main(["--run-date", MONDAY, "--report-only", "--strict-exit", "--step", "dq_checks"],
                                class_loader=loader([], {"dq_checks": [STATUS_FAILED]}))
    assert code == run_dq.EXIT_CHECKS_FAILED


def test_dq_pipeline_filter(fake_spark):
    calls = []
    run_dq.DqRunner.main(["--run-date", MONDAY, "--step", "dq_checks,sla", "--pipeline", "daily_sales"],
                         class_loader=loader(calls))
    assert all(params["pipeline"] == "daily_sales" for _, params in calls)
    assert run_dq.DqRunner.main(["--run-date", MONDAY, "--pipeline", "no_such_pipeline"], class_loader=loader([])) == 2


def test_reports_schedule_and_dependencies(fake_spark):
    calls = []
    code = run_reports.ReportsRunner.main(["--run-date", MONDAY], class_loader=loader(calls))
    assert code == 0
    run = steps_run(calls)
    assert "daily_sales" in run and "jdbc_publish" in run
    assert "weekly_category" not in run and "finance_margin" not in run
    calls = []
    run_reports.ReportsRunner.main(["--run-date", MONDAY, "--step", "exec_dashboard,tableau_refresh"],
                                   class_loader=loader(calls, {"exec_dashboard": [STATUS_FAILED]}))
    assert steps_run(calls) == ["exec_dashboard"]


def test_reports_recipients_override(fake_spark):
    calls = []
    run_reports.ReportsRunner.main(["--run-date", PERIOD_END_SATURDAY, "--step", "finance_margin",
                                    "--recipients", "ava.testerson@example.com", "--no-distribute"],
                                   class_loader=loader(calls))
    params = calls[0][1]
    assert params["recipients"] == "ava.testerson@example.com" and params["distribute"] == "false"
    assert params["report_name"] == "finance_margin"
    with pytest.raises(ValueError):
        run_reports.parse_recipients("not-an-address")
    assert run_reports.schedule_due("period_end", datetime.date(2024, 2, 3))
    assert sr.skipped_outcome("reports", "promo", "x").status == STATUS_SKIPPED
