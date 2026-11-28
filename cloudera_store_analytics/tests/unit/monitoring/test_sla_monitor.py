"""Tests for store_analytics.monitoring.sla_monitor (beeline and alerting are faked)."""
import datetime

import pytest

from sa_testkit.fakes import FakeAlertManager
from sa_testkit.spark_helpers import stub_job_io, table_df
from store_analytics.common import hive_utils
from store_analytics.common.config_loader import JobConfig
from store_analytics.common.constants import STATUS_PARTIAL, STATUS_SKIPPED, STATUS_SUCCESS
from store_analytics.common.exceptions import ConfigError, ExternalCommandError
from store_analytics.common.table_registry import Tables
from store_analytics.monitoring import sla_monitor
from store_analytics.monitoring.sla_monitor import SlaMonitorJob

RUN_DATE = datetime.date(2024, 1, 15)
DAY = "2024-01-15"

SLA = {
    "timezone": "UTC",
    "grace_minutes": 0,
    "pipelines": {
        "daily_sales": {"schedule": "daily", "expected_start": "02:30", "expected_end": "06:30",
                        "max_duration_minutes": 240, "severity": "CRITICAL",
                        "jobs": ["ingest_pos_transactions", "stage_pos_transactions", "build_fact_sales"]},
        "customer_360": {"schedule": "daily", "expected_start": "05:30", "expected_end": "08:00",
                         "severity": "WARN", "jobs": ["score_churn", "mart_customer_360"]},
        "market_basket": {"schedule": "weekly", "expected_start": "18:00", "day_offset": 0,
                          "expected_end": "23:59", "severity": "INFO", "jobs": ["feat_basket_affinity"]},
    },
    "jobs": {"build_fact_sales": {"max_duration_minutes": 30}},
}


@pytest.fixture
def sla_config(job_config):
    data = job_config.as_dict()
    data["sla"] = SLA
    return JobConfig(data, env="dev")


def run(run_id, job, status, start, end=None, load=None, error=None):
    return {"run_id": run_id, "job_name": job, "status": status, "run_date": DAY,
            "start_ts": "2024-01-16 %s:00" % start, "end_ts": "2024-01-16 %s:00" % end if end else None,
            "load_ts": "2024-01-16 %s:00" % (load or end or start), "run_dt": "2024-01-16",
            "error_message": error, "metrics": {}}


@pytest.fixture
def run_log(spark):
    rows = [
        run("ing-1", "ingest_pos_transactions", "RUNNING", "02:25"),
        run("ing-1", "ingest_pos_transactions", "SUCCESS", "02:25", "02:50"),
        run("stg-1", "stage_pos_transactions", "FAILED", "02:55", "03:00", error="PartitionNotFoundError"),
        run("stg-2", "stage_pos_transactions", "SUCCESS", "03:30", "03:50"),
        run("fact-1", "build_fact_sales", "SUCCESS", "04:00", "07:10"),
        run("churn-1", "score_churn", "FAILED", "05:00", "05:20", error="ModelLoadError: churn_gbt 4.2.0"),
        dict(run("old-1", "build_fact_sales", "SUCCESS", "03:00", "03:20"), run_date="2024-01-14"),
    ]
    return table_df(spark, Tables.AUDIT_JOB_RUN_LOG, rows)


@pytest.fixture
def beeline(monkeypatch):
    calls = {"queries": [], "files": []}

    def fake_query(query, config=None, hivevars=None):
        calls["queries"].append(query)
        return calls.get("existing", [])

    def fake_run(sql_file=None, query=None, hivevars=None, config=None, dry_run=False):
        with open(sql_file) as handle:
            calls["files"].append(handle.read())
        return ""

    monkeypatch.setattr(hive_utils, "beeline_query", fake_query)
    monkeypatch.setattr(hive_utils, "run_beeline", fake_run)
    return calls


def make_job(spark, config, run_log, params):
    job = SlaMonitorJob(spark, config, RUN_DATE, params=params)
    stub_job_io(job, {Tables.AUDIT_JOB_RUN_LOG: run_log})
    job._alerts = FakeAlertManager(config)
    return job


def test_helpers():
    assert sla_monitor.parse_hhmm("06:30") == datetime.time(6, 30)
    with pytest.raises(ConfigError):
        sla_monitor.parse_hhmm("6.30")
    start, end = sla_monitor.deadlines({"expected_start": "22:00", "expected_end": "01:30"}, RUN_DATE)
    assert start == datetime.datetime(2024, 1, 16, 22, 0) and end == datetime.datetime(2024, 1, 17, 1, 30)
    start, _ = sla_monitor.deadlines({"expected_start": "18:00", "day_offset": 0}, RUN_DATE)
    assert start == datetime.datetime(2024, 1, 15, 18, 0)
    assert sla_monitor.schedule_applies("daily", RUN_DATE)
    assert not sla_monitor.schedule_applies("weekly", RUN_DATE)
    assert sla_monitor.schedule_applies("weekly", datetime.date(2024, 1, 20))
    assert sla_monitor.schedule_applies("monthly", datetime.date(2024, 1, 31))
    assert sla_monitor.schedule_applies("period_end", datetime.date(2024, 2, 3))
    with pytest.raises(ConfigError):
        sla_monitor.schedule_applies("hourly", RUN_DATE)
    assert sla_monitor.make_breach_id(DAY, "daily_sales", None, "LATE_END") == \
        sla_monitor.make_breach_id(DAY, "daily_sales", None, "LATE_END")


def test_breach_insert_sql_escapes_and_types():
    breach = {"breach_id": "abc", "pipeline": "daily_sales", "job_name": None, "sla_type": "LATE_END",
              "expected_ts": datetime.datetime(2024, 1, 16, 6, 30), "actual_ts": None, "delay_minutes": 40,
              "severity": "CRITICAL", "notified_channels": ["EMAIL", "PAGERDUTY"], "ticket_ref": "OPS-1'2",
              "resolved_flag": False, "load_ts": datetime.datetime(2024, 1, 16, 7, 10)}
    sql = sla_monitor.build_breach_insert_sql([breach, dict(breach, breach_id="def")], DAY)
    assert "INSERT INTO TABLE synth_audit.sla_breach_log PARTITION (sla_dt='2024-01-15')" in sql
    assert "CAST('2024-01-16 06:30:00' AS TIMESTAMP)" in sql and "CAST(NULL AS TIMESTAMP)" in sql
    assert "array('EMAIL', 'PAGERDUTY')" in sql and "'OPS-1\\'2'" in sql and "false" in sql
    assert sql.count("UNION ALL") == 1 and "DbTxnManager" in sql
    assert sla_monitor.build_breach_insert_sql([], DAY) is None


def test_detects_and_logs_breaches(spark, sla_config, run_log, beeline):
    job = make_job(spark, sla_config, run_log, {"as_of_ts": "2024-01-16 09:00:00"})
    result = job.run()
    assert result.status == STATUS_PARTIAL, result.error
    found = sorted((b["pipeline"], b["job_name"] or "*", b["sla_type"]) for b in job.breaches)
    assert found == [
        ("customer_360", "*", "LATE_END"),
        ("customer_360", "mart_customer_360", "NOT_RUN"),
        ("customer_360", "score_churn", "JOB_FAILED"),
        ("daily_sales", "*", "DURATION"),
        ("daily_sales", "*", "LATE_END"),
        ("daily_sales", "build_fact_sales", "DURATION"),
    ]
    late = [b for b in job.breaches if b["pipeline"] == "daily_sales" and b["sla_type"] == "LATE_END"][0]
    assert late["delay_minutes"] == 40 and late["actual_ts"] == datetime.datetime(2024, 1, 16, 7, 10)
    assert late["notified_channels"] == ["EMAIL", "PAGERDUTY"]
    assert sorted(n["severity"] for n in job._alerts.notifications) == ["CRITICAL", "WARN", "WARN"]
    assert len(beeline["files"]) == 1 and beeline["files"][0].count("SELECT '") == 6
    assert "sla_dt = '2024-01-15'" in beeline["queries"][0]
    assert result.metrics["breaches.late_end"] == 2 and result.metrics["breaches_new"] == 6


def test_known_breaches_are_not_reinserted(spark, sla_config, run_log, beeline):
    beeline["existing"] = [{"breach_id": sla_monitor.make_breach_id(DAY, p, j, t)} for p, j, t in (
        ("daily_sales", None, "LATE_END"), ("daily_sales", None, "DURATION"),
        ("daily_sales", "build_fact_sales", "DURATION"))]
    job = make_job(spark, sla_config, run_log, {"as_of_ts": "2024-01-16 09:00:00", "pipelines": "daily_sales"})
    result = job.run()
    assert result.status == STATUS_SUCCESS
    assert job.breaches == [] and beeline["files"] == [] and job._alerts.notifications == []
    assert result.metrics["breaches_known"] == 3


def test_beeline_read_failure_treats_breaches_as_new(spark, sla_config, run_log, beeline, monkeypatch):
    def broken(query, config=None, hivevars=None):
        raise ExternalCommandError("beeline exited with code 2", cmd=["beeline"], returncode=2)
    monkeypatch.setattr(hive_utils, "beeline_query", broken)
    job = make_job(spark, sla_config, run_log, {"as_of_ts": "2024-01-16 09:00:00", "pipelines": "customer_360",
                                                "notify": "false"})
    assert job.run().status == STATUS_SUCCESS
    assert len(job.breaches) == 3 and all(b["notified_channels"] == ["LOG"] for b in job.breaches)
    assert len(beeline["files"]) == 1


def test_before_deadlines_nothing_is_flagged(spark, sla_config, run_log, beeline):
    job = make_job(spark, sla_config, run_log, {"as_of_ts": "2024-01-16 02:10:00"})
    result = job.run()
    assert result.status == STATUS_SUCCESS and result.metrics["breaches_found"] == 0
    assert beeline["queries"] == []


def test_as_of_before_business_date_skips(spark, sla_config, run_log, beeline):
    job = make_job(spark, sla_config, run_log, {"as_of_ts": "2024-01-10 09:00:00"})
    assert job.run().status == STATUS_SKIPPED


def test_dry_run_renders_without_beeline(spark, sla_config, run_log, beeline):
    job = SlaMonitorJob(spark, sla_config, RUN_DATE, dry_run=True,
                        params={"as_of_ts": "2024-01-16 09:00:00", "pipelines": "customer_360", "notify": "false"})
    stub_job_io(job, {Tables.AUDIT_JOB_RUN_LOG: run_log})
    assert job.run().status == STATUS_SUCCESS
    assert beeline["files"] == [] and len(job.breaches) == 3
