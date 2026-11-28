"""Tests for store_analytics.monitoring.job_metrics_collector."""
import datetime
import json

import pytest

from sa_testkit.fakes import FakeAlertManager
from sa_testkit.spark_helpers import stub_job_io, table_df
from store_analytics.common.constants import STATUS_SKIPPED, STATUS_SUCCESS
from store_analytics.common.metrics_publisher import MetricsPublisher
from store_analytics.common.table_registry import Tables
from store_analytics.monitoring import alerting
from store_analytics.monitoring.job_metrics_collector import JobMetricsCollector, JobMetricsJob, rows_written

RUN_DATE = datetime.date(2024, 1, 15)


def _record(run_id, job, pipeline, status, run_date, start, seconds, metrics=None, yarn=None):
    start_ts = datetime.datetime.strptime(start, "%Y-%m-%d %H:%M")
    end_ts = start_ts + datetime.timedelta(seconds=seconds) if seconds is not None else None
    return {"run_id": run_id, "job_name": job, "pipeline": pipeline, "status": status, "run_date": run_date,
            "start_ts": start_ts, "end_ts": end_ts, "duration_sec": seconds, "metrics": metrics or {},
            "yarn_app_id": yarn, "load_ts": end_ts or start_ts, "run_dt": start_ts.strftime("%Y-%m-%d")}


@pytest.fixture
def run_log(spark):
    rows = []
    for offset in range(1, 7):
        day = RUN_DATE - datetime.timedelta(days=offset)
        start = (day + datetime.timedelta(days=1)).strftime("%Y-%m-%d") + " 04:00"
        rows.append(_record("fs-%d" % offset, "build_fact_sales", "daily_sales", "SUCCESS", day.isoformat(), start,
                            1800 + offset * 10))
    rows += [
        _record("fs-0", "build_fact_sales", "daily_sales", "SUCCESS", "2024-01-15", "2024-01-16 04:00", 4000,
                {"rows_written.synth_core.fact_sales_line": "120", "rows_written.synth_core.fact_sales_txn": "40",
                 "late_lines": "3"}, yarn="application_1705300000000_0042"),
        _record("st-1", "stage_pos_transactions", "daily_sales", "FAILED", "2024-01-15", "2024-01-16 02:40", 300),
        _record("st-2", "stage_pos_transactions", "daily_sales", "SUCCESS", "2024-01-15", "2024-01-16 03:10", 600,
                {"rows_written.synth_stage.stg_pos_transactions": "54"}),
        _record("c-1", "score_churn", "customer_360", "PARTIAL", "2024-01-15", "2024-01-16 05:00", 900),
        dict(_record("c-1", "score_churn", "customer_360", "RUNNING", "2024-01-15", "2024-01-16 05:00", None),
             load_ts=datetime.datetime(2024, 1, 16, 5, 0)),
    ]
    return table_df(spark, Tables.AUDIT_JOB_RUN_LOG, rows)


def _reader(frame):
    return lambda name, flt=None: frame.where(flt) if flt else frame


def test_rows_written():
    assert rows_written({"rows_written.a": "10", "rows_written.b": 5, "late_lines": "7", "rows_written.c": "x"}) == 15


def test_daily_summary_and_rollup(spark, job_config, run_log):
    collector = JobMetricsCollector(spark, job_config, read_table_fn=_reader(run_log))
    summary = collector.daily_summary(RUN_DATE)
    by_job = dict((r["job_name"], r) for r in summary)
    assert sorted(by_job) == ["build_fact_sales", "score_churn", "stage_pos_transactions"]
    assert by_job["build_fact_sales"]["rows_written"] == 160 and by_job["build_fact_sales"]["duration_sec"] == 4000
    assert by_job["stage_pos_transactions"]["status"] == "SUCCESS"
    assert by_job["stage_pos_transactions"]["attempts"] == 2 and by_job["stage_pos_transactions"]["failed_attempts"] == 1
    assert by_job["score_churn"]["status"] == "PARTIAL"     # final record wins over RUNNING
    rollup = collector.pipeline_rollup(summary)
    assert rollup["daily_sales"]["jobs"] == 2 and rollup["daily_sales"]["succeeded"] == 2
    assert rollup["customer_360"]["partial"] == 1
    assert rollup["daily_sales"]["wall_clock_min"] == round((50 * 60 + 4000) / 60.0, 1)   # 03:10 -> 05:06:40


def test_baselines_and_regressions(spark, job_config, run_log):
    collector = JobMetricsCollector(spark, job_config, read_table_fn=_reader(run_log))
    baselines = collector.runtime_baselines(RUN_DATE, days=28)
    assert baselines["build_fact_sales"]["runs"] == 6
    assert 1810 <= baselines["build_fact_sales"]["p50_sec"] <= baselines["build_fact_sales"]["p90_sec"] <= 1860
    summary = collector.daily_summary(RUN_DATE)
    regressions = collector.detect_regressions(summary, baselines)
    assert [r["job_name"] for r in regressions] == ["build_fact_sales"]
    assert regressions[0]["ratio"] > 2
    assert collector.detect_regressions(summary, baselines, min_baseline_runs=10) == []


def test_publish_gauges(job_config):
    config = job_config.with_overrides({"metrics.enabled": True})
    publisher = MetricsPublisher(config, dry_run=True)
    summary = [{"job_name": "build_fact_sales", "duration_sec": 4000, "attempts": 1, "rows_written": 160,
                "status": "SUCCESS", "memory_gb_hours": 12.5}]
    rollup = {"daily_sales": {"jobs": 1, "succeeded": 1, "failed": 0, "partial": 0, "rows_written": 160,
                              "wall_clock_min": 66.7}}
    sent = JobMetricsCollector.publish(publisher, RUN_DATE, summary, rollup)
    assert sent == 11


def test_attach_yarn_usage(job_config):
    class Monitor(object):
        def app_resource_usage(self, app_id):
            if app_id.endswith("0042"):
                return {"memory_gb_hours": 20.0, "vcore_hours": 8.0}
            raise RuntimeError("RM unreachable")
    summary = [{"yarn_app_id": "application_1_0042"}, {"yarn_app_id": "application_1_0043"}, {"yarn_app_id": None}]
    found = JobMetricsCollector(None, job_config, read_table_fn=lambda *a: None,
                                yarn_monitor=Monitor()).attach_yarn_usage(summary)
    assert found == 1 and summary[0]["memory_gb_hours"] == 20.0 and "RM unreachable" in summary[1]["yarn_error"]


def test_job_exports_and_notifies(spark, job_config, run_log, fake_hdfs, monkeypatch):
    fake_alerts = FakeAlertManager()
    monkeypatch.setattr(alerting, "AlertManager", lambda config, dry_run=False: fake_alerts)
    job = JobMetricsJob(spark, job_config, RUN_DATE)
    stub_job_io(job, {Tables.AUDIT_JOB_RUN_LOG: run_log})
    result = job.run()
    assert result.status == STATUS_SUCCESS, result.error
    assert result.metrics["jobs"] == 3 and result.metrics["regressions"] == 1 and result.metrics["retried_jobs"] == 1
    payload = json.loads(fake_hdfs.read_file(result.metrics["export_path"]))
    assert payload["business_date"] == "2024-01-15" and len(payload["jobs"]) == 3
    assert result.metrics["export_path"].endswith("/job_metrics/20240115/job_metrics_20240115.json")
    assert fake_alerts.webhooks and "build_fact_sales" in fake_alerts.webhooks[0]


def test_job_skips_without_runs(spark, job_config, run_log):
    job = JobMetricsJob(spark, job_config, datetime.date(2023, 6, 1))
    stub_job_io(job, {Tables.AUDIT_JOB_RUN_LOG: run_log})
    assert job.run().status == STATUS_SKIPPED
