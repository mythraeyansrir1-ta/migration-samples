"""Tests for store_analytics.monitoring.audit_report.AuditReportJob."""
import datetime
import json

import pytest

from sa_testkit.fakes import FakeAlertManager
from sa_testkit.spark_helpers import stub_job_io, table_df
from store_analytics.common import hive_utils
from store_analytics.common.constants import STATUS_SUCCESS
from store_analytics.common.exceptions import ExternalCommandError
from store_analytics.common.table_registry import Tables
from store_analytics.monitoring import audit_report
from store_analytics.monitoring.audit_report import AuditReportJob, overall_rag

RUN_DATE = datetime.date(2024, 1, 15)
DAY = "2024-01-15"


def job_row(run_id, job, pipeline, status, start, end, seconds, metrics=None):
    return {"run_id": run_id, "job_name": job, "pipeline": pipeline, "status": status, "run_date": DAY,
            "start_ts": "2024-01-16 %s:00" % start, "end_ts": "2024-01-16 %s:00" % end, "duration_sec": seconds,
            "load_ts": "2024-01-16 %s:00" % end, "run_dt": "2024-01-16", "metrics": metrics or {}}


def dq_row(rule_id, table, severity, status, checked, check_dt=DAY):
    return {"check_id": "%s-%s-%s" % (rule_id, check_dt, checked), "run_id": "dq_checks-1", "rule_id": rule_id,
            "rule_type": "NOT_NULL", "table_name": table, "column_name": "txn_id", "severity": severity,
            "status": status, "observed_value": 1.0, "threshold_value": 0.0,
            "checked_ts": "%s %s:00" % (check_dt, checked), "check_dt": check_dt}


@pytest.fixture
def frames(spark):
    jobs = [job_row("a", "build_fact_sales", "daily_sales", "SUCCESS", "04:00", "05:00", 3600,
                    {"rows_written.synth_core.fact_sales_line": "120"}),
            job_row("b", "score_churn", "customer_360", "PARTIAL", "05:00", "05:20", 1200)]
    dq = [dq_row("fact_sales_line_vs_txn", Tables.FACT_SALES_LINE, "CRITICAL", "FAIL", "07:00"),
          dq_row("fact_sales_line_vs_txn", Tables.FACT_SALES_LINE, "CRITICAL", "PASS", "09:30"),
          dq_row("stg_pos_tender_values", Tables.STG_POS_TRANSACTIONS, "WARN", "WARN", "07:00"),
          dq_row("stg_pos_rows_min", Tables.STG_POS_TRANSACTIONS, "CRITICAL", "PASS", "07:00"),
          dict(dq_row("freshness.%s" % Tables.FACT_WEB_SESSIONS, Tables.FACT_WEB_SESSIONS, "WARN", "WARN", "08:00"),
               rule_type="PARTITION_FRESHNESS", column_name="session_dt"),
          dict(dq_row("model_drift.churn_gbt.score_psi", Tables.MART_CUSTOMER_MODEL_SCORES, "WARN", "WARN",
                      "08:30"), rule_type="MODEL_DRIFT", column_name="score")]
    recent = [dq_row("stg_pos_tender_values", Tables.STG_POS_TRANSACTIONS, "WARN", "FAIL", "07:00",
                     "2024-01-%02d" % d) for d in (11, 12, 13, 14)] + \
             [dq_row("stg_line_sku_format", Tables.STG_POS_LINE_ITEMS, "WARN", "FAIL", "07:00", "2024-01-14")]
    recon = [{"recon_id": "r1", "feed_name": "pos_transactions", "source_layer": "landing", "target_layer": "raw",
              "source_count": 54, "target_count": 54, "reject_count": 0, "variance": 0, "variance_pct": 0.0,
              "tolerance_pct": 0.0, "status": "PASS", "checked_ts": "2024-01-16 06:00:00", "business_dt": DAY},
             {"recon_id": "r2", "feed_name": "returns", "source_layer": "stage", "target_layer": "core",
              "source_count": 15, "target_count": 14, "reject_count": 0, "variance": -1, "variance_pct": 6.67,
              "tolerance_pct": 0.05, "status": "WARN", "checked_ts": "2024-01-16 06:00:00", "business_dt": DAY}]
    return {
        Tables.AUDIT_JOB_RUN_LOG: table_df(spark, Tables.AUDIT_JOB_RUN_LOG, jobs),
        Tables.AUDIT_DQ_CHECK_RESULTS: table_df(spark, Tables.AUDIT_DQ_CHECK_RESULTS, dq),
        Tables.V_DQ_FAILURES_RECENT: table_df(spark, Tables.AUDIT_DQ_CHECK_RESULTS, recent),
        Tables.AUDIT_ROW_COUNT_RECON: table_df(spark, Tables.AUDIT_ROW_COUNT_RECON, recon),
    }


@pytest.fixture
def alerts(monkeypatch):
    fake = FakeAlertManager()
    monkeypatch.setattr(audit_report, "AlertManager", lambda config, dry_run=False: fake)
    return fake


@pytest.fixture
def breaches(monkeypatch):
    rows = [{"pipeline": "daily_sales", "job_name": None, "sla_type": "LATE_END", "delay_minutes": "40",
             "severity": "WARN", "resolved_flag": "false", "ticket_ref": None}]
    queries = []

    def fake_query(query, config=None, hivevars=None):
        queries.append(query)
        return rows
    monkeypatch.setattr(hive_utils, "beeline_query", fake_query)
    return queries


def test_overall_rag_rules():
    ok_jobs = [{"job_name": "a", "status": "SUCCESS"}]
    assert overall_rag(ok_jobs, {"PASS": 3}, [], [], [])[0] == "GREEN"
    assert overall_rag(ok_jobs, {"PASS": 3, "WARN": 1}, [], [], [])[0] == "AMBER"
    assert overall_rag([{"job_name": "a", "status": "FAILED"}], {}, [], [], [])[0] == "RED"
    assert overall_rag(ok_jobs, {}, ["fact_sales_line_vs_txn"], [], [])[0] == "RED"
    critical_open = [{"severity": "CRITICAL", "resolved_flag": "false"}]
    assert overall_rag(ok_jobs, {}, [], [], critical_open)[0] == "RED"
    critical_resolved = [{"severity": "CRITICAL", "resolved_flag": "true"}]
    rag, reasons = overall_rag(ok_jobs, {}, [], [], critical_resolved)
    assert rag == "AMBER" and "1 SLA breach(es)" in reasons
    assert overall_rag(ok_jobs, {}, [], [{"status": "FAIL"}], [])[0] == "RED"


def test_report_job_end_to_end(spark, job_config, frames, alerts, breaches, fake_hdfs):
    job = AuditReportJob(spark, job_config, RUN_DATE, params={"recipients": "bi-leads@synthmart.example"})
    stub_job_io(job, frames)
    result = job.run()
    assert result.status == STATUS_SUCCESS, result.error
    report = job.report
    assert report["rag"] == "AMBER"                  # the re-run superseded the blocking FAIL
    assert report["dq"]["blocking_rules"] == []
    assert [r["rule_id"] for r in report["dq"]["families"]["rules"]] == ["stg_pos_tender_values"]
    assert [r["table_name"] for r in report["dq"]["families"]["freshness"]] == [Tables.FACT_WEB_SESSIONS]
    assert len(report["dq"]["families"]["model_drift"]) == 1 and result.metrics["stale_tables"] == 1
    assert [r["rule_id"] for r in report["dq"]["recurring"]] == ["stg_pos_tender_values"]
    assert report["dq"]["recurring"][0]["days_failing"] == 4
    assert [r["feed_name"] for r in report["reconciliation"]["outside_tolerance"]] == ["returns"]
    assert report["jobs"]["by_status"] == {"SUCCESS": 1, "PARTIAL": 1}
    assert "sla_dt = '2024-01-15'" in breaches[0]

    email = alerts.emails[0]
    assert email["subject"] == "[AMBER] Daily audit report 2024-01-15"
    assert email["recipients"] == ["bi-leads@synthmart.example"]
    assert "Overall status: AMBER" in email["html_body"] and "stg_pos_tender_values" in email["html_body"]
    name, content = email["attachments"][0]
    assert name == "dq_findings_20240115.csv"
    assert content.splitlines()[0].startswith("rule_id,rule_type") and len(content.splitlines()) == 4

    export_dir = result.metrics["export_dir"]
    assert export_dir.endswith("/audit_report/20240115")
    stored = json.loads(fake_hdfs.read_file(export_dir + "/audit_report_20240115.json"))
    assert stored["rag"] == "AMBER" and stored["business_date"] == DAY
    assert "<table" in fake_hdfs.read_file(export_dir + "/audit_report_20240115.html")
    assert result.metrics["sla_breaches"] == 1 and result.metrics["emailed"] is True


def test_red_when_blocking_rule_stands(spark, job_config, frames, alerts, breaches, fake_hdfs):
    dq = [dq_row("fact_sales_line_vs_txn", Tables.FACT_SALES_LINE, "CRITICAL", "FAIL", "07:00")]
    frames[Tables.AUDIT_DQ_CHECK_RESULTS] = table_df(spark, Tables.AUDIT_DQ_CHECK_RESULTS, dq)
    job = AuditReportJob(spark, job_config, RUN_DATE, params={"send_email": "false"})
    stub_job_io(job, frames)
    result = job.run()
    assert result.metrics["rag"] == "RED" and result.metrics["dq_blocking_rules"] == 1
    assert alerts.emails == []


def test_beeline_failure_does_not_break_report(spark, job_config, frames, alerts, fake_hdfs, monkeypatch):
    def broken(query, config=None, hivevars=None):
        raise ExternalCommandError("beeline exited with code 1", cmd=["beeline"], returncode=1)
    monkeypatch.setattr(hive_utils, "beeline_query", broken)
    job = AuditReportJob(spark, job_config, RUN_DATE)
    stub_job_io(job, frames)
    result = job.run()
    assert result.status == STATUS_SUCCESS and result.metrics["sla_breaches"] == 0


def test_split_check_families_and_csv():
    rows = [{"rule_id": "a", "rule_type": "NOT_NULL", "status": "FAIL"},
            {"rule_id": "b", "rule_type": "AVRO_SCHEMA", "status": "FAIL"},
            {"rule_id": "c", "rule_type": "MODEL_DRIFT", "status": "PASS"}]
    families = audit_report.split_check_families(rows)
    assert [r["rule_id"] for r in families["rules"]] == ["a"]
    assert [r["rule_id"] for r in families["schema_drift"]] == ["b"] and families["model_drift"] == []
    text = audit_report.rows_to_csv(rows[:1], columns=("rule_id", "status", "table_name"))
    assert text == "rule_id,status,table_name\na,FAIL,\n"
