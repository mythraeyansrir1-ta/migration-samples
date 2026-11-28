"""Unit tests for reporting.exec_dashboard_export (dashboard export and Tableau refresh)."""
import datetime
import json

import pytest

from sa_testkit.fakes import FakeRequestsSession
from sa_testkit.spark_helpers import stub_job_io, table_df
from store_analytics.common import impala_utils
from store_analytics.common.table_registry import Tables
from store_analytics.reporting import exec_dashboard_export
from store_analytics.reporting.exec_dashboard_export import (
    API_KEY_HEADER_NAME,
    ExecDashboardExportJob,
    TableauClient,
    TableauExtractRefreshJob,
)

pytestmark = pytest.mark.spark

RUN_DATE = datetime.date(2024, 1, 15)
DASH_URL = "https://dash-api-dev.synthmart.example/v1/kpi-snapshots"
TABLEAU = "https://tableau-dev.synthmart.example/api/3.4"  # config/environments/dev.yaml


def _kpi(report_dt, group, name, value, target, rag, region="ALL", channel="ALL", detail=None):
    return {"kpi_group": group, "kpi_name": name, "region_cd": region, "channel": channel, "kpi_value": value,
            "kpi_value_ly": value * 0.97, "kpi_target": target, "variance_to_target_pct": (value / target - 1) * 100,
            "yoy_change_pct": 3.0, "status_rag": rag, "kpi_detail": detail or {}, "report_dt": report_dt}


def _kpi_rows():
    return [
        _kpi("2024-01-14", "SALES", "net_sales_growth_pct", 2.0, 3.5, "RED"),
        _kpi("2024-01-15", "SALES", "net_sales_growth_pct", 4.1, 3.5, "GREEN", detail={"net_amt": "1250000.00"}),
        _kpi("2024-01-15", "MARGIN", "gross_margin_pct", 29.0, 31.0, "RED", detail={"cogs_amt": "880000.00"}),
        _kpi("2024-01-15", "INVENTORY", "stockout_rate_pct", 4.1, 4.0, "AMBER"),
        _kpi("2024-01-15", "SALES", "net_sales_growth_pct", 1.0, 3.5, "RED", region="R02", channel="STORE",
             detail={"stores": "312"}),
    ]


@pytest.fixture
def kpi_df(spark):
    return table_df(spark, Tables.MART_EXEC_KPI_DASHBOARD, _kpi_rows())


def _job(spark, job_config, tmp_path, kpi_df, **params):
    base = {"local_output_dir": str(tmp_path), "export_to_hdfs": "false", "distribute": "false",
            "publish_api": "false", "engine": "spark"}
    base.update(params)
    job = ExecDashboardExportJob(spark, job_config, RUN_DATE, params=base)
    job.captured = stub_job_io(job, {Tables.MART_EXEC_KPI_DASHBOARD: kpi_df})
    return job


def test_api_key_header_name_constant():
    assert API_KEY_HEADER_NAME == "X-Tableau-Auth"


def test_spark_engine_scorecard(spark, job_config, tmp_path, kpi_df):
    job = _job(spark, job_config, tmp_path, kpi_df)
    rows = job.scorecard_rows()
    assert {r["report_dt"] for r in rows} == {"2024-01-15"}
    assert [r["status_sort"] for r in rows] == sorted(r["status_sort"] for r in rows)
    document = job.build_report()
    assert document.metadata["report_dt"] == "2024-01-15"
    assert len(document.table("chain_scorecard")) == 3
    red = document.table("red_kpis").rows
    assert {r["kpi_name"] for r in red} == {"gross_margin_pct", "net_sales_growth_pct"}
    assert "cogs_amt=880000.00" in [r["detail"] for r in red if r["kpi_name"] == "gross_margin_pct"][0]
    snapshot = job.snapshot
    assert snapshot["status_counts"] == {"RED": 2, "AMBER": 1, "GREEN": 1}
    sales = snapshot["groups"]["SALES"]
    assert {s["region_cd"]: s["kpi_detail"] for s in sales}["R02"] == {"stores": "312"}


def test_impala_engine_takes_detail_from_table(spark, job_config, tmp_path, kpi_df, monkeypatch):
    queries = []

    def fake_query(query, config=None, dry_run=False, delimited=False):
        queries.append(query)
        header = ["kpi_group", "kpi_name", "region_cd", "channel", "kpi_value", "kpi_value_ly", "kpi_target",
                  "variance_to_target_pct", "yoy_change_pct", "status_rag", "status_sort", "report_dt"]
        rows = [["MARGIN", "gross_margin_pct", "ALL", "ALL", "29.0", "28.1", "31.0", "-6.45", "3.0", "RED", "1",
                 "2024-01-15"],
                ["SALES", "net_sales_growth_pct", "ALL", "ALL", "4.1", "3.98", "3.5", "17.1", "3.0", "GREEN", "3",
                 "2024-01-15"]]
        return "\n".join("\t".join(r) for r in [header] + rows)

    monkeypatch.setattr(impala_utils, "run_impala_query", fake_query)
    job = _job(spark, job_config, tmp_path, kpi_df, engine="impala")
    document = job.build_report()
    assert "FROM synth_mart.v_exec_kpi_latest" in queries[0]
    assert "kpi_detail" not in queries[0]
    assert "ORDER BY status_sort ASC" in queries[0]
    margin = [r for r in document.table("chain_scorecard").rows if r["kpi_name"] == "gross_margin_pct"][0]
    assert margin["kpi_value"] == pytest.approx(29.0)
    assert job.snapshot["groups"]["MARGIN"][0]["kpi_detail"] == {"cogs_amt": "880000.00"}
    assert job.captured.reads == [(Tables.MART_EXEC_KPI_DASHBOARD, "report_dt = '2024-01-15'",
                                   ("kpi_group", "kpi_name", "region_cd", "channel", "kpi_detail"))]


def test_stale_kpis_fail_unless_forced(spark, job_config, tmp_path, kpi_df):
    job = ExecDashboardExportJob(spark, job_config, datetime.date(2024, 1, 20),
                                 params={"engine": "spark", "distribute": "false", "export_to_hdfs": "false",
                                         "publish_api": "false", "local_output_dir": str(tmp_path)})
    stub_job_io(job, {Tables.MART_EXEC_KPI_DASHBOARD: kpi_df})
    assert job.run().status == "FAILED"
    job.params["force"] = "true"
    job.snapshot = None
    assert job.run().status == "SUCCESS"


def test_publish_snapshot_to_api_and_hdfs(spark, job_config, tmp_path, kpi_df, fake_hdfs, monkeypatch):
    monkeypatch.setenv("SA_SECRET_DASHBOARD_API_TOKEN", "test-dashboard-token")
    session = FakeRequestsSession()
    session.add_response("POST", DASH_URL, status_code=201)
    job = _job(spark, job_config, tmp_path, kpi_df, publish_api="true", export_to_hdfs="true")
    job.http = session
    result = job.run()
    assert result.status == "SUCCESS", result.error
    assert result.metrics["api_status"] == 201
    assert result.metrics["red_kpis"] == 2
    call = session.last_call
    assert call.kwargs["headers"]["Authorization"] == "Bearer test-dashboard-token"
    assert json.loads(call.kwargs["data"])["report_dt"] == "2024-01-15"
    stored = json.loads(fake_hdfs.read_file("/data/synthmart/exports/exec_dashboard/20240115/kpi_snapshot.json"))
    assert stored["snapshot_id"] == "exec_dashboard-20240115"


def test_publish_failure_is_partial(spark, job_config, tmp_path, kpi_df, fake_hdfs, monkeypatch):
    monkeypatch.setattr(exec_dashboard_export.time, "sleep", lambda s: None)
    session = FakeRequestsSession()
    session.add_response("POST", DASH_URL, status_code=503)
    job = _job(spark, job_config, tmp_path, kpi_df, publish_api="true")
    job.http = session
    result = job.run()
    assert result.status == "PARTIAL"
    assert len(session.calls) == 3


# -------------------------------------------------------------------------------------------
# Tableau
# -------------------------------------------------------------------------------------------
def _tableau_session(second_finish="0"):
    session = FakeRequestsSession()
    session.add_response("POST", TABLEAU + "/auth/signin",
                         json_data={"credentials": {"token": "session-token", "site": {"id": "site-1"}}})
    session.add_response("GET", TABLEAU + "/sites/site-1/datasources", match="prefix", json_data={
        "datasources": {"datasource": [{"name": "SynthMart Executive KPIs", "id": "ds1"},
                                       {"name": "SynthMart KPI Regional Detail", "id": "ds2"}]}})
    session.add_response("POST", TABLEAU + "/sites/site-1/datasources/ds1/refresh", json_data={"job": {"id": "j1"}})
    session.add_response("POST", TABLEAU + "/sites/site-1/datasources/ds2/refresh", json_data={"job": {"id": "j2"}})
    session.add_response("GET", TABLEAU + "/sites/site-1/jobs/j1", json_data={"job": {"finishCode": "0"}})
    session.add_response("GET", TABLEAU + "/sites/site-1/jobs/j2", json_data={"job": {}}, times=1)
    session.add_response("GET", TABLEAU + "/sites/site-1/jobs/j2", json_data={"job": {"finishCode": second_finish}})
    session.add_response("POST", TABLEAU + "/auth/signout", status_code=204, text="")
    return session


def _tableau_job(spark, job_config, kpi_df, session):
    job = TableauExtractRefreshJob(spark, job_config, RUN_DATE, params={})
    stub_job_io(job, {Tables.MART_EXEC_KPI_DASHBOARD: kpi_df})
    job.http = session
    job.sleep = lambda seconds: None
    return job


def test_tableau_refresh_success(spark, job_config, kpi_df):
    session = _tableau_session()
    result = _tableau_job(spark, job_config, kpi_df, session).run()
    assert result.status == "SUCCESS", result.error
    assert result.metrics["refreshed"] == 2
    signin = session.calls[0]
    body = json.loads(signin.kwargs["data"])
    assert body["credentials"]["site"]["contentUrl"] == job_config.get("tableau.site")
    assert API_KEY_HEADER_NAME not in signin.kwargs["headers"]
    assert all(c.kwargs["headers"][API_KEY_HEADER_NAME] == "session-token" for c in session.calls[1:])
    assert session.calls[-1].url.endswith("/auth/signout")


def test_tableau_refresh_partial_and_failed(spark, job_config, kpi_df):
    result = _tableau_job(spark, job_config, kpi_df, _tableau_session(second_finish="1")).run()
    assert result.status == "PARTIAL"
    assert result.metrics["refresh.SynthMart KPI Regional Detail"] == "FAILED"


def test_tableau_requires_todays_partition(spark, job_config):
    empty = table_df(spark, Tables.MART_EXEC_KPI_DASHBOARD, [])
    result = _tableau_job(spark, job_config, empty, FakeRequestsSession()).run()
    assert result.status == "FAILED"
    assert "no rows" in result.error


def test_tableau_client_wait_timeout():
    session = FakeRequestsSession()
    session.add_response("GET", "https://tableau.synthmart.example/api/3.4/sites/s/jobs/j", json_data={"job": {}})
    client = TableauClient("https://tableau.synthmart.example", "3.4", "retail", "svc", "secret", session=session)
    client.site_id = "s"
    assert client.wait_for_job("j", poll_seconds=10, max_wait_seconds=30, sleep=lambda s: None) == "TIMEOUT"
