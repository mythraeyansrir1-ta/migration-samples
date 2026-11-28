"""Unit tests for reporting.finance_margin_report."""
import datetime

import pytest

from sa_testkit.spark_helpers import drop_tables, materialize_tables, stub_job_io, table_df
from store_analytics.common.table_registry import Tables
from store_analytics.reporting.finance_margin_report import FinanceMarginReportJob

pytestmark = pytest.mark.spark

PERIOD_END = datetime.date(2024, 2, 3)  # last day of FY2023P12


def _row(period, region, dept, category, channel, net, gross_margin, funding=0.0, shrink=0.0, ly_pct=30.0,
         store_format="SUPER"):
    net_margin = gross_margin + funding - shrink
    return {"region_cd": region, "store_format": store_format, "dept_cd": dept, "category_cd": category,
            "channel": channel, "gross_sales_amt": net * 1.1, "discount_amt": net * 0.1, "net_sales_amt": net,
            "returns_amt": net * 0.03, "cogs_amt": net - gross_margin, "gross_margin_amt": gross_margin,
            "gross_margin_pct": gross_margin / net * 100, "promo_funding_amt": funding, "shrink_proxy_amt": shrink,
            "net_margin_amt": net_margin, "net_margin_pct": net_margin / net * 100, "ly_net_margin_pct": ly_pct,
            "margin_bps_change": int(round((net_margin / net * 100 - ly_pct) * 100)), "fiscal_period_id": period}


def _rows():
    return [
        _row("FY2023P12", "R01", "D10", "C1010", "STORE", 10000.0, 3300.0, funding=200.0, shrink=100.0, ly_pct=33.0),
        _row("FY2023P12", "R01", "D30", "C3010", "STORE", 5000.0, 1000.0, ly_pct=27.0),
        _row("FY2023P12", "R02", "D10", "C1020", "WEB", 4000.0, 1400.0, funding=50.0, ly_pct=34.0),
        _row("FY2023P12", "R04", "D40", "C4010", "STORE", 2000.0, 700.0, shrink=40.0, ly_pct=33.0,
             store_format="HYPER"),
        _row("FY2023P11", "R01", "D10", "C1010", "STORE", 9000.0, 2700.0),
        _row("FY2023P11", "R02", "D10", "C1020", "WEB", 3000.0, 900.0),
    ]


@pytest.fixture
def margin_df(spark):
    return table_df(spark, Tables.MART_MARGIN_SUMMARY, _rows())


@pytest.fixture
def margin_table(spark, margin_df):
    materialize_tables(spark, {Tables.MART_MARGIN_SUMMARY: margin_df})
    yield
    drop_tables(spark, [Tables.MART_MARGIN_SUMMARY])


def _job(spark, job_config, tmp_path, margin_df, run_date=PERIOD_END, **params):
    base = {"local_output_dir": str(tmp_path), "export_to_hdfs": "false", "distribute": "false"}
    base.update(params)
    job = FinanceMarginReportJob(spark, job_config, run_date, params=base)
    stub_job_io(job, {Tables.MART_MARGIN_SUMMARY: margin_df})
    return job


def test_drilldown_sql_without_selection(spark, job_config, tmp_path, margin_df):
    sql = _job(spark, job_config, tmp_path, margin_df).drilldown_sql("FY2023P12")
    assert "FROM synth_mart.margin_summary" in sql
    assert "WHERE fiscal_period_id = 'FY2023P12'\n" in sql


def test_drilldown_sql_with_analyst_selection(spark, job_config, tmp_path, margin_df):
    job = _job(spark, job_config, tmp_path, margin_df, region="R01", category="C1010, C3010", channel="STORE")
    sql = job.drilldown_sql("FY2023P12")
    assert ("WHERE fiscal_period_id = 'FY2023P12' AND region_cd = 'R01' AND category_cd IN ('C1010', 'C3010') "
            "AND channel = 'STORE'") in sql


def test_previous_period(spark, job_config, tmp_path, margin_df):
    job = _job(spark, job_config, tmp_path, margin_df)
    assert job.period_id == "FY2023P12"
    assert job.previous_period_id() == "FY2023P11"


def test_build_report(spark, job_config, tmp_path, margin_df, margin_table):
    document = _job(spark, job_config, tmp_path, margin_df).build_report()
    assert document.metadata["fiscal_period_id"] == "FY2023P12"
    kpis = dict((k["label"], k) for k in document.kpis)
    assert kpis["Net sales"]["value"] == pytest.approx(21000.0)
    assert kpis["Gross margin"]["value"] == pytest.approx(6400.0 / 21000 * 100)
    assert kpis["Gross margin"]["status"] == "AMBER"  # 30.5 % against the 31 % target
    regions = dict((r["region_cd"], r) for r in document.table("by_region").rows)
    assert regions["R01"]["net_margin_amt"] == pytest.approx(4400.0)
    assert regions["R01"]["margin_status"] == "RED"  # 28.67 % gross margin, below 95 % of the 31 % target
    assert regions["R02"]["margin_status"] == "GREEN"
    bridge = dict((r["region_cd"], r) for r in document.table("margin_bridge").rows)
    assert bridge["R01"]["shrink_proxy_amt"] == pytest.approx(-100.0)
    assert bridge["R01"]["other_amt"] == pytest.approx(0.0)
    assert bridge["R01"]["prev_period_net_margin_pct"] == pytest.approx(30.0)
    assert bridge["R04"]["prev_period_net_margin_pct"] is None
    eroded = [(r["category_cd"], r["margin_bps_change"]) for r in document.table("margin_erosion").rows]
    assert eroded == [("C3010", -700)]
    drill = document.table("drilldown").rows
    assert {r["category_cd"] for r in drill} == {"C1010", "C3010", "C1020", "C4010"}


def test_drilldown_respects_region(spark, job_config, tmp_path, margin_df, margin_table):
    job = _job(spark, job_config, tmp_path, margin_df, region="R02")
    table = job.drilldown("FY2023P12")
    assert [r["region_cd"] for r in table.rows] == ["R02"]
    assert "region=R02" in table.title


def test_run_gated_on_period_end(spark, job_config, tmp_path, margin_df, margin_table):
    assert _job(spark, job_config, tmp_path, margin_df, run_date=datetime.date(2024, 1, 15)).run().status == "SKIPPED"
    result = _job(spark, job_config, tmp_path, margin_df).run()
    assert result.status == "SUCCESS", result.error
    assert result.metrics["fiscal_period_id"] == "FY2023P12"


def test_empty_period_skips(spark, job_config, tmp_path, margin_df):
    job = _job(spark, job_config, tmp_path, margin_df, fiscal_period_id="FY2022P01")
    assert job.run().status == "SKIPPED"
