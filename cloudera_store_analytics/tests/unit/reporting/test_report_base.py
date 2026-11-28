"""Unit tests for reporting.report_base (specs, SQL helpers, template) and reporting.report_formatter."""
import datetime
import json
import os
from decimal import Decimal

import pytest

from store_analytics.common.exceptions import ConfigError
from store_analytics.reporting import report_base
from store_analytics.reporting.report_base import (
    ReportJob,
    _validate_identifier,
    build_select,
    build_where,
    load_report_spec,
    report_names,
    sql_literal,
)
from store_analytics.reporting.report_formatter import (
    ReportDocument,
    ReportTable,
    format_value,
    json_value,
    render_html,
    render_outputs,
    safe_file_name,
    sheet_name,
    table_csv_text,
    table_from_frame,
)


# -------------------------------------------------------------------------------------------
# specs
# -------------------------------------------------------------------------------------------
def test_report_names_excludes_reserved_keys(job_config):
    names = report_names(job_config)
    assert "daily_sales" in names and "finance_margin" in names
    assert not set(names) & set(report_base.RESERVED_KEYS)


def test_load_report_spec_merges_defaults(job_config):
    spec = load_report_spec(job_config, "finance_margin")
    assert spec.schedule == "period_end"
    assert spec.sftp_target == "fin-share"
    assert "xlsx" in spec.formats
    assert spec.options["erosion_bps"] == 50
    weekly = load_report_spec(job_config, "weekly_category")
    assert weekly.engine == "spark"  # from reports.defaults


def test_load_report_spec_rejects_unknown_and_invalid(job_config):
    with pytest.raises(ConfigError):
        load_report_spec(job_config, "no_such_report")
    with pytest.raises(ConfigError):
        load_report_spec(job_config, "defaults")
    bad = job_config.with_overrides({"reports.promo.formats": ["pdf"]})
    with pytest.raises(ConfigError):
        load_report_spec(bad, "promo")
    bad = job_config.with_overrides({"reports.promo.schedule": "hourly"})
    with pytest.raises(ConfigError):
        load_report_spec(bad, "promo")


# -------------------------------------------------------------------------------------------
# SQL text helpers
# -------------------------------------------------------------------------------------------
@pytest.mark.parametrize("name", ["region_cd", "_tmp", "net_amt_usd", "A1"])
def test_validate_identifier_accepts_plain_names(name):
    assert _validate_identifier(name) == name


@pytest.mark.parametrize("name", ["", None, "1abc", "region cd", "x;drop", "a.b", "net-amt", "select", "x" * 129])
def test_validate_identifier_rejects(name):
    with pytest.raises(ValueError):
        _validate_identifier(name)


def test_sql_literal_quotes_and_escapes():
    assert sql_literal("R01") == "'R01'"
    assert sql_literal("O'Brien") == "'O\\'Brien'"
    assert sql_literal(datetime.date(2024, 1, 15)) == "'2024-01-15'"
    assert sql_literal(5) == "5"
    assert sql_literal(None) == "NULL"
    assert sql_literal(True) == "TRUE"


def test_build_select_and_where():
    sql = build_select("synth_mart.v_store_sales_wow", ["store_id", "net_amt"],
                       filters=[("week_start_dt", "=", "2024-01-07"), ("region_cd", "IN", ["R01", "R02"]),
                                ("net_amt", "IS NOT NULL", None)],
                       order_by=["store_id", "net_amt desc"], limit=10)
    assert sql == ("SELECT store_id, net_amt FROM synth_mart.v_store_sales_wow WHERE week_start_dt = '2024-01-07' "
                   "AND region_cd IN ('R01', 'R02') AND net_amt IS NOT NULL ORDER BY store_id ASC, net_amt DESC "
                   "LIMIT 10")
    assert build_where([("sale_dt", "BETWEEN", ("2024-01-01", "2024-01-15"))]) == \
        "sale_dt BETWEEN '2024-01-01' AND '2024-01-15'"


@pytest.mark.parametrize("kwargs", [
    {"table": "synth_mart.x; drop table y", "columns": ["a"]},
    {"table": "synth_mart.x", "columns": ["a b"]},
    {"table": "synth_mart.x", "columns": ["a"], "order_by": ["a sideways"]},
    {"table": "synth_mart.x", "columns": ["a"], "filters": [("a", "OR 1=1 --", 1)]},
    {"table": "synth_mart.x", "columns": ["a"], "filters": [("a", "IN", [])]},
])
def test_build_select_rejects_unsafe_input(kwargs):
    with pytest.raises(ValueError):
        build_select(**kwargs)


# -------------------------------------------------------------------------------------------
# formatter
# -------------------------------------------------------------------------------------------
def test_format_value_variants():
    assert format_value(1234.5, "money") == "1,234.50"
    assert format_value(Decimal("1234.5"), "money0") == "1,234"
    assert format_value(12.345, "pct") == "12.3%"
    assert format_value(0.051, "ratio") == "5.1%"
    assert format_value(None, "money") == "-"
    assert format_value(float("nan"), "pct") == "-"
    assert format_value(datetime.date(2024, 1, 15), "date") == "2024-01-15"
    assert format_value("abc", "money") == "abc"


def test_json_value_handles_spark_types():
    assert json_value(Decimal("1.50")) == 1.5
    assert json_value(datetime.date(2024, 1, 15)) == "2024-01-15"
    assert json_value({"a": Decimal("2")}) == {"a": 2.0}
    assert json_value(float("inf")) is None


def test_report_table_validation_and_csv():
    with pytest.raises(ValueError):
        ReportTable("t", "T", ["a"], [], column_formats={"a": "currency"})
    table = ReportTable("t", "T", ["a", "b", "c"], [{"a": "x,y", "b": [1, 2], "c": None}])
    text = table_csv_text(table)
    assert text.splitlines() == ["a,b,c", '"x,y",1|2,']


def test_render_html_escapes_and_colours():
    document = ReportDocument("demo", "Demo <report>", datetime.date(2024, 1, 15), subtitle="engine spark")
    document.add_kpi("Net", 1000, "money0", status="GREEN")
    document.add_table(ReportTable("s", "Stores", ["store_id", "net_amt", "status"],
                                   [{"store_id": "<S0101>", "net_amt": -5, "status": "RED"}],
                                   column_formats={"net_amt": "money", "status": "rag"}))
    html = render_html(document)
    assert "Demo &lt;report&gt;" in html
    assert "&lt;S0101&gt;" in html
    assert "#f8d7da" in html  # RED cell
    assert "#b00020" in html  # negative amount
    with pytest.raises(ValueError):
        document.add_table(ReportTable("s", "dup", ["a"], []))


def test_render_outputs_writes_all_formats(tmp_path):
    document = ReportDocument("demo", "Demo", datetime.date(2024, 1, 15))
    document.add_table(ReportTable("stores", "Stores", ["store_id", "net_amt"], [{"store_id": "S0101",
                                                                                   "net_amt": Decimal("10.5")}],
                                   column_formats={"net_amt": "money"}))
    document.add_table(ReportTable("regions", "Regions: all", ["region_cd"], [{"region_cd": "R01"}]))
    outputs = render_outputs(document, str(tmp_path / "out"), ["html", "csv", "json", "xlsx"])
    assert [os.path.basename(p) for p in outputs["csv"]] == ["demo_20240115_stores.csv", "demo_20240115_regions.csv"]
    with open(outputs["json"][0]) as handle:
        payload = json.load(handle)
    assert payload["sections"][0]["rows"][0]["net_amt"] == 10.5
    if outputs["xlsx"]:
        import openpyxl
        workbook = openpyxl.load_workbook(outputs["xlsx"][0])
        assert workbook.sheetnames == ["Summary", "Stores", "Regions  all"]
    with pytest.raises(ValueError):
        render_outputs(document, str(tmp_path), ["pdf"])


def test_sheet_and_file_names():
    used = set()
    assert sheet_name("A" * 40, used) == "A" * 31
    assert sheet_name("A" * 40, used) == "A" * 27 + " (2)"
    assert safe_file_name("weekly category/R01") == "weekly_category_R01"


@pytest.mark.spark
def test_table_from_frame_truncates(spark):
    df = spark.createDataFrame([(i,) for i in range(5)], "n INT")
    table = table_from_frame("nums", "Numbers", df, max_rows=3)
    assert len(table) == 3 and table.truncated
    assert "first 3 rows" in table.note


# -------------------------------------------------------------------------------------------
# template
# -------------------------------------------------------------------------------------------
class _DemoReportJob(ReportJob):
    job_name = "report_demo"
    pipeline = "daily_sales"
    report_name = "promo"
    input_tables = ()
    output_tables = ()

    def build_report(self):
        if self.param("empty", False, cast=bool):
            return None
        document = self.new_document()
        document.add_table(ReportTable("rows", "Rows", ["a"], [{"a": 1}, {"a": 2}]))
        return document


def _job(spark, job_config, run_date, tmp_path, **params):
    base = {"local_output_dir": str(tmp_path), "export_to_hdfs": "false"}
    base.update(params)
    return _DemoReportJob(spark, job_config, run_date, params=base)


def test_schedule_gate(spark, job_config, tmp_path):
    monday = datetime.date(2024, 1, 15)
    assert "week end" in _job(spark, job_config, monday, tmp_path).schedule_gate()
    assert _job(spark, job_config, datetime.date(2024, 1, 13), tmp_path).schedule_gate() is None
    assert _job(spark, job_config, monday, tmp_path, force="true").schedule_gate() is None
    period_end = job_config.with_overrides({"reports.promo.schedule": "period_end"})
    job = _DemoReportJob(spark, period_end, datetime.date(2024, 2, 3), params={"local_output_dir": str(tmp_path)})
    assert job.schedule_gate() is None
    job = _DemoReportJob(spark, period_end, monday, params={})
    assert "FY2023P12" in job.schedule_gate()


def test_execute_renders_and_distributes(spark, job_config, tmp_path, monkeypatch):
    from sa_testkit.fakes import CommandRecorder, FakeAlertManager
    recorder = CommandRecorder().install(monkeypatch)
    from store_analytics.reporting.report_distribution import ReportDistributor
    job = _job(spark, job_config, datetime.date(2024, 1, 13), tmp_path)
    fake = FakeAlertManager(job_config)
    job._distributor = ReportDistributor(job_config, alert_manager=fake)
    result = job.run()
    assert result.status == "SUCCESS", result.error
    assert result.metrics["report_rows"] == 2
    assert result.metrics["emailed"] is True
    assert result.metrics["sftp_files"] == 2  # csv + xlsx to merch-share
    assert recorder.commands("sftp") or recorder.commands("/usr/bin/sftp")
    assert fake.emails[0]["subject"].startswith("[DEV] Promotion effectiveness")
    assert fake.emails[0]["recipients"] == ["retail-data-eng-dev@synthmart.example"]
    assert sorted(os.listdir(str(tmp_path))) == ["promo_20240113.html", "promo_20240113.xlsx",
                                                 "promo_20240113_rows.csv"]


def test_execute_skips(spark, job_config, tmp_path):
    result = _job(spark, job_config, datetime.date(2024, 1, 15), tmp_path).run()
    assert result.status == "SKIPPED"
    result = _job(spark, job_config, datetime.date(2024, 1, 13), tmp_path, empty="true", distribute="false").run()
    assert result.status == "SKIPPED"


def test_publish_to_hdfs_uses_export_dir(spark, job_config, tmp_path, fake_hdfs):
    job = _job(spark, job_config, datetime.date(2024, 1, 13), tmp_path, export_to_hdfs="true", distribute="false")
    result = job.run()
    assert result.status == "SUCCESS", result.error
    assert result.metrics["files_exported"] == 3
    assert fake_hdfs.exists("/data/synthmart/exports/promo/20240113/promo_20240113.html")
