"""Tests for store_analytics.analytics.exec_kpi_builder."""
import datetime

import pytest

from store_analytics.analytics import exec_kpi_builder as ek
from store_analytics.common.business_rules import rag_status
from store_analytics.common.constants import STATUS_PARTIAL, STATUS_SUCCESS
from store_analytics.common.exceptions import DataQualityError, JobExecutionError
from store_analytics.common.table_registry import Tables

from sa_testkit.fakes import RecordingSqlRunner
from sa_testkit.spark_helpers import create_df, rows_as_dicts, stub_job_io

RUN_DATE = datetime.date(2024, 1, 15)
BASE_DDL = ("kpi_group STRING, kpi_name STRING, region_cd STRING, channel STRING, kpi_value DOUBLE, "
            "kpi_value_ly DOUBLE, kpi_detail MAP<STRING,STRING>")


def kpi(group, name, value, ly=None, region="ALL", channel="ALL", **detail):
    detail.setdefault("source_table", "synth_mart.test")
    detail.setdefault("as_of_dt", "2024-01-15")
    return (group, name, region, channel, value, ly, detail)


def business_rows():
    return [
        kpi("SALES", "net_sales_amt", 1250000.0, 1190000.0),
        kpi("SALES", "net_sales_growth_pct", 4.1, 2.0),
        kpi("SALES", "gross_margin_pct", 30.5, 31.2),
        kpi("SALES", "loyalty_penetration_pct", 55.0, 54.0),
        kpi("SALES", "loyalty_penetration_pct", 48.0, None, region="R04"),
        kpi("SALES", "return_rate_pct", 6.9, 6.0),
        kpi("SALES", "avg_ticket", 42.0, 40.0),
        kpi("INVENTORY", "stockout_rate_pct", 3.2, None),
        kpi("CUSTOMER", "churn_high_risk_pct", 13.0, None),
        kpi("PROMO", "promo_roi", 0.9, None),
        kpi("STORE", "units_per_txn", 3.4, None, channel="STORE"),
    ]


def forecast_rows():
    return [
        kpi("FORECAST", "forecast_mape_pct", 26.0, 29.0),
        kpi("FORECAST_CATEGORY", "forecast_mape_pct", 41.0, 39.0, category_cd="C1010"),
        kpi("FORECAST_CATEGORY", "forecast_mape_pct", 22.0, 25.0, category_cd="C1020"),
    ]


HISTORY_DDL = ("kpi_group STRING, kpi_name STRING, region_cd STRING, channel STRING, kpi_value DOUBLE, "
               "status_rag STRING, kpi_detail MAP<STRING,STRING>, report_dt STRING")


def make_job(spark, job_config, business, forecast, params=None, history=None):
    job = ek.ExecKpiBuildJob(spark, job_config, RUN_DATE, params=params)
    results = {}
    if business is not None:
        results[ek.KPI_SQL_FILE] = create_df(spark, business, BASE_DDL)
    if forecast is not None:
        results[ek.FORECAST_SQL_FILE] = create_df(spark, forecast, BASE_DDL)
    job.sql = RecordingSqlRunner(spark, job_config, results=results)
    captured = stub_job_io(job, {Tables.MART_EXEC_KPI_DASHBOARD: create_df(spark, history or [], HISTORY_DDL)})
    return job, captured


def by_key(df):
    return dict(((r["kpi_group"], r["kpi_name"], r["region_cd"], r["channel"], r["kpi_detail"].get("category_cd")), r)
                for r in rows_as_dicts(df))


@pytest.mark.parametrize("value,target,higher", [
    (35.0, 31.0, True), (30.0, 31.0, True), (25.0, 31.0, True), (31.0, 31.0, True),
    (3.0, 4.0, False), (4.1, 4.0, False), (6.0, 4.0, False), (None, 4.0, False), (2.0, None, True),
    (0.03, 0.0, False), (0.2, 0.0, False),
])
def test_rag_status_expr_matches_business_rules(spark, value, target, higher):
    df = create_df(spark, [(value, target, higher, 0.05)],
                   "kpi_value DOUBLE, kpi_target DOUBLE, higher_is_better BOOLEAN, amber_tolerance DOUBLE")
    got = df.select(ek.rag_status_expr().alias("rag")).collect()[0]["rag"]
    assert got == rag_status(value, target, higher_is_better=higher, amber_tolerance=0.05)


def test_kpi_targets_come_from_business_config(job_config):
    targets = ek.kpi_targets(job_config)
    assert targets["gross_margin_pct"] == 31.0
    assert targets["finance_gross_margin_pct"] == 31.0
    assert targets["forecast_mape_pct"] == 28.0
    assert targets["promo_roi"] == 1.25
    assert "avg_ticket" not in targets
    assert set(ek.headline_kpis()) <= set(ek.KPI_DEFINITIONS)


def test_job_builds_dashboard_rows(spark, job_config):
    job, captured = make_job(spark, job_config, business_rows(), forecast_rows())
    result = job.run(raise_on_failure=True)
    assert result.status == STATUS_SUCCESS, result.metrics
    assert [c.relative_path for c in job.sql.calls] == list(ek.KPI_SQL_FILES)
    assert all(c.method == "query_file" and c.params == {"report_dt": "2024-01-15"} for c in job.sql.calls)

    rows = by_key(captured[Tables.MART_EXEC_KPI_DASHBOARD])
    assert len(rows) == 14
    margin = rows[("SALES", "gross_margin_pct", "ALL", "ALL", None)]
    assert margin["kpi_target"] == 31.0
    assert margin["status_rag"] == "AMBER"                       # 30.5 within 3% of 31
    assert margin["variance_to_target_pct"] == pytest.approx((30.5 - 31.0) / 31.0 * 100, abs=1e-4)
    assert margin["yoy_change_pct"] == pytest.approx(-0.7)        # percentage points
    assert margin["kpi_detail"]["yoy_basis"] == "pp"
    assert margin["kpi_detail"]["target_source"] == "business.kpi_targets.gross_margin_pct"
    assert margin["kpi_detail"]["source_table"] == "synth_mart.test"
    assert margin["report_dt"] == "2024-01-15" and margin["load_ts"] is not None

    sales = rows[("SALES", "net_sales_amt", "ALL", "ALL", None)]
    assert sales["kpi_target"] is None and sales["status_rag"] is None
    assert sales["yoy_change_pct"] == pytest.approx((1250000 - 1190000) / 1190000.0 * 100, abs=1e-4)
    assert sales["kpi_detail"]["unit"] == "AMT"

    assert rows[("SALES", "return_rate_pct", "ALL", "ALL", None)]["status_rag"] == "AMBER"
    assert rows[("INVENTORY", "stockout_rate_pct", "ALL", "ALL", None)]["status_rag"] == "GREEN"
    assert rows[("CUSTOMER", "churn_high_risk_pct", "ALL", "ALL", None)]["status_rag"] == "AMBER"
    assert rows[("PROMO", "promo_roi", "ALL", "ALL", None)]["status_rag"] == "RED"
    assert rows[("FORECAST", "forecast_mape_pct", "ALL", "ALL", None)]["status_rag"] == "GREEN"
    drill = rows[("FORECAST_CATEGORY", "forecast_mape_pct", "ALL", "ALL", "C1010")]
    assert drill["kpi_target"] is None and drill["status_rag"] is None

    assert result.metrics["kpi_rows"] == 14
    assert result.metrics["missing_headlines"] == 0
    assert result.metrics["rag_red"] == 3


def test_region_target_override(spark, job_config):
    config = job_config.with_overrides({"exec_kpi": {"target_overrides": {"R04": {"loyalty_penetration_pct": 45.0}}}})
    job, captured = make_job(spark, config, business_rows(), forecast_rows())
    job.run(raise_on_failure=True)
    rows = by_key(captured[Tables.MART_EXEC_KPI_DASHBOARD])
    coastal = rows[("SALES", "loyalty_penetration_pct", "R04", "ALL", None)]
    assert coastal["kpi_target"] == 45.0 and coastal["status_rag"] == "GREEN"
    assert coastal["kpi_detail"]["target_source"] == "exec_kpi.target_overrides.R04"
    chain = rows[("SALES", "loyalty_penetration_pct", "ALL", "ALL", None)]
    assert chain["kpi_target"] == 62.0 and chain["status_rag"] == "RED"


def test_missing_headline_marks_run_partial(spark, job_config):
    business = [row for row in business_rows() if row[1] != "promo_roi"]
    job, captured = make_job(spark, job_config, business, forecast_rows())
    result = job.run()
    assert result.status == STATUS_PARTIAL
    assert result.metrics["missing_headlines"] == 1
    assert "promo_roi" in result.metrics["partial_reason"]
    assert Tables.MART_EXEC_KPI_DASHBOARD in captured


def test_forecast_query_failure_is_tolerated_unless_strict(spark, job_config):
    def broken(relative_path, params):
        raise JobExecutionError("statement 1/1 of %s failed: Table or view not found" % relative_path)

    job, captured = make_job(spark, job_config, business_rows(), None)
    job.sql.results[ek.FORECAST_SQL_FILE] = broken
    result = job.run()
    assert result.status == STATUS_PARTIAL
    assert ek.FORECAST_SQL_FILE in result.metrics["partial_reason"]
    assert "forecast_mape_pct" in result.metrics["partial_reason"]

    strict, _ = make_job(spark, job_config, business_rows(), None, params={"strict": "true"})
    strict.sql.results[ek.FORECAST_SQL_FILE] = broken
    with pytest.raises(JobExecutionError):
        strict.run(raise_on_failure=True)


def test_duplicate_kpi_rows_fail_the_job(spark, job_config):
    business = business_rows() + [kpi("SALES", "avg_ticket", 43.0, 40.0)]
    job, captured = make_job(spark, job_config, business, forecast_rows())
    with pytest.raises(DataQualityError):
        job.run(raise_on_failure=True)
    assert Tables.MART_EXEC_KPI_DASHBOARD not in captured


def test_query_shape_is_validated(spark, job_config):
    job = ek.ExecKpiBuildJob(spark, job_config, RUN_DATE)
    wrong = create_df(spark, [("SALES", "avg_ticket", 1.0)], "kpi_group STRING, kpi_name STRING, kpi_value DOUBLE")
    job.sql = RecordingSqlRunner(spark, job_config, results={ek.KPI_SQL_FILE: wrong,
                                                             ek.FORECAST_SQL_FILE: wrong})
    stub_job_io(job, {Tables.MART_EXEC_KPI_DASHBOARD: create_df(spark, [], HISTORY_DDL)})
    with pytest.raises(DataQualityError):
        job.run(raise_on_failure=True)


def test_sql_files_render_with_report_dt(job_config, sql_root):
    runner = RecordingSqlRunner(config=job_config, sql_root=str(sql_root))
    for relative_path in ek.KPI_SQL_FILES:
        text = runner.rendered(relative_path, {"report_dt": "2024-01-15"})
        assert "CAST('2024-01-15' AS DATE)" in text


def test_red_streaks_and_day_over_day_jumps(spark, job_config):
    def hist(day, name, rag, value, unit="RATIO"):
        return ("PROMO" if name == "promo_roi" else "SALES", name, "ALL", "ALL", value, rag, {"unit": unit},
                "2024-01-%02d" % day)
    history = [hist(14, "promo_roi", "RED", 0.95), hist(13, "promo_roi", "RED", 0.9),
               hist(11, "promo_roi", "RED", 0.92), hist(10, "promo_roi", "AMBER", 1.15),
               hist(9, "promo_roi", "RED", 0.8),
               hist(14, "loyalty_penetration_pct", "AMBER", 59.5, unit="PCT"),
               hist(14, "net_sales_amt", None, 600000.0, unit="AMT")]
    job, captured = make_job(spark, job_config, business_rows(), forecast_rows(), history=history)
    result = job.run(raise_on_failure=True)
    rows = by_key(captured[Tables.MART_EXEC_KPI_DASHBOARD])
    assert rows[("PROMO", "promo_roi", "ALL", "ALL", None)]["kpi_detail"]["red_streak_days"] == "4"
    assert rows[("SALES", "loyalty_penetration_pct", "ALL", "ALL", None)]["kpi_detail"]["red_streak_days"] == "1"
    assert "red_streak_days" not in rows[("SALES", "gross_margin_pct", "ALL", "ALL", None)]["kpi_detail"]
    assert result.metrics["max_red_streak_days"] == 4
    # net sales 600k -> 1.25M (+108%) is a jump; loyalty 59.5 -> 55.0 (4.5pp) and roi 0.95 -> 0.9 are not
    assert result.metrics["kpi_jumps"] == 1
