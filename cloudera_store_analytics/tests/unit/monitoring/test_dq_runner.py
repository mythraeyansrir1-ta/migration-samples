"""Tests for store_analytics.monitoring.dq_runner.DataQualityJob (I/O stubbed with sa_testkit)."""
import datetime

import pytest

from sa_testkit.fakes import FakeAlertManager
from sa_testkit.spark_helpers import rows_as_dicts, stub_job_io, table_df
from store_analytics.common.config_loader import JobConfig
from store_analytics.common.constants import STATUS_FAILED, STATUS_PARTIAL, STATUS_SKIPPED, STATUS_SUCCESS
from store_analytics.common.table_registry import Tables
from store_analytics.monitoring.dq_runner import DataQualityJob, partition_value_for

RUN_DATE = datetime.date(2024, 1, 15)

RULES = [
    {"rule_id": "txn_id_not_null", "table": Tables.STG_POS_TRANSACTIONS, "rule_type": "NOT_NULL",
     "column": "txn_id", "severity": "CRITICAL", "partition_column": "business_dt"},
    {"rule_id": "txn_type_values", "table": Tables.STG_POS_TRANSACTIONS, "rule_type": "ACCEPTED_VALUES",
     "column": "txn_type", "partition_column": "business_dt",
     "params": {"values": ["SALE", "RETURN", "VOID", "NO_SALE"]}},
    {"rule_id": "rows_min", "table": Tables.STG_POS_TRANSACTIONS, "rule_type": "ROW_COUNT_MIN",
     "severity": "CRITICAL", "partition_column": "business_dt", "params": {"min_rows": 1}},
    {"rule_id": "margin_balance", "table": Tables.FACT_SALES_LINE, "rule_type": "LEGACY_EXPRESSION",
     "partition_column": "sale_dt",
     "params": {"expression": "abs(sum_net_amt - sum_cost_amt - sum_margin_amt) < 0.01"}},
    {"rule_id": "demand_units_range", "table": Tables.FEAT_PRODUCT_DEMAND, "rule_type": "RANGE",
     "column": "units_sold_wk", "partition_column": "week_start_dt", "params": {"min": 0}},
    {"rule_id": "disabled_rule", "table": Tables.STG_POS_TRANSACTIONS, "rule_type": "NOT_NULL",
     "column": "cashier_id", "enabled": False, "partition_column": "business_dt"},
]
PIPELINES = {"daily_sales": ["txn_id_not_null", "txn_type_values", "rows_min", "margin_balance", "disabled_rule"],
             "inventory_replenishment": ["demand_units_range"]}


@pytest.fixture
def dq_config(job_config):
    data = job_config.as_dict()
    data["dq_rules"] = {"defaults": {"severity": "WARN"}, "pipelines": PIPELINES, "rules": RULES}
    data["dq"] = dict(data.get("dq") or {}, fail_on_critical=True)   # dev turns it off
    return JobConfig(data, env="dev")


def txn_rows(extra=None):
    rows = [
        {"txn_id": "TS01012024011500001", "store_id": "S0101", "txn_type": "SALE", "business_dt": "2024-01-15"},
        {"txn_id": "TS01012024011500002", "store_id": "S0101", "txn_type": "REFUND", "business_dt": "2024-01-15"},
        {"txn_id": "TS01022024011500001", "store_id": "S0102", "txn_type": "VOID", "business_dt": "2024-01-15"},
        {"txn_id": None, "store_id": "S0102", "txn_type": "SALE", "business_dt": "2024-01-14"},
    ]
    return rows + list(extra or [])


def frames(spark, txns=None):
    lines = [{"sales_line_id": "L1", "net_amt": "10.00", "cost_amt": "6.00", "margin_amt": "4.00",
              "sale_dt": "2024-01-15"},
             {"sales_line_id": "L2", "net_amt": "5.00", "cost_amt": "5.00", "margin_amt": "0.00",
              "sale_dt": "2024-01-15"}]
    demand = [{"sku_id": "SKU0000101", "store_id": "S0101", "units_sold_wk": 12, "week_start_dt": "2024-01-14"},
              {"sku_id": "SKU0000102", "store_id": "S0101", "units_sold_wk": -3, "week_start_dt": "2024-01-07"}]
    return {
        Tables.STG_POS_TRANSACTIONS: table_df(spark, Tables.STG_POS_TRANSACTIONS, txns or txn_rows()),
        Tables.FACT_SALES_LINE: table_df(spark, Tables.FACT_SALES_LINE, lines),
        Tables.FEAT_PRODUCT_DEMAND: table_df(spark, Tables.FEAT_PRODUCT_DEMAND, demand),
    }


def make_job(spark, config, params=None, txns=None):
    job = DataQualityJob(spark, config, RUN_DATE, params=params)
    captured = stub_job_io(job, frames(spark, txns))
    job._alert_manager = FakeAlertManager(config)
    return job, captured


@pytest.mark.parametrize("column, expected", [
    ("business_dt", "2024-01-15"), ("sale_dt", "2024-01-15"), ("week_start_dt", "2024-01-14"),
    ("as_of_week", "2024-01-14"), ("snapshot_month", "2024-01"), ("promo_end_month", "2024-01"),
    ("fiscal_period_id", "FY2023P12"), ("period_id", "FY2023P12"), (None, None),
])
def test_partition_value_for(column, expected):
    assert partition_value_for(column, RUN_DATE) == expected


def test_partition_value_override():
    assert partition_value_for("week_start_dt", RUN_DATE, {"week_start_dt": "2024-01-07"}) == "2024-01-07"


def test_pipeline_run_writes_results_and_warns(spark, dq_config):
    job, captured = make_job(spark, dq_config, params={"pipeline": "daily_sales"})
    result = job.run()
    assert result.status == STATUS_SUCCESS, result.error
    rows = {r["rule_id"]: r for r in rows_as_dicts(captured[Tables.AUDIT_DQ_CHECK_RESULTS])}
    assert sorted(rows) == ["margin_balance", "rows_min", "txn_id_not_null", "txn_type_values"]
    assert rows["txn_id_not_null"]["status"] == "PASS"           # the NULL id is on 2024-01-14
    assert rows["txn_type_values"]["status"] == "WARN"
    assert rows["txn_type_values"]["failed_row_count"] == 1
    assert rows["rows_min"]["observed_value"] == 3.0
    assert rows["margin_balance"]["status"] == "PASS"
    assert all(r["check_dt"] == "2024-01-15" and r["run_id"] == job.run_id for r in rows.values())
    assert captured.calls[-1][1] == "append"
    assert result.metrics["rules_warned"] == 1 and result.metrics["alert_level"] == "WARN"
    assert job._alert_manager.notifications[0]["severity"] == "WARN"
    assert "txn_type_values" in job._alert_manager.emails[0]["html_body"]


def test_blocking_failure_fails_job_after_writing_results(spark, dq_config):
    bad = [{"txn_id": None, "store_id": "S0103", "txn_type": "SALE", "business_dt": "2024-01-15"}]
    job, captured = make_job(spark, dq_config, params={"pipeline": "daily_sales"}, txns=txn_rows(bad))
    result = job.run()
    assert result.status == STATUS_FAILED
    assert "txn_id_not_null" in result.error
    statuses = dict((r["rule_id"], r["status"]) for r in rows_as_dicts(captured[Tables.AUDIT_DQ_CHECK_RESULTS]))
    assert statuses["txn_id_not_null"] == "FAIL"
    assert job._alert_manager.pages and job._alert_manager.notifications[0]["severity"] == "CRITICAL"


def test_fail_on_critical_false_finishes_partial(spark, dq_config):
    bad = [{"txn_id": None, "store_id": "S0103", "txn_type": "SALE", "business_dt": "2024-01-15"}]
    job, _ = make_job(spark, dq_config, params={"pipeline": "daily_sales", "fail_on_critical": "false",
                                                "notify": "false"}, txns=txn_rows(bad))
    result = job.run()
    assert result.status == STATUS_PARTIAL
    assert result.metrics["blocking_failures"] == 1
    assert job._alert_manager.notifications == []


def test_weekly_rule_checks_week_start_partition(spark, dq_config):
    job, captured = make_job(spark, dq_config, params={"pipeline": "inventory_replenishment"})
    assert job.run().status == STATUS_SUCCESS
    row = rows_as_dicts(captured[Tables.AUDIT_DQ_CHECK_RESULTS])[0]
    assert row["rule_id"] == "demand_units_range" and row["status"] == "PASS" and row["total_row_count"] == 1

    job, captured = make_job(spark, dq_config, params={"pipeline": "inventory_replenishment",
                                                       "partition.week_start_dt": "2024-01-07"})
    assert job.run().status == STATUS_SUCCESS
    assert rows_as_dicts(captured[Tables.AUDIT_DQ_CHECK_RESULTS])[0]["status"] == "WARN"


def test_selection_by_rule_ids_and_tables(spark, dq_config):
    job, captured = make_job(spark, dq_config, params={"rule_ids": "rows_min,demand_units_range",
                                                       "tables": Tables.STG_POS_TRANSACTIONS})
    assert job.run().status == STATUS_SUCCESS
    assert [r["rule_id"] for r in rows_as_dicts(captured[Tables.AUDIT_DQ_CHECK_RESULTS])] == ["rows_min"]


def test_no_rules_selected_skips(spark, dq_config):
    job, captured = make_job(spark, dq_config, params={"severities": "INFO"})
    result = job.run()
    assert result.status == STATUS_SKIPPED
    assert Tables.AUDIT_DQ_CHECK_RESULTS not in captured


def test_job_metadata():
    assert DataQualityJob.job_name == "dq_checks"
    assert DataQualityJob.pipeline == "data_quality"
    assert DataQualityJob.output_tables == (Tables.AUDIT_DQ_CHECK_RESULTS,)
    assert Tables.FACT_SALES_LINE in DataQualityJob.input_tables


def test_trend_against_previous_day(spark, dq_config):
    job = DataQualityJob(spark, dq_config, RUN_DATE, params={"pipeline": "daily_sales"})
    previous = [
        {"check_id": "p1", "rule_id": "txn_type_values", "status": "WARN", "check_dt": "2024-01-14",
         "checked_ts": "2024-01-14 07:00:00"},
        {"check_id": "p2", "rule_id": "rows_min", "status": "FAIL", "check_dt": "2024-01-14",
         "checked_ts": "2024-01-14 07:00:00"},
        {"check_id": "p3", "rule_id": "rows_min", "status": "PASS", "check_dt": "2024-01-13",
         "checked_ts": "2024-01-13 07:00:00"},
    ]
    sources = frames(spark)
    sources[Tables.AUDIT_DQ_CHECK_RESULTS] = table_df(spark, Tables.AUDIT_DQ_CHECK_RESULTS, previous)
    stub_job_io(job, sources)
    job._alert_manager = FakeAlertManager(dq_config)
    result = job.run()
    assert result.status == STATUS_SUCCESS
    assert job.trend["recurring"] == ["txn_type_values"] and job.trend["resolved"] == ["rows_min"]
    assert job.trend["new"] == []
    assert result.metrics["recurring_failures"] == 1 and result.metrics["resolved_failures"] == 1
    assert "failing again" in job._alert_manager.emails[0]["html_body"]


def test_compare_with_previous_without_history():
    assert DataQualityJob.compare_with_previous([], None) == ([], [], [])


def test_plan_only_reads_nothing(spark, dq_config):
    job = DataQualityJob(spark, dq_config, RUN_DATE, params={"plan_only": "true"})
    captured = stub_job_io(job, {})
    result = job.run()
    assert result.status == STATUS_SKIPPED
    assert result.metrics["planned_rules"] == 5 and result.metrics["planned_steps"] == 3
    assert captured.reads == [] and Tables.AUDIT_DQ_CHECK_RESULTS not in captured
