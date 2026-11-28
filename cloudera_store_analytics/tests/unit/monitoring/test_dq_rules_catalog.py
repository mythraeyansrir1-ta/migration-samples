"""Tests for store_analytics.monitoring.dq_rules_catalog and the shipped config/dq_rules.yaml."""
import pytest

from sa_testkit.spark_helpers import table_df
from store_analytics.common.config_loader import JobConfig
from store_analytics.common.constants import DQ_ERROR, DQ_FAIL, DQ_PASS, DQ_WARN
from store_analytics.common.dq_framework import DqRule
from store_analytics.common.exceptions import ConfigError
from store_analytics.common.table_registry import Tables
from store_analytics.monitoring import dq_rules_catalog as catalog_mod
from store_analytics.monitoring.dq_rules_catalog import DqRulesCatalog, LegacyExpressionEvaluator


@pytest.fixture
def catalog(job_config):
    return DqRulesCatalog(job_config)


def _config_with_rules(job_config, rules, pipelines=None):
    data = job_config.as_dict()
    data["dq_rules"] = {"defaults": {"severity": "WARN"}, "pipelines": pipelines or {}, "rules": rules}
    return JobConfig(data, env="dev")


# ---------------------------------------------------------------------------------------
# shipped configuration
# ---------------------------------------------------------------------------------------
def test_shipped_rules_are_consistent_with_registries(catalog):
    problems = [issue.as_dict() for issue in catalog.validate()]
    assert problems == []
    assert 55 <= len(catalog) <= 100


def test_shipped_rules_cover_layers_and_legacy_expressions(catalog):
    layers = set(table.split(".")[0] for table in catalog.tables())
    assert {"synth_stage", "synth_core", "synth_features", "synth_mart"} <= layers
    _, legacy = catalog.split_by_engine(catalog.rules)
    assert sorted(r.rule_id for r in legacy) == ["fact_sales_line_margin_balance",
                                                 "mart_customer_360_profile_completeness"]
    assert all(r.table.split(".")[0] not in ("synth_raw", "synth_audit") for r in catalog.rules)


def test_every_shipped_rule_belongs_to_a_known_pipeline(catalog):
    from store_analytics.common.constants import PIPELINES
    assert set(catalog.pipelines) <= set(PIPELINES)
    for rule in catalog.rules:
        assert catalog.pipelines_of(rule.rule_id), rule.rule_id


def test_select_filters(catalog):
    daily = catalog.rules_for_pipeline("daily_sales")
    assert daily[0].rule_id == "stg_pos_txn_not_null"
    critical_core = catalog.select(pipeline="daily_sales", tables=[Tables.FACT_SALES_LINE], severities=["critical"])
    assert critical_core and all(r.severity == "CRITICAL" and r.table == Tables.FACT_SALES_LINE for r in critical_core)
    assert [r.rule_id for r in catalog.select(rule_ids=["dim_date_row_count"])] == ["dim_date_row_count"]
    with pytest.raises(ConfigError):
        catalog.select(rule_ids=["no_such_rule"])
    with pytest.raises(ConfigError):
        catalog.rules_for_pipeline("no_such_pipeline")
    assert catalog.get("stg_pos_rows_min").params["min_rows"] == 1
    assert "stg_pos_rows_min" in catalog
    assert catalog.rules_for_table("SYNTH_CORE.DIM_STORE")


def test_describe_lists_every_rule(catalog):
    rows = catalog.describe()
    assert len(rows) == len(catalog)
    first = rows[0]
    assert set(first) >= {"rule_id", "table", "rule_type", "severity", "pipelines", "description"}


def test_validate_reports_bad_rules(job_config):
    rules = [
        {"rule_id": "bad_table", "table": "synth_core.no_such_table", "rule_type": "NOT_NULL", "column": "x"},
        {"rule_id": "bad_column", "table": Tables.DIM_STORE, "rule_type": "NOT_NULL", "column": "store_code"},
        {"rule_id": "bad_partition", "table": Tables.FACT_SALES_LINE, "rule_type": "ROW_COUNT_MIN",
         "partition_column": "business_dt", "params": {"min_rows": 1}},
        {"rule_id": "bad_ref", "table": Tables.FACT_SALES_LINE, "rule_type": "REFERENTIAL", "column": "store_id",
         "partition_column": "sale_dt", "params": {"ref_table": Tables.DIM_STORE, "ref_column": "store_code"}},
        {"rule_id": "bad_legacy", "table": Tables.FACT_SALES_LINE, "rule_type": "LEGACY_EXPRESSION",
         "partition_column": "sale_dt", "params": {"expression": "sum_gross_margin > 0"}},
    ]
    catalog = DqRulesCatalog(_config_with_rules(job_config, rules, {"daily_sales": ["bad_table", "ghost"]}))
    issues = dict()
    for issue in catalog.validate():
        issues.setdefault(issue.rule_id, []).append(issue.message)
    assert "not registered" in issues["bad_table"][0]
    assert any("store_code" in m for m in issues["bad_column"])
    assert any("business_dt" in m for m in issues["bad_partition"])
    assert any("ref_column" in m for m in issues["bad_ref"])
    assert any("gross_margin" in m for m in issues["bad_legacy"])
    assert any("unknown rule" in m for m in issues["ghost"])


def test_missing_section_raises():
    with pytest.raises(ConfigError):
        DqRulesCatalog(JobConfig({"project": {}}, env="dev"))


# ---------------------------------------------------------------------------------------
# LEGACY_EXPRESSION
# ---------------------------------------------------------------------------------------
def test_referenced_aggregates():
    refs = catalog_mod.referenced_aggregates("abs(sum_net_amt - sum_cost_amt) <= 0.01 * max(row_count, 1) "
                                             "and nulls_loyalty_id < row_count")
    assert refs == [("sum", "net_amt"), ("sum", "cost_amt"), ("row_count", None), ("nulls", "loyalty_id")]


def test_evaluate_expression_uses_context_and_helpers():
    assert catalog_mod.evaluate_expression("abs(a - b) < 1 and max(c, 2) == 2", {"a": 5, "b": 4.5, "c": 1})
    assert not catalog_mod.evaluate_expression("row_count > 10", {"row_count": 3})


def _legacy_rule(expression, severity="WARN", table=Tables.FACT_SALES_LINE, partition_column="sale_dt"):
    return DqRule.from_dict({"rule_id": "legacy_check", "rule_type": "LEGACY_EXPRESSION", "table": table,
                             "severity": severity, "partition_column": partition_column,
                             "params": {"expression": expression}})


@pytest.fixture
def sales_lines(spark):
    rows = [
        {"sales_line_id": "L1", "txn_id": "TS01012024011500001", "channel": "STORE", "store_id": "S0101",
         "loyalty_id": "L000000001", "net_amt": "10.00", "cost_amt": "6.00", "margin_amt": "4.00",
         "sale_dt": "2024-01-15"},
        {"sales_line_id": "L2", "txn_id": "TS01012024011500002", "channel": "STORE", "store_id": "S0101",
         "loyalty_id": None, "net_amt": "20.00", "cost_amt": "12.50", "margin_amt": "7.50", "sale_dt": "2024-01-15"},
        {"sales_line_id": "L3", "txn_id": "TS01012024011400009", "channel": "WEB", "store_id": "S0900",
         "loyalty_id": None, "net_amt": "99.00", "cost_amt": "0.00", "margin_amt": "1.00", "sale_dt": "2024-01-14"},
    ]
    return table_df(spark, Tables.FACT_SALES_LINE, rows)


def _loader(frames):
    def load(table, partition_filter):
        frame = frames[table]
        return frame.where(partition_filter) if partition_filter else frame
    return load


def test_legacy_evaluator_passes_balanced_partition(spark, sales_lines):
    evaluator = LegacyExpressionEvaluator(spark, table_loader=_loader({Tables.FACT_SALES_LINE: sales_lines}),
                                          run_date="2024-01-15")
    result = evaluator.run_rule(_legacy_rule("abs(sum_net_amt - sum_cost_amt - sum_margin_amt) <= 0.01 * row_count"),
                                partition_value="2024-01-15")
    assert result.status == DQ_PASS
    assert result.total_row_count == 2
    assert result.details["sum_net_amt"] == "30.0"


def test_legacy_evaluator_fail_and_warn_by_severity(spark, sales_lines):
    evaluator = LegacyExpressionEvaluator(spark, table_loader=_loader({Tables.FACT_SALES_LINE: sales_lines}))
    expression = "nulls_loyalty_id == 0"
    assert evaluator.run_rule(_legacy_rule(expression, "CRITICAL"), "2024-01-15").status == DQ_FAIL
    assert evaluator.run_rule(_legacy_rule(expression, "WARN"), "2024-01-15").status == DQ_WARN
    # the 2024-01-14 line is outside the partition, so the margin check passes
    assert evaluator.run_rules([_legacy_rule("distinct_channel == 1")], "2024-01-15")[0].status == DQ_PASS


def test_legacy_evaluator_error_on_unknown_column(spark, sales_lines):
    evaluator = LegacyExpressionEvaluator(spark, table_loader=_loader({Tables.FACT_SALES_LINE: sales_lines}))
    result = evaluator.run_rule(_legacy_rule("sum_gross_margin > 0"), "2024-01-15")
    assert result.status == DQ_ERROR and "gross_margin" in result.details["error"]
