import datetime as dt

import pytest

pytest.importorskip("pyspark")

from synthmart.common import dq_checks as dq  # noqa: E402
from synthmart.common import table_names as tn  # noqa: E402
from synthmart.common.catalog_columns import column_names  # noqa: E402
from synthmart.monitoring import dq_runner  # noqa: E402


def test_rules_cover_inputs_and_columns_exist():
    assert set(dq_runner.RULES) == set(dq_runner.INPUTS)
    for table, (partition_col, rules, _) in dq_runner.RULES.items():
        cols = column_names(table)
        if partition_col:
            assert partition_col in cols
        for rule in rules:
            assert set(rule.columns) <= set(cols), (table, rule)


def test_result_schema_matches_audit_table():
    assert dq_runner.RESULT_SCHEMA.names == column_names(tn.AUDIT_DATA_QUALITY_RESULTS)


def test_result_row_status():
    results = [dq.RuleResult("a", True, 0), dq.RuleResult("range_birth_year", False, 3)]
    ts = dt.datetime(2024, 4, 1)
    row = dq_runner.result_row("t", results, "2024-03-31", ("range_birth_year",), ts)
    assert row == ("t", [("a", True, 0), ("range_birth_year", False, 3)], ts, "WARN", "2024-03-31")


def test_rules_evaluate_on_dataframe(spark):
    df = spark.createDataFrame([("t1", "POS"), ("t1", "WEB"), (None, "FAX")], "txn_id string, channel string")
    _, rules, _ = dq_runner.RULES[tn.STG_TRANSACTIONS]
    results = {r.rule_name: r.failed_rows for r in dq.evaluate_rules(df, rules)}
    assert results == {"not_null_txn_id": 1, "unique_txn_id": 2, "values_channel": 1}
