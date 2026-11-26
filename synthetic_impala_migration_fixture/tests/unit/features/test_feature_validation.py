import datetime as dt

import pytest

pytest.importorskip("pyspark")

from synthmart.common import table_names as tn  # noqa: E402
from synthmart.common.catalog_columns import column_names  # noqa: E402
from synthmart.common.dq_checks import RuleResult  # noqa: E402
from synthmart.features import feature_validation as fv  # noqa: E402


def test_rules_reference_real_columns():
    assert set(fv.RULES) == set(fv.INPUTS)
    for table, rules in fv.RULES.items():
        cols = column_names(table)
        for rule in rules:
            assert all(c in cols for c in rule.columns), (table, rule)


def test_result_row_matches_audit_layout():
    ts = dt.datetime(2024, 3, 31, 6, 0)
    row = fv.result_row(tn.FEAT_STORE_WIDE, [RuleResult("unique_customer_sk", True, 0),
                                             RuleResult("range_avg_utilization_30d", False, 3)], "2024-03-31", ts)
    assert len(row) == len(column_names(tn.AUDIT_DATA_QUALITY_RESULTS))
    assert row[3] == "WARN"
    assert row[1][1] == ("range_avg_utilization_30d", False, 3)
