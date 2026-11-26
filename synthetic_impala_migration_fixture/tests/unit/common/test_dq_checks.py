import pytest

pytest.importorskip("pyspark")

from synthmart.common import dq_checks as dq  # noqa: E402


def test_rule_builders_are_pure():
    assert dq.not_null("txn_id").name == "not_null_txn_id"
    assert dq.unique("txn_id", "txn_date").columns == ("txn_id", "txn_date")
    assert dq.in_range("amount", 0, 10).params == {"low": 0, "high": 10}
    assert dq.accepted_values("status", ["POSTED"]).params["values"] == ("POSTED",)


def test_overall_status():
    ok = dq.RuleResult("a", True, 0)
    bad = dq.RuleResult("b", False, 3)
    assert dq.overall_status([ok]) == "PASS"
    assert dq.overall_status([ok, bad]) == "FAIL"
    assert dq.overall_status([ok, bad], warn_only=("b",)) == "WARN"


def test_evaluate_rules_on_tiny_frame(spark):
    df = spark.createDataFrame(
        [("T1", 10.0, "POSTED"), ("T2", -5.0, "POSTED"), ("T2", 99.0, "PENDING"), (None, 1.0, "VOID")],
        ["txn_id", "amount", "status"])
    rules = [dq.not_null("txn_id"), dq.unique("txn_id"), dq.in_range("amount", 0, 50),
             dq.accepted_values("status", ["POSTED", "PENDING"])]
    results = {r.rule_name: r for r in dq.evaluate_rules(df, rules)}
    assert results["not_null_txn_id"].failed_rows == 1
    assert results["unique_txn_id"].failed_rows == 2
    assert results["range_amount"].failed_rows == 2
    assert results["values_status"].failed_rows == 1
    assert not any(r.passed for r in results.values())


def test_unknown_rule_kind_raises(spark):
    df = spark.createDataFrame([(1,)], ["x"])
    with pytest.raises(ValueError):
        dq.evaluate_rules(df, [dq.Rule("weird", "regex", ("x",), {})])
