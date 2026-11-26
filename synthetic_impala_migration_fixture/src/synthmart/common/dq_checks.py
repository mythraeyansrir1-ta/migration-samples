"""Declarative data-quality rules evaluated with Spark aggregations."""

from collections import namedtuple

from pyspark.sql import functions as F

Rule = namedtuple("Rule", ["name", "kind", "columns", "params"])
RuleResult = namedtuple("RuleResult", ["rule_name", "passed", "failed_rows"])


def not_null(column):
    return Rule("not_null_%s" % column, "not_null", (column,), {})


def unique(*columns):
    return Rule("unique_%s" % "_".join(columns), "unique", tuple(columns), {})


def in_range(column, low, high):
    return Rule("range_%s" % column, "range", (column,), {"low": low, "high": high})


def accepted_values(column, values):
    return Rule("values_%s" % column, "accepted", (column,), {"values": tuple(values)})


def _failed_rows(df, rule):
    col = rule.columns[0]
    if rule.kind == "not_null":
        return df.filter(F.col(col).isNull()).count()
    if rule.kind == "range":
        return df.filter((F.col(col) < rule.params["low"]) | (F.col(col) > rule.params["high"])).count()
    if rule.kind == "accepted":
        return df.filter(~F.col(col).isin(*rule.params["values"])).count()
    if rule.kind == "unique":
        return (df.groupBy(*rule.columns).count().filter("count > 1")
                .agg(F.coalesce(F.sum("count"), F.lit(0))).first()[0])
    raise ValueError("unknown rule kind %s" % rule.kind)


def evaluate_rules(df, rules):
    results = []
    for rule in rules:
        failed = int(_failed_rows(df, rule) or 0)
        results.append(RuleResult(rule.name, failed == 0, failed))
    return results


def overall_status(results, warn_only=()):
    failed = [r for r in results if not r.passed]
    if not failed:
        return "PASS"
    if all(r.rule_name in warn_only for r in failed):
        return "WARN"
    return "FAIL"
