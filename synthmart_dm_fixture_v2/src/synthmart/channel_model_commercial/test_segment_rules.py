# quick tests for the ops rules, run with: python -m pytest src/synthmart/channel_model_commercial -q
# (lives next to the module because the CI job only collects from src/ for this package)
import pytest

from synthmart.channel_model_commercial.segment_rules import SegmentRules, DEFAULT_RULES
from synthmart.channel_model_commercial.constants import *


def row(**kw):
    base = {"branch_visits": 0, "online_sessions": 0, "rm_contacts": 0, "wire_cnt": 0, "ach_cnt": 0,
            "total_bal": 0, "has_primary_rm": 0}
    base.update(kw)
    return base


def test_inactive_small_is_unknown():
    assert DEFAULT_RULES.classify(row(branch_visits=1)) == PREF_UNKNOWN


def test_inactive_large_balance_goes_to_rm():
    assert DEFAULT_RULES.classify(row(total_bal=5000000)) == PREF_RM


def test_payments_heavy():
    r = row(wire_cnt=8, ach_cnt=10, online_sessions=4)
    assert DEFAULT_RULES.classify(r) == PREF_PAYMENTS


def test_rm_needs_primary():
    r = row(rm_contacts=2, branch_visits=6, online_sessions=4)
    # no primary RM -> falls through to the shares
    assert DEFAULT_RULES.classify(r) == PREF_BRANCH
    r["has_primary_rm"] = 1
    assert DEFAULT_RULES.classify(r) == PREF_RM


def test_online():
    assert DEFAULT_RULES.classify(row(online_sessions=20, branch_visits=2)) == PREF_ONLINE


def test_branch():
    assert DEFAULT_RULES.classify(row(online_sessions=3, branch_visits=9)) == PREF_BRANCH


def test_shares_sum_to_one():
    sh = DEFAULT_RULES.shares(row(online_sessions=3, branch_visits=3, rm_contacts=2, wire_cnt=1, ach_cnt=1))
    assert abs(sum(sh.values()) - 1.0) < 1e-9


def test_bad_values_are_zero():
    r = row(online_sessions="abc", branch_visits=None)
    assert DEFAULT_RULES.activity(r) == 0.0


def test_custom_threshold():
    rules = SegmentRules(rm_contact_min=10)
    r = row(rm_contacts=5, has_primary_rm=1, branch_visits=6, online_sessions=1)
    assert DEFAULT_RULES.classify(r) == PREF_RM
    # 5 contacts is not enough with the stricter rule
    assert rules.classify(r) == PREF_BRANCH


def test_classify_many():
    rows = [row(online_sessions=20), row(branch_visits=20), row()]
    assert DEFAULT_RULES.classify_many(rows) == [PREF_ONLINE, PREF_BRANCH, PREF_UNKNOWN]


def test_sql_case_mentions_every_label():
    sql = DEFAULT_RULES.to_sql_case()
    for lab in (PREF_RM, PREF_UNKNOWN, PREF_PAYMENTS, PREF_ONLINE, PREF_BRANCH):
        assert "'" + lab + "'" in sql


@pytest.mark.skip(reason="needs a spark session, run on the edge node")
def test_sql_case_matches_python():
    pyspark = pytest.importorskip("pyspark")
    from pyspark.sql import SparkSession
    spark = SparkSession.builder.master("local[1]").getOrCreate()
    rows = [row(online_sessions=20), row(branch_visits=20), row(wire_cnt=12, ach_cnt=2)]
    df = spark.createDataFrame(rows)
    got = [r[0] for r in df.selectExpr(DEFAULT_RULES.to_sql_case()).take(10)]
    assert got == DEFAULT_RULES.classify_many(rows)


# def test_old_rule():
#     assert old_rule({"online_sessions": 2, "branch_visits": 1}) == "ONLINE"
