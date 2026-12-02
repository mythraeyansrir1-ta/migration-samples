"""Unit tests for the commercial channel rules (no spark).

There is an older copy of these next to the module (src/.../test_segment_rules.py); this one
is the one CI runs.
"""
import pytest

from synthmart.channel_model_commercial.segment_rules import SegmentRules, DEFAULT_RULES
from synthmart.channel_model_commercial import constants as C


def _row(**kw):
    base = {"branch_visits": 0, "online_sessions": 0, "rm_contacts": 0, "wire_cnt": 0, "ach_cnt": 0,
            "total_bal": 0.0, "has_primary_rm": 0}
    base.update(kw)
    return base


def test_inactive_small_balance_unknown():
    assert DEFAULT_RULES.classify(_row(online_sessions=1)) == C.PREF_UNKNOWN


def test_inactive_large_balance_rm():
    assert DEFAULT_RULES.classify(_row(total_bal=5e6)) == C.PREF_RM


def test_payments_heavy():
    assert DEFAULT_RULES.classify(_row(wire_cnt=8, ach_cnt=6, online_sessions=4)) == C.PREF_PAYMENTS


def test_payments_count_below_min():
    # half the activity is payments but only 5 of them -> branch share decides
    r = _row(wire_cnt=5, branch_visits=5)
    assert DEFAULT_RULES.classify(r) == C.PREF_BRANCH


def test_payments_below_min_still_wins_fallback():
    # known quirk: with nothing dominant the biggest share wins, even payments under the minimum
    assert DEFAULT_RULES.classify(_row(wire_cnt=5)) == C.PREF_PAYMENTS


def test_rm_requires_primary_flag():
    r = _row(rm_contacts=2, branch_visits=4)
    assert DEFAULT_RULES.classify(r) == C.PREF_BRANCH
    r["has_primary_rm"] = 1
    assert DEFAULT_RULES.classify(r) == C.PREF_RM


def test_online_share():
    assert DEFAULT_RULES.classify(_row(online_sessions=7, branch_visits=3)) == C.PREF_ONLINE


def test_branch_share():
    assert DEFAULT_RULES.classify(_row(online_sessions=4, branch_visits=6)) == C.PREF_BRANCH


def test_tie_goes_to_rm():
    # no share reaches its threshold, rm ties with online -> rm wins
    r = _row(online_sessions=2, branch_visits=1, rm_contacts=2, wire_cnt=1)
    assert DEFAULT_RULES.classify(r) == C.PREF_RM


def test_shares_zero_activity():
    assert DEFAULT_RULES.shares(_row()) == {"online": 0.0, "branch": 0.0, "payments": 0.0, "rm": 0.0}


def test_shares_sum_to_one():
    sh = DEFAULT_RULES.shares(_row(online_sessions=3, branch_visits=2, wire_cnt=4, rm_contacts=1))
    assert sum(sh.values()) == pytest.approx(1.0)


def test_num_handles_garbage():
    assert SegmentRules._num({"x": "abc"}, "x") == 0.0
    assert SegmentRules._num({"x": None}, "x") == 0.0
    assert SegmentRules._num({}, "x") == 0.0
    assert SegmentRules._num({"x": "4"}, "x") == 4.0


def test_custom_thresholds_do_not_leak():
    custom = SegmentRules(payments_min=2, online_share=0.9, rm_contact_min=10)
    assert custom.PAYMENTS_MIN == 2
    assert SegmentRules.PAYMENTS_MIN == 10
    assert DEFAULT_RULES.ONLINE_SHARE == 0.60


def test_classify_many():
    rows = [_row(online_sessions=10), _row(), _row(wire_cnt=20)]
    assert DEFAULT_RULES.classify_many(rows) == [C.PREF_ONLINE, C.PREF_UNKNOWN, C.PREF_PAYMENTS]


def test_activity():
    assert DEFAULT_RULES.activity(_row(online_sessions=1, wire_cnt=2, ach_cnt=3)) == 6.0


# ---------------------------------------------------------------------------
# scenario table from the ops workshop (Feb 2025). Each row: counts, balance, primary RM flag,
# expected label. Keep in sync with the confluence page "Commercial channel rules".
SCENARIOS = [
    # branch, online, rm, wire, ach, total_bal, primary, expected
    (0, 0, 0, 0, 0, 0.0, 0, C.PREF_UNKNOWN),
    (0, 0, 0, 0, 0, 2e6, 0, C.PREF_RM),
    (1, 1, 0, 0, 0, 1.5e6, 1, C.PREF_UNKNOWN),
    (0, 3, 0, 0, 0, 0.0, 0, C.PREF_ONLINE),
    (3, 0, 0, 0, 0, 0.0, 0, C.PREF_BRANCH),
    (0, 0, 3, 0, 0, 0.0, 1, C.PREF_RM),
    (0, 0, 3, 0, 0, 0.0, 0, C.PREF_RM),          # fallback: rm is the only share
    (0, 0, 0, 10, 0, 0.0, 0, C.PREF_PAYMENTS),
    (0, 0, 0, 0, 10, 0.0, 0, C.PREF_PAYMENTS),
    (5, 5, 0, 5, 5, 0.0, 0, C.PREF_PAYMENTS),     # 10 payments, exactly 50%
    (6, 5, 0, 5, 4, 0.0, 0, C.PREF_PAYMENTS),     # 9 payments < min, but 45% is still the biggest share
    (2, 8, 2, 0, 0, 0.0, 1, C.PREF_RM),           # rm beats online when the customer has a primary
    (2, 8, 2, 0, 0, 0.0, 0, C.PREF_ONLINE),
    (4, 4, 0, 0, 0, 0.0, 0, C.PREF_BRANCH),       # 50% branch
]


@pytest.mark.parametrize("b,o,r,w,a,bal,prim,expected", SCENARIOS)
def test_scenarios(b, o, r, w, a, bal, prim, expected):
    row = _row(branch_visits=b, online_sessions=o, rm_contacts=r, wire_cnt=w, ach_cnt=a, total_bal=bal,
               has_primary_rm=prim)
    got = DEFAULT_RULES.classify(row)
    if got != expected:
        print("scenario", (b, o, r, w, a, bal, prim), "->", got)
    assert got == expected


def test_string_counts_from_csv():
    # the ops team sends csv extracts, everything arrives as strings
    row = {"branch_visits": "1", "online_sessions": "9", "rm_contacts": "0", "wire_cnt": "", "ach_cnt": None}
    assert DEFAULT_RULES.classify(row) == C.PREF_ONLINE


def test_lower_online_share():
    rules = SegmentRules(online_share=0.4)
    assert rules.classify(_row(online_sessions=5, branch_visits=6)) == C.PREF_ONLINE
    assert DEFAULT_RULES.classify(_row(online_sessions=5, branch_visits=6)) == C.PREF_BRANCH


# def test_rules_v1_compat():
#     # v1 had no payments label, everything with wires was ONLINE
#     assert old_rule({"online_sessions": 3, "branch_visits": 1}) == "ONLINE"
