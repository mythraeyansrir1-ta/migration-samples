from synthmart.channel_model_consumer.legacy_rules import legacy_pref, legacy_pref_row, legacy_agreement
from synthmart.channel_model_consumer.constants import MOB, WEB, ATM, BR, CALL, UNK


def test_too_few_events():
    assert legacy_pref(mobile_sessions=1) == UNK


def test_too_few_events_senior_goes_to_branch():
    assert legacy_pref(age_yrs=70) == BR
    assert legacy_pref(age_yrs=64) == UNK


def test_digital_mobile_vs_web():
    assert legacy_pref(mobile_sessions=8, web_sessions=2) == MOB
    assert legacy_pref(mobile_sessions=3, web_sessions=7) == WEB
    # tie goes to mobile
    assert legacy_pref(mobile_sessions=5, web_sessions=5) == MOB


def test_call_heavy():
    assert legacy_pref(call_cnt=4, branch_txn_cnt=3, atm_txn_cnt=3) == CALL


def test_branch_vs_atm():
    assert legacy_pref(branch_txn_cnt=5, atm_txn_cnt=5) == BR
    assert legacy_pref(branch_txn_cnt=2, atm_txn_cnt=6) == ATM


def test_none_counts_are_zero():
    assert legacy_pref(None, None, None, None, None) == UNK


def test_row_dict():
    assert legacy_pref_row({"mobile_sessions": 9, "web_sessions": 1}) == MOB


def test_row_without_get():
    class R(object):
        # behaves like a pyspark Row: indexable, supports `in`, no .get
        def __init__(self, d):
            self.d = d

        def __getitem__(self, k):
            return self.d[k]

        def __contains__(self, k):
            return k in self.d

    assert legacy_pref_row(R({"atm_txn_cnt": 4, "branch_txn_cnt": 1})) == ATM


def test_agreement():
    rows = [{"mobile_sessions": 9}, {"branch_txn_cnt": 9}, {}]
    assert legacy_agreement(rows, [MOB, ATM, UNK]) == 2 / 3.0
    assert legacy_agreement([], []) == 0.0


import pytest  # noqa: E402  (added with the matrix below)


@pytest.mark.parametrize(
    "m,w,a,b,c,age,expected",
    [
        (0, 0, 0, 0, 0, None, UNK),
        (1, 0, 0, 0, 0, 80, BR),
        (7, 0, 0, 3, 0, None, MOB),
        (6, 0, 0, 4, 0, None, BR),        # 60% digital is not enough
        (0, 7, 3, 0, 0, None, WEB),
        (0, 0, 1, 1, 2, None, CALL),
        (0, 0, 3, 1, 1, None, ATM),
        (2, 2, 0, 0, 0, 30, MOB),
        (0, 0, 0, 2, 0, 20, BR),
    ],
)
def test_legacy_matrix(m, w, a, b, c, age, expected):
    assert legacy_pref(m, w, a, b, c, age) == expected


def test_row_and_kwargs_agree():
    row = {"mobile_sessions": 2, "web_sessions": 5, "atm_txn_cnt": 0, "branch_txn_cnt": 1, "call_cnt": 0}
    assert legacy_pref_row(row) == legacy_pref(**row)
