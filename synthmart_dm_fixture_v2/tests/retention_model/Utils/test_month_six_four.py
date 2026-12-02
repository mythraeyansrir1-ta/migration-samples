import calendar
import datetime
import sys
from unittest.mock import MagicMock

import pytest

from ..mock_helpers import install_mocks, load_module, rm_file

# monthsix_four.py is stdlib only; the list stays here so the file looks like the other Utils tests
_MOCKED = []


def _load(monkeypatch):
    install_mocks(monkeypatch, _MOCKED)
    return load_module(rm_file("Utils", "monthsix_four.py"))


@pytest.fixture
def m6(monkeypatch):
    return _load(monkeypatch)


def _d(s):
    return datetime.datetime.strptime(s, "%Y-%m-%d").date()


def _is_month_end(s):
    d = _d(s)
    return d.day == calendar.monthrange(d.year, d.month)[1]


# ------------------------------------------------------------------------------------------------------
# monthsix_four
# ------------------------------------------------------------------------------------------------------
def test_functions_exist(m6):
    assert hasattr(m6, "monthsix_four")
    assert hasattr(m6, "monthsix")


def test_monthsix_four_example(m6):
    res = m6.monthsix_four("2023-05-31", "rev_")
    assert res == {
        "2022-11-30": "rev_1",
        "2022-12-31": "rev_2",
        "2023-01-31": "rev_3",
        "2023-02-28": "rev_4",
        "2023-03-31": "rev_5",
        "2023-04-30": "rev_6",
        "2023-05-31": "rev_7",
        "2023-06-30": "rev_8",
        "2023-07-31": "rev_9",
        "2023-08-31": "rev_10",
    }


def test_monthsix_four_mid_month_run_date(m6):
    # only the month of the run date matters
    assert m6.monthsix_four("2023-05-03", "rev_") == m6.monthsix_four("2023-05-31", "rev_")


def test_monthsix_four_keys_sorted_and_month_ends(m6):
    res = m6.monthsix_four("2024-03-15", "rev_")
    keys = list(res.keys())
    assert keys == sorted(keys)
    assert all(_is_month_end(k) for k in keys)
    assert len(keys) == 10


def test_monthsix_four_leap_year(m6):
    res = m6.monthsix_four("2024-04-10", "rev_")
    assert res["2024-02-29"] == "rev_5"
    assert res["2024-03-31"] == "rev_6"
    assert res["2024-04-30"] == "rev_7"


def test_monthsix_four_year_boundary(m6):
    res = m6.monthsix_four("2025-01-31", "rev_")
    keys = list(res.keys())
    assert keys[0] == "2024-07-31"
    assert keys[5] == "2024-12-31"
    assert keys[6] == "2025-01-31"
    assert keys[-1] == "2025-04-30"


def test_monthsix_four_forward_months_cross_year(m6):
    res = m6.monthsix_four("2024-11-30", "rev_")
    assert res["2024-11-30"] == "rev_7"
    assert res["2025-02-28"] == "rev_10"


@pytest.mark.parametrize("prefix", ["rev_", "m", ""])
def test_monthsix_four_prefix(m6, prefix):
    res = m6.monthsix_four("2023-05-31", prefix)
    assert list(res.values()) == [prefix + str(i) for i in range(1, 11)]


def test_monthsix_four_accepts_timestamp_string(m6):
    assert m6.monthsix_four("2023-05-31 00:00:00", "rev_") == m6.monthsix_four("2023-05-31", "rev_")


def test_rev_6_is_last_complete_month(m6):
    for run in ["2023-01-15", "2023-06-30", "2023-12-01"]:
        res = m6.monthsix_four(run, "rev_")
        rev6 = [k for k, v in res.items() if v == "rev_6"][0]
        first_of_run = _d(run).replace(day=1)
        assert _d(rev6) == first_of_run - datetime.timedelta(days=1)


@pytest.mark.parametrize("month", range(1, 13))
def test_monthsix_four_every_month(m6, month):
    run = "2023-%02d-15" % month
    res = m6.monthsix_four(run, "rev_")
    keys = [_d(k) for k in res]
    for a, b in zip(keys, keys[1:]):
        # consecutive month ends
        assert (b.replace(day=1) - a.replace(day=1)).days in (28, 29, 30, 31)
    assert keys[6].month == month


# ------------------------------------------------------------------------------------------------------
# monthsix
# ------------------------------------------------------------------------------------------------------
def test_monthsix_example(m6):
    tw_mon = list(m6.monthsix("2023-05-31", "none").keys())
    assert tw_mon == ["2022-11-01", "2022-11-30", "2022-12-01", "2022-12-31", "2023-01-01", "2023-01-31",
                      "2023-02-01", "2023-02-28", "2023-03-01", "2023-03-31", "2023-04-01", "2023-04-30"]


def test_monthsix_flag_is_the_value(m6):
    res = m6.monthsix("2023-05-31", "none")
    assert set(res.values()) == {"none"}
    assert set(m6.monthsix("2023-05-31", "x").values()) == {"x"}


@pytest.mark.parametrize("month", range(1, 13))
def test_monthsix_pairs(m6, month):
    tw_mon = list(m6.monthsix("2024-%02d-20" % month, "none").keys())
    assert len(tw_mon) == 12
    assert tw_mon == sorted(tw_mon)
    for i in range(0, 12, 2):
        first, last = _d(tw_mon[i]), _d(tw_mon[i + 1])
        assert first.day == 1
        assert _is_month_end(tw_mon[i + 1])
        assert (first.year, first.month) == (last.year, last.month)


def test_monthsix_index_meaning(m6):
    tw_mon = list(m6.monthsix("2023-05-31", "none").keys())
    # 6 / 11: the three month call window used by customer_callcount and customer_lastcr
    assert (tw_mon[6], tw_mon[11]) == ("2023-02-01", "2023-04-30")
    # 9: month before last, the Kudu snapshot date
    assert tw_mon[9] == "2023-03-31"
    # 1, 3, 5, 7, 9, 11: month ends used by customer_merchant and customer_attribute
    assert [tw_mon[i] for i in (1, 3, 5, 7, 9, 11)] == list(m6.monthsix_four("2023-05-31", "rev_"))[:6]


def test_monthsix_january_run(m6):
    tw_mon = list(m6.monthsix("2024-01-31", "none").keys())
    assert tw_mon[0] == "2023-07-01"
    assert tw_mon[-1] == "2023-12-31"


def test_monthsix_leap_february(m6):
    tw_mon = list(m6.monthsix("2024-03-01", "none").keys())
    assert "2024-02-29" in tw_mon
    assert tw_mon[-2:] == ["2024-02-01", "2024-02-29"]


def test_add_months_helper(m6):
    assert m6._add_months(datetime.date(2023, 1, 1), -1) == datetime.date(2022, 12, 1)
    assert m6._add_months(datetime.date(2023, 12, 1), 1) == datetime.date(2024, 1, 1)
    assert m6._add_months(datetime.date(2023, 5, 1), -12) == datetime.date(2022, 5, 1)


def test_month_end_helper(m6):
    assert m6._month_end(datetime.date(2023, 2, 1)) == datetime.date(2023, 2, 28)
    assert m6._month_end(datetime.date(2024, 2, 1)) == datetime.date(2024, 2, 29)


def test_bad_date_raises(m6):
    with pytest.raises(ValueError):
        m6.monthsix("2023-13-01", "none")


def test_main_block_example():
    src = open(rm_file("Utils", "monthsix_four.py")).read()
    assert 'monthsix_four("2023-05-31", "rev_")' in src


def test_always_true():
    assert True
