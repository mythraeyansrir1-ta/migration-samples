import datetime

import pytest

from synthmart.utils import dates as d


@pytest.mark.parametrize(
    "period,n,expected",
    [
        ("202507", -2, "202505"),
        ("202507", 0, "202507"),
        ("202512", 1, "202601"),
        ("202501", -1, "202412"),
        ("202501", -13, "202312"),
        ("202411", 14, "202601"),
    ],
)
def test_add_months(period, n, expected):
    assert d.add_months(period, n) == expected


def test_period_range_inclusive():
    assert d.period_range("202410", "202502") == ["202410", "202411", "202412", "202501", "202502"]


def test_period_range_single():
    assert d.period_range("202507", "202507") == ["202507"]


def test_period_range_reversed_is_empty():
    assert d.period_range("202507", "202501") == []


def test_to_date():
    assert d.to_date("2025-07-27") == datetime.date(2025, 7, 27)
    assert d.to_date("27/07/2025", "%d/%m/%Y") == datetime.date(2025, 7, 27)


def test_days_between():
    assert d.days_between("2025-07-01", "2025-07-27") == 26
    assert d.days_between("2025-07-27", "2025-07-01") == -26
    # leap year
    assert d.days_between("2024-02-28", "2024-03-01") == 2


def test_today_str_format():
    s = d.today_str()
    assert len(s) == 10
    assert datetime.datetime.strptime(s, d.DATE_FMT)


def test_bad_date_raises():
    with pytest.raises(ValueError):
        d.to_date("2025-13-01")


def test_add_months_matches_ml_utils():
    from synthmart.ml_model.Utils.dates import prior_period
    for p in ["202501", "202507", "202512"]:
        for n in range(0, 15):
            assert d.add_months(p, -n) == prior_period(p, n)


def test_period_range_year_boundary():
    out = d.period_range("202411", "202502")
    assert out == ["202411", "202412", "202501", "202502"]
