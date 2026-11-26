import datetime as dt

import pytest

from synthmart.common import date_utils as du


def test_parse_and_format_accept_dates_and_strings():
    assert du.to_date_str(dt.date(2024, 3, 31)) == "2024-03-31"
    assert du.to_date_str(dt.datetime(2024, 3, 31, 23, 59)) == "2024-03-31"
    assert du.parse_date("2024-03-31") == dt.date(2024, 3, 31)


def test_date_range_is_inclusive_and_handles_leap_day():
    assert du.date_range("2024-02-28", "2024-03-01") == ["2024-02-28", "2024-02-29", "2024-03-01"]
    assert du.date_range("2024-03-31", "2024-03-31") == ["2024-03-31"]
    with pytest.raises(ValueError):
        du.date_range("2024-03-31", "2024-03-01")


def test_month_helpers():
    assert du.month_key("2024-03-31") == "2024-03"
    assert du.first_day_of_month("2024-03-31") == "2024-03-01"
    assert du.last_day_of_month("2024-02-10") == "2024-02-29"
    assert du.is_month_end("2024-03-31")
    assert not du.is_month_end("2024-03-30")
    assert du.months_between("2023-11-15", "2024-03-31") == 4


def test_lookback_and_previous_business_day():
    assert du.lookback("2024-03-31", 30) == "2024-03-01"
    assert du.previous_business_day("2024-04-01") == "2024-03-29"  # Monday -> Friday
    assert du.previous_business_day("2024-03-27") == "2024-03-26"
