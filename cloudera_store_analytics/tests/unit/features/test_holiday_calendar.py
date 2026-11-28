"""Tests for store_analytics.features.holiday_calendar (pure Python)."""
import datetime

import pytest

from store_analytics.features import holiday_calendar as hc

from sa_testkit import sample_rows

D = datetime.date


def test_holidays_2023_dates_and_names():
    holidays = hc.holidays_for_year(2023)
    assert holidays == {
        D(2023, 1, 1): "New Year's Day",
        D(2023, 3, 1): "Founders Day",
        D(2023, 7, 4): "Independence Day",
        D(2023, 10, 9): "Harvest Day",
        D(2023, 11, 23): "Thanksgiving Day",
        D(2023, 11, 24): "Black Friday",
        D(2023, 12, 24): "Christmas Eve",
        D(2023, 12, 25): "Christmas Day",
    }


@pytest.mark.parametrize("year", [2019, 2020, 2023, 2024, 2025, 2028])
def test_matches_fixture_calendar_used_by_dim_date_rows(year):
    # sa_testkit builds dim_date sample rows from its own copy of the rules
    assert hc.holidays_for_year(year) == sample_rows.holidays_for_year(year)


def test_returned_dict_is_a_copy():
    first = hc.holidays_for_year(2024)
    first.clear()
    assert len(hc.holidays_for_year(2024)) == 8


def test_black_friday_is_day_after_thanksgiving_every_year():
    for year in range(2015, 2035):
        by_name = dict((name, day) for day, name in hc.holidays_for_year(year).items())
        assert by_name["Black Friday"] - by_name["Thanksgiving Day"] == datetime.timedelta(days=1)
        assert by_name["Thanksgiving Day"].weekday() == hc.THURSDAY
        assert by_name["Harvest Day"].weekday() == hc.MONDAY
        assert 8 <= by_name["Harvest Day"].day <= 14


def test_is_holiday_and_name_accept_strings_and_datetimes():
    assert hc.is_holiday("2024-07-04")
    assert hc.holiday_name(datetime.datetime(2024, 12, 25, 10, 0)) == "Christmas Day"
    assert hc.holiday_name("20240301") == "Founders Day"
    assert not hc.is_holiday(D(2024, 1, 15))
    assert hc.holiday_name(D(2024, 1, 15)) is None


def test_nth_weekday_including_last():
    assert hc.nth_weekday(2024, 11, hc.THURSDAY, 4) == D(2024, 11, 28)
    assert hc.nth_weekday(2024, 5, hc.MONDAY, hc.LAST) == D(2024, 5, 27)
    assert hc.nth_weekday(2023, 12, hc.SUNDAY, hc.LAST) == D(2023, 12, 31)
    with pytest.raises(ValueError):
        hc.nth_weekday(2023, 2, hc.THURSDAY, 5)
    with pytest.raises(ValueError):
        hc.nth_weekday(2024, 2, hc.THURSDAY, 0)


def test_observed_dates_move_weekend_fixed_holidays():
    observed = hc.holidays_for_year(2022, observed=True)
    # 2022-12-25 is a Sunday, 2022-12-24 a Saturday
    assert observed[D(2022, 12, 26)] == "Christmas Day"
    assert observed[D(2022, 12, 23)] == "Christmas Eve"
    # nth-weekday holidays never move
    assert observed[D(2022, 11, 24)] == "Thanksgiving Day"


def test_store_closed_days():
    assert hc.is_store_closed(D(2023, 11, 23))
    assert hc.is_store_closed(D(2023, 12, 25))
    assert not hc.is_store_closed(D(2023, 11, 24))
    assert not hc.is_store_closed(D(2023, 11, 25))


def test_holidays_between_is_ordered_and_inclusive():
    found = hc.holidays_between(D(2023, 11, 23), D(2024, 1, 1))
    assert [name for _, name in found] == ["Thanksgiving Day", "Black Friday", "Christmas Eve", "Christmas Day",
                                           "New Year's Day"]
    assert hc.holidays_between(D(2024, 1, 2), D(2024, 1, 1)) == []


def test_retail_events_and_regional_boxing_day():
    events = hc.retail_events_for_year(2023)
    assert events[D(2023, 11, 27)] == "Cyber Monday"
    assert events[D(2023, 12, 23)] == "Super Saturday"
    assert events[D(2023, 5, 14)] == "Mother's Day"
    assert D(2023, 12, 26) not in events
    assert hc.retail_events_for_year(2023, region_cd="R04")[D(2023, 12, 26)] == "Boxing Day"
    assert D(2023, 12, 26) not in hc.retail_events_for_year(2023, region_cd="R01")


def test_super_saturday_when_christmas_eve_is_a_saturday():
    # 2022-12-24 is a Saturday -> the Saturday before
    assert hc.retail_events_for_year(2022)[D(2022, 12, 17)] == "Super Saturday"


def test_event_name_prefers_holiday():
    assert hc.event_name(D(2023, 11, 24)) == "Black Friday"
    assert hc.event_name(D(2023, 10, 31)) == "Halloween"
    assert hc.event_name(D(2023, 10, 30)) is None


def test_next_holiday_and_days_to_next():
    assert hc.next_holiday(D(2024, 1, 15)) == (D(2024, 3, 1), "Founders Day")
    assert hc.days_to_next_holiday(D(2024, 2, 29)) == 1
    assert hc.days_to_next_holiday(D(2024, 3, 1)) == 0


def test_holiday_weeks():
    weeks = hc.holiday_week_starts(D(2023, 11, 1), D(2023, 12, 31))
    assert weeks == [D(2023, 11, 19), D(2023, 12, 24), D(2023, 12, 31)]
    assert hc.is_holiday_week(D(2023, 11, 19))
    assert hc.is_holiday_week(D(2023, 11, 22))  # any day of the week works
    assert not hc.is_holiday_week(D(2024, 1, 14))
    with_events = hc.holiday_week_starts(D(2023, 11, 1), D(2023, 12, 31), include_events=True)
    assert D(2023, 11, 26) in with_events  # Cyber Monday week


def test_peak_season():
    assert hc.is_peak_season(D(2023, 11, 24))
    assert hc.is_peak_season(D(2023, 12, 31))
    assert not hc.is_peak_season(D(2023, 11, 23))
    assert not hc.is_peak_season(D(2024, 1, 1))


def test_baseline_exclusion_dates_cover_buffer_and_clip_to_range():
    dates = hc.baseline_exclusion_dates(D(2023, 11, 1), D(2023, 11, 30), buffer_days=2)
    assert dates[0] == D(2023, 11, 21)
    assert dates[-1] == D(2023, 11, 26)
    assert len(dates) == 6
    clipped = hc.baseline_exclusion_dates(D(2023, 11, 24), D(2023, 11, 24), buffer_days=3)
    assert clipped == [D(2023, 11, 24)]


def test_calendar_rows():
    rows = hc.calendar_rows(D(2023, 12, 24), D(2023, 12, 26), region_cd="R04")
    assert [r["holiday_name"] for r in rows] == ["Christmas Eve", "Christmas Day", None]
    assert rows[1]["is_store_closed"] is True
    assert rows[2]["event_name"] == "Boxing Day"
    assert all(r["week_start_date"] == D(2023, 12, 24) for r in rows)


def test_year_out_of_range():
    with pytest.raises(ValueError):
        hc.holidays_for_year(1890)
