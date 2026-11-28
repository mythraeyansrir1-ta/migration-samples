"""Tests for store_analytics.common.date_utils (plain dates + the 4-5-4 fiscal calendar)."""
import datetime

import pytest

from store_analytics.common import date_utils as du

D = datetime.date


# ---------------------------------------------------------------------------------------------
# parsing / formatting
# ---------------------------------------------------------------------------------------------
@pytest.mark.parametrize("value", [
    "2024-01-15",
    "20240115",
    "2024/01/15",
    "2024-01-15 08:30:00",
    "2024-01-15T08:30:00Z",
    "2024-01-15 08:30:00.123456",
    " 2024-01-15 ",
    datetime.datetime(2024, 1, 15, 23, 59, 59),
    D(2024, 1, 15),
])
def test_parse_date_accepts_supported_forms(value):
    assert du.parse_date(value) == D(2024, 1, 15)


@pytest.mark.parametrize("value", ["2024-13-01", "2024-02-30", "15/01/2024", "Jan 15 2024", "2024-1", "", None])
def test_parse_date_rejects_invalid_values(value):
    with pytest.raises(ValueError):
        du.parse_date(value)


def test_format_helpers():
    assert du.format_date("20240115") == "2024-01-15"
    assert du.format_date(D(2024, 1, 15), "%d.%m.%Y") == "15.01.2024"
    assert du.format_date(datetime.datetime(2024, 1, 15, 7, 5, 3), "%Y-%m-%d %H:%M:%S") == "2024-01-15 07:05:03"
    assert du.compact("2024-01-15") == "20240115"
    assert du.month_id("2024-01-15") == "2024-01"
    assert du.parse_month_id("2024-01") == D(2024, 1, 1)


@pytest.mark.parametrize("value", ["2024-13", "2024/01", "24-01"])
def test_parse_month_id_rejects_bad_values(value):
    with pytest.raises(ValueError):
        du.parse_month_id(value)


def test_utc_now_is_naive():
    now = du.utc_now()
    assert now.tzinfo is None
    reference = datetime.datetime.now(datetime.timezone.utc).replace(tzinfo=None)
    assert abs((now - reference).total_seconds()) < 5
    assert du.utc_today() == reference.date() or abs((du.utc_today() - reference.date()).days) == 1


# ---------------------------------------------------------------------------------------------
# calendar arithmetic
# ---------------------------------------------------------------------------------------------
def test_yesterday_handles_month_and_leap_boundaries():
    assert du.yesterday("2024-03-01") == D(2024, 2, 29)
    assert du.yesterday(D(2024, 1, 1)) == D(2023, 12, 31)
    assert du.yesterday() == du.utc_today() - datetime.timedelta(days=1)


def test_date_range_is_inclusive_and_empty_when_reversed():
    assert du.date_range("2024-01-30", "2024-02-02") == [D(2024, 1, 30), D(2024, 1, 31), D(2024, 2, 1), D(2024, 2, 2)]
    assert du.date_range("2024-01-15", "2024-01-15") == [D(2024, 1, 15)]
    assert du.date_range("2024-02-02", "2024-01-30") == []


def test_add_days_and_days_between():
    assert du.add_days("2024-02-28", 2) == D(2024, 3, 1)
    assert du.days_between("2024-01-01", "2024-03-01") == 60
    assert du.days_between("2024-03-01", "2024-01-01") == -60


@pytest.mark.parametrize("day, expected_start", [
    (D(2024, 1, 14), D(2024, 1, 14)),   # Sunday
    (D(2024, 1, 15), D(2024, 1, 14)),   # Monday
    (D(2024, 1, 20), D(2024, 1, 14)),   # Saturday
    (D(2024, 1, 21), D(2024, 1, 21)),
    (D(2024, 3, 1), D(2024, 2, 25)),
])
def test_week_start_is_sunday(day, expected_start):
    assert du.week_start(day) == expected_start
    assert du.week_end(day) == expected_start + datetime.timedelta(days=6)
    assert du.week_start(day).weekday() == 6


def test_is_week_end_only_on_saturday():
    assert du.is_week_end("2024-01-20")
    assert not du.is_week_end("2024-01-21")
    assert [d.day for d in du.date_range("2024-01-14", "2024-01-20") if du.is_week_end(d)] == [20]


def test_month_boundaries():
    assert du.month_start("2024-02-17") == D(2024, 2, 1)
    assert du.month_end("2024-02-10") == D(2024, 2, 29)
    assert du.month_end("2023-02-10") == D(2023, 2, 28)
    assert du.month_end("2024-12-01") == D(2024, 12, 31)
    assert du.is_month_end("2024-04-30")
    assert not du.is_month_end("2024-04-29")


@pytest.mark.parametrize("start, months, expected", [
    (D(2024, 1, 31), 1, D(2024, 2, 29)),
    (D(2023, 1, 31), 1, D(2023, 2, 28)),
    (D(2024, 3, 31), -1, D(2024, 2, 29)),
    (D(2024, 1, 15), -13, D(2022, 12, 15)),
    (D(2023, 12, 15), 1, D(2024, 1, 15)),
    (D(2024, 1, 15), 0, D(2024, 1, 15)),
    (D(2019, 2, 1), 60, D(2024, 2, 1)),
])
def test_add_months_clamps_day(start, months, expected):
    assert du.add_months(start, months) == expected


def test_months_between_ignores_day_of_month():
    assert du.months_between("2024-01-31", "2024-02-01") == 1
    assert du.months_between("2019-02-01", "2024-01-31") == 59
    assert du.months_between("2024-05-01", "2024-02-28") == -3


def test_month_ids_between():
    assert du.month_ids_between("2023-11-15", "2024-01-02") == ["2023-11", "2023-12", "2024-01"]
    assert len(du.month_ids_between("2019-02-01", "2024-01-31")) == 60
    assert du.month_ids_between("2024-03-01", "2024-01-01") == []


def test_same_day_last_year_keeps_weekday():
    assert du.same_day_last_year("2024-01-15") == D(2023, 1, 16)
    for day in du.date_range("2024-02-25", "2024-03-05"):
        comparable = du.same_day_last_year(day)
        assert comparable.weekday() == day.weekday()
        assert (day - comparable).days == 364


# ---------------------------------------------------------------------------------------------
# fiscal years
# ---------------------------------------------------------------------------------------------
@pytest.mark.parametrize("year, expected", [
    (2017, D(2017, 1, 29)),
    (2018, D(2018, 2, 4)),
    (2019, D(2019, 2, 3)),
    (2020, D(2020, 2, 2)),
    (2021, D(2021, 1, 31)),
    (2022, D(2022, 1, 30)),
    (2023, D(2023, 1, 29)),
    (2024, D(2024, 2, 4)),
    (2025, D(2025, 2, 2)),
    (2026, D(2026, 2, 1)),
])
def test_fiscal_year_start_is_sunday_closest_to_feb_first(year, expected):
    start = du.fiscal_year_start(year)
    assert start == expected
    assert start.weekday() == 6
    assert abs((start - D(year, 2, 1)).days) <= 3


def test_fy2023_is_a_53_week_year():
    assert du.fiscal_year_start(2023) == D(2023, 1, 29)
    assert du.fiscal_year_end(2023) == D(2024, 2, 3)
    assert du.weeks_in_fiscal_year(2023) == 53
    assert du.is_53_week_year(2023)
    assert du.fiscal_year_start(2024) == D(2024, 2, 4)


@pytest.mark.parametrize("year, weeks", [(2017, 53), (2018, 52), (2022, 52), (2023, 53), (2024, 52), (2028, 53)])
def test_weeks_in_fiscal_year(year, weeks):
    assert du.weeks_in_fiscal_year(year) == weeks


def test_53_week_years_in_a_decade_follow_the_closest_sunday_rule():
    assert [y for y in range(2015, 2031) if du.is_53_week_year(y)] == [2017, 2023, 2028]


@pytest.mark.parametrize("year", [1800, 2500, "abc"])
def test_fiscal_year_start_rejects_out_of_range(year):
    with pytest.raises(ValueError):
        du.fiscal_year_start(year)


@pytest.mark.parametrize("day, fiscal_year", [
    (D(2023, 1, 28), 2022),
    (D(2023, 1, 29), 2023),
    (D(2024, 1, 15), 2023),
    (D(2024, 2, 3), 2023),
    (D(2024, 2, 4), 2024),
    (D(2024, 12, 31), 2024),
    (D(2025, 2, 1), 2024),
])
def test_fiscal_year_of(day, fiscal_year):
    assert du.fiscal_year_of(day) == fiscal_year


# ---------------------------------------------------------------------------------------------
# periods / weeks
# ---------------------------------------------------------------------------------------------
def test_period_weeks_put_the_extra_week_into_period_12():
    assert du.period_weeks(2023) == [4, 5, 4, 4, 5, 4, 4, 5, 4, 4, 5, 5]
    assert du.period_weeks(2024) == [4, 5, 4, 4, 5, 4, 4, 5, 4, 4, 5, 4]
    assert sum(du.period_weeks(2023)) == 53
    assert sum(du.period_weeks(2024)) == 52


def test_period_weeks_other_patterns_and_unknown_pattern():
    assert du.period_weeks(2024, "4-4-5")[:3] == [4, 4, 5]
    assert du.period_weeks(2024, "5-4-4")[:3] == [5, 4, 4]
    with pytest.raises(ValueError):
        du.period_weeks(2024, "4-5-5")


@pytest.mark.parametrize("year, period, start, end", [
    (2023, 1, D(2023, 1, 29), D(2023, 2, 25)),
    (2023, 2, D(2023, 2, 26), D(2023, 4, 1)),
    (2023, 11, D(2023, 11, 26), D(2023, 12, 30)),
    (2023, 12, D(2023, 12, 31), D(2024, 2, 3)),
    (2024, 1, D(2024, 2, 4), D(2024, 3, 2)),
    (2024, 12, D(2025, 1, 5), D(2025, 2, 1)),
])
def test_fiscal_period_bounds(year, period, start, end):
    assert du.fiscal_period_bounds(year, period) == (start, end)


def test_fy2023_p12_has_five_weeks():
    start, end = du.fiscal_period_bounds(2023, 12)
    assert (end - start).days + 1 == 35
    assert du.fiscal_period_bounds(2024, 12)[1] - du.fiscal_period_bounds(2024, 12)[0] == datetime.timedelta(days=27)


@pytest.mark.parametrize("period", [0, 13, -1])
def test_fiscal_period_bounds_rejects_invalid_period(period):
    with pytest.raises(ValueError):
        du.fiscal_period_bounds(2023, period)


def test_standard_run_date_is_fy2023_p12_week_51():
    info = du.fiscal_period_info("2024-01-15")
    assert info == du.FiscalPeriod(2023, 4, 12, 51, D(2023, 12, 31), D(2024, 2, 3))
    assert du.fiscal_period_id("2024-01-15") == "FY2023P12"
    assert not du.is_fiscal_period_end("2024-01-15")


@pytest.mark.parametrize("day, expected", [
    (D(2023, 1, 29), (2023, 1, 1, 1)),
    (D(2023, 2, 25), (2023, 1, 1, 4)),
    (D(2023, 2, 26), (2023, 1, 2, 5)),
    (D(2023, 4, 30), (2023, 2, 4, 14)),
    (D(2023, 12, 30), (2023, 4, 11, 48)),
    (D(2023, 12, 31), (2023, 4, 12, 49)),
    (D(2024, 2, 3), (2023, 4, 12, 53)),
    (D(2024, 2, 4), (2024, 1, 1, 1)),
    (D(2025, 2, 1), (2024, 4, 12, 52)),
])
def test_fiscal_period_info_edges(day, expected):
    info = du.fiscal_period_info(day)
    assert (info.fiscal_year, info.fiscal_quarter, info.fiscal_period, info.fiscal_week) == expected


def test_period_and_year_ends():
    assert du.is_fiscal_period_end("2023-12-30")
    assert du.is_fiscal_period_end("2024-02-03")
    assert du.is_fiscal_year_end("2024-02-03")
    assert not du.is_fiscal_year_end("2023-12-30")
    assert not du.is_fiscal_period_end("2024-02-04")


def test_fiscal_period_id_is_zero_padded():
    assert du.fiscal_period_id("2024-02-04") == "FY2024P01"
    assert du.format_fiscal_period_id(2024, 9) == "FY2024P09"
    assert sorted(["FY2024P10", "FY2024P02", "FY2024P01"]) == ["FY2024P01", "FY2024P02", "FY2024P10"]


@pytest.mark.parametrize("value, expected", [("FY2023P12", (2023, 12)), ("FY2024P1", (2024, 1)),
                                             ("fy2024p03", (2024, 3))])
def test_parse_fiscal_period_id(value, expected):
    assert du.parse_fiscal_period_id(value) == expected


@pytest.mark.parametrize("value", ["FY2023P13", "FY2023P00", "2023P12", "FY23P12", ""])
def test_parse_fiscal_period_id_rejects_garbage(value):
    with pytest.raises(ValueError):
        du.parse_fiscal_period_id(value)


def test_fiscal_period_from_id():
    period = du.fiscal_period_from_id("FY2023P12")
    assert period.period_start == D(2023, 12, 31)
    assert period.period_end == D(2024, 2, 3)
    assert period.fiscal_week == 49


def test_fiscal_quarter_and_week_bounds():
    assert du.fiscal_quarter_bounds(2023, 4) == (D(2023, 10, 29), D(2024, 2, 3))
    assert du.fiscal_quarter_bounds(2023, 1) == (D(2023, 1, 29), D(2023, 4, 29))
    assert du.fiscal_week_bounds(2023, 53) == (D(2024, 1, 28), D(2024, 2, 3))
    assert du.fiscal_week_bounds(2024, 1) == (D(2024, 2, 4), D(2024, 2, 10))
    with pytest.raises(ValueError):
        du.fiscal_week_bounds(2024, 53)
    with pytest.raises(ValueError):
        du.fiscal_quarter_bounds(2024, 5)


def test_previous_and_next_period_roll_over_years():
    assert du.previous_fiscal_period(2024, 1) == (2023, 12)
    assert du.previous_fiscal_period(2024, 7) == (2024, 6)
    assert du.next_fiscal_period(2023, 12) == (2024, 1)
    assert du.next_fiscal_period(2023, 3) == (2023, 4)


def test_fiscal_periods_in_year_cover_the_year_without_gaps():
    periods = du.fiscal_periods_in_year(2023)
    assert len(periods) == 12
    assert periods[0].period_start == du.fiscal_year_start(2023)
    assert periods[-1].period_end == du.fiscal_year_end(2023)
    for earlier, later in zip(periods, periods[1:]):
        assert later.period_start == earlier.period_end + datetime.timedelta(days=1)
    assert [p.fiscal_week for p in periods][:4] == [1, 5, 10, 14]
    assert sum((p.period_end - p.period_start).days + 1 for p in periods) == 371


def test_fiscal_periods_between_spans_year_boundary():
    periods = du.fiscal_periods_between("2024-01-15", "2024-03-05")
    assert [du.format_fiscal_period_id(p.fiscal_year, p.fiscal_period) for p in periods] == \
        ["FY2023P12", "FY2024P01", "FY2024P02"]
    assert du.fiscal_periods_between("2024-03-05", "2024-01-15") == []


def test_trailing_fiscal_periods_for_rolling_13_periods():
    periods = du.trailing_fiscal_periods("2024-01-15", 13)
    ids = [du.format_fiscal_period_id(p.fiscal_year, p.fiscal_period) for p in periods]
    assert ids[0] == "FY2022P12"
    assert ids[-1] == "FY2023P12"
    assert len(set(ids)) == 13
    completed = du.trailing_fiscal_periods("2024-01-15", 13, include_current=False)
    assert du.format_fiscal_period_id(completed[-1].fiscal_year, completed[-1].fiscal_period) == "FY2023P11"
    assert du.format_fiscal_period_id(completed[0].fiscal_year, completed[0].fiscal_period) == "FY2022P11"
    assert du.trailing_fiscal_periods("2024-01-15", 0) == []


def test_every_day_maps_to_a_consistent_period():
    days = du.date_range(du.fiscal_year_start(2021), du.fiscal_year_end(2025))
    previous = None
    for day in days:
        info = du.fiscal_period_info(day)
        assert info.period_start <= day <= info.period_end
        assert info.period_start.weekday() == 6 and info.period_end.weekday() == 5
        assert 1 <= info.fiscal_week <= du.weeks_in_fiscal_year(info.fiscal_year)
        assert info.fiscal_quarter == (info.fiscal_period - 1) // 3 + 1
        if previous is not None and previous.period_end < day:
            assert day == previous.period_end + datetime.timedelta(days=1)
            assert (info.fiscal_year, info.fiscal_period) == du.next_fiscal_period(previous.fiscal_year,
                                                                                    previous.fiscal_period)
        previous = info


# ---------------------------------------------------------------------------------------------
# chunking
# ---------------------------------------------------------------------------------------------
def test_chunk_date_range():
    assert du.chunk_date_range("2024-01-01", "2024-01-10", 4) == [
        (D(2024, 1, 1), D(2024, 1, 4)), (D(2024, 1, 5), D(2024, 1, 8)), (D(2024, 1, 9), D(2024, 1, 10))]
    assert du.chunk_date_range("2024-01-01", "2024-01-01", 7) == [(D(2024, 1, 1), D(2024, 1, 1))]
    assert du.chunk_date_range("2024-01-02", "2024-01-01", 7) == []
    with pytest.raises(ValueError):
        du.chunk_date_range("2024-01-01", "2024-01-10", 0)


def test_chunk_by_week_aligns_to_sunday():
    assert du.chunk_by_unit("2024-01-03", "2024-01-20", "week") == [
        (D(2024, 1, 3), D(2024, 1, 6)), (D(2024, 1, 7), D(2024, 1, 13)), (D(2024, 1, 14), D(2024, 1, 20))]
    assert du.chunk_by_unit("2024-01-03", "2024-01-20", "week", size=2) == [
        (D(2024, 1, 3), D(2024, 1, 13)), (D(2024, 1, 14), D(2024, 1, 20))]


def test_chunk_by_month_with_size():
    assert du.chunk_by_unit("2024-01-15", "2024-05-03", "month", size=2) == [
        (D(2024, 1, 15), D(2024, 2, 29)), (D(2024, 3, 1), D(2024, 4, 30)), (D(2024, 5, 1), D(2024, 5, 3))]


def test_chunk_by_fiscal_period_is_clipped_to_the_window():
    chunks = du.chunk_by_unit("2023-11-01", "2024-02-10", "fiscal_period")
    assert chunks == [
        (D(2023, 11, 1), D(2023, 11, 25)),
        (D(2023, 11, 26), D(2023, 12, 30)),
        (D(2023, 12, 31), D(2024, 2, 3)),
        (D(2024, 2, 4), D(2024, 2, 10)),
    ]


def test_chunk_by_day_and_invalid_unit():
    assert du.chunk_by_unit("2024-01-01", "2024-01-03", "day") == [
        (D(2024, 1, 1), D(2024, 1, 1)), (D(2024, 1, 2), D(2024, 1, 2)), (D(2024, 1, 3), D(2024, 1, 3))]
    assert du.chunk_by_unit("2024-01-03", "2024-01-01", "month") == []
    with pytest.raises(ValueError):
        du.chunk_by_unit("2024-01-01", "2024-01-03", "quarter")
    with pytest.raises(ValueError):
        du.chunk_by_unit("2024-01-01", "2024-01-03", "day", size=0)
