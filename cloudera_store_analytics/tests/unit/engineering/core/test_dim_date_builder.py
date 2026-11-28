"""Tests for engineering.core.dim_date_builder."""
import datetime
import sys
import types

import pytest

from store_analytics.common.constants import STATUS_SKIPPED, STATUS_SUCCESS
from store_analytics.common.exceptions import ConfigError
from store_analytics.common.table_registry import Tables
from store_analytics.engineering.core import dim_date_builder as ddb

from sa_testkit.builders import dim_date_df
from sa_testkit.spark_helpers import rows_as_dicts, stub_job_io

D = datetime.date


@pytest.fixture
def fake_holidays(monkeypatch):
    module = types.ModuleType(ddb.HOLIDAY_CALENDAR_MODULE)

    def holidays_for_year(year):
        first_nov = D(year, 11, 1)
        thanksgiving = first_nov + datetime.timedelta(days=(3 - first_nov.weekday()) % 7 + 21)
        return {D(year, 1, 1): "New Year's Day", D(year, 3, 1): "Founders Day",
                thanksgiving + datetime.timedelta(days=1): "Black Friday", D(year, 12, 25): "Christmas Day"}

    module.holidays_for_year = holidays_for_year
    monkeypatch.setitem(sys.modules, ddb.HOLIDAY_CALENDAR_MODULE, module)
    return module


def rows_by_date(rows):
    return dict((row["calendar_date"].isoformat(), row) for row in rows)


def test_standard_run_date_attributes(fake_holidays):
    rows = rows_by_date(ddb.build_date_rows("2024-01-01", "2024-02-10"))
    day = rows["2024-01-15"]
    assert day["date_sk"] == 20240115
    assert (day["fiscal_year"], day["fiscal_quarter"], day["fiscal_period"], day["fiscal_week"]) == (2023, 4, 12, 51)
    assert day["fiscal_period_id"] == "FY2023P12"
    assert day["fiscal_period_start_date"] == D(2023, 12, 31) and day["fiscal_period_end_date"] == D(2024, 2, 3)
    assert day["day_of_week"] == 2 and day["day_name"] == "Monday" and not day["is_weekend"]
    assert day["week_start_date"] == D(2024, 1, 14) and day["month_start_date"] == D(2024, 1, 1)
    assert day["same_day_ly_date"] == D(2023, 1, 16)
    assert rows["2024-02-03"]["is_fiscal_period_end"] and rows["2024-02-03"]["fiscal_week"] == 53
    assert rows["2024-02-04"]["fiscal_period_id"] == "FY2024P01"
    assert rows["2024-01-14"]["day_of_week"] == 1 and rows["2024-01-13"]["is_weekend"]
    assert rows["2024-01-01"]["holiday_name"] == "New Year's Day" and rows["2024-01-01"]["is_holiday"]
    assert list(rows["2024-01-15"].keys()) == list(ddb.DIM_DATE_COLUMNS)


def test_rows_match_the_sample_calendar_of_the_testkit(fake_holidays, spark):
    expected = rows_by_date(rows_as_dicts(dim_date_df(spark, D(2023, 12, 1), D(2024, 2, 29))))
    built = rows_by_date(ddb.build_date_rows("2023-12-01", "2024-02-29"))
    columns = ("date_sk", "day_of_week", "fiscal_year", "fiscal_period", "fiscal_week", "fiscal_period_id",
               "fiscal_period_start_date", "fiscal_period_end_date", "is_fiscal_period_end", "same_day_ly_date")
    for key, row in expected.items():
        assert tuple(built[key][c] for c in columns) == tuple(row[c] for c in columns), key


def test_seasons():
    holidays = {D(2023, 11, 24): "Black Friday"}
    assert ddb.season_for("2023-11-23", holidays) == "FALL"
    assert ddb.season_for("2023-11-24", holidays) == "HOLIDAY"
    assert ddb.season_for("2023-12-31") == "HOLIDAY"
    assert ddb.season_for("2024-01-15") == "WINTER"
    assert ddb.season_for("2024-07-15") == "BACK_TO_SCHOOL"
    assert ddb.season_for("2024-09-08") == "FALL"
    assert ddb.season_for("2024-04-01") == "SPRING"
    assert ddb.season_for("2024-06-30") == "SUMMER"


def test_full_production_range_passes_validation(fake_holidays):
    rows = ddb.build_date_rows("2015-01-01", "2030-12-31")
    assert len(rows) == (D(2030, 12, 31) - D(2015, 1, 1)).days + 1
    assert ddb.validate_date_rows(rows) == []
    fy2017 = [r for r in rows if r["fiscal_year"] == 2017]
    assert max(r["fiscal_week"] for r in fy2017) == 53


def test_validation_finds_gaps_and_bad_anchors(fake_holidays):
    rows = ddb.build_date_rows("2024-01-10", "2024-01-20")
    del rows[3]
    rows[0]["fiscal_week"] = 1
    anchor = [r for r in rows if r["date_sk"] == 20240115][0]
    anchor["fiscal_week"] = 50
    problems = ddb.validate_date_rows(rows)
    assert any("gap" in p for p in problems)
    assert any("anchor 2024-01-15" in p for p in problems)
    assert ddb.validate_date_rows([]) == ["no rows generated"]


def test_invalid_arguments(fake_holidays):
    with pytest.raises(ValueError):
        ddb.build_date_rows("2024-01-10", "2024-01-01")
    with pytest.raises(ConfigError):
        ddb.build_date_rows("2024-01-01", "2024-01-10", fiscal_start_month=1)


def test_missing_holiday_module_builds_without_holidays(monkeypatch):
    monkeypatch.setitem(sys.modules, ddb.HOLIDAY_CALENDAR_MODULE, None)
    rows = ddb.build_date_rows("2024-12-24", "2024-12-26")
    assert not any(r["is_holiday"] for r in rows)


def test_default_range(job_config):
    start, end = ddb.default_range(D(2024, 1, 15), job_config)
    assert start == D(2015, 1, 1) and end == D(2029, 12, 31)


@pytest.mark.spark
def test_job_writes_the_calendar(spark, job_config, fake_holidays):
    job = ddb.DimDateBuildJob(spark, job_config, D(2024, 1, 15),
                              params={"start_date": "2023-01-01", "end_date": "2024-12-31"})
    captured = stub_job_io(job, {Tables.DIM_DATE: []})
    result = job.run(raise_on_failure=True)
    assert result.status == STATUS_SUCCESS
    written = captured[Tables.DIM_DATE]
    assert written.count() == 731
    assert result.metrics["rows"] == 731 and result.metrics["previous_rows"] == 0
    assert result.metrics["holidays"] == 8
    row = [r for r in rows_as_dicts(written.where("date_sk = 20240115"))][0]
    assert row["fiscal_period_id"] == "FY2023P12" and row["load_ts"] is not None


@pytest.mark.spark
def test_job_skips_when_the_table_already_covers_the_range(spark, job_config, fake_holidays):
    existing = dim_date_df(spark, D(2024, 1, 1), D(2024, 1, 31))
    job = ddb.DimDateBuildJob(spark, job_config, D(2024, 1, 15),
                              params={"start_date": "2024-01-01", "end_date": "2024-01-31"})
    captured = stub_job_io(job, {Tables.DIM_DATE: existing})
    result = job.run(raise_on_failure=True)
    assert result.status == STATUS_SKIPPED and not captured.calls
    forced = ddb.DimDateBuildJob(spark, job_config, D(2024, 1, 15),
                                 params={"start_date": "2024-01-01", "end_date": "2024-01-31", "force": "true"})
    captured = stub_job_io(forced, {Tables.DIM_DATE: existing})
    assert forced.run(raise_on_failure=True).status == STATUS_SUCCESS
    assert captured.tables_written() == [Tables.DIM_DATE]


@pytest.mark.spark
def test_job_rejects_a_range_without_the_run_date(spark, job_config, fake_holidays):
    job = ddb.DimDateBuildJob(spark, job_config, D(2024, 1, 15),
                              params={"start_date": "2023-01-01", "end_date": "2023-12-31"})
    stub_job_io(job, {Tables.DIM_DATE: []})
    with pytest.raises(ConfigError):
        job.run(raise_on_failure=True)
