import datetime as dt

import pytest

pytest.importorskip("pyspark")

from synthmart.data_engineering import build_dim_date as job  # noqa: E402


def test_calendar_row_leap_day():
    row = job.calendar_row("2024-02-29")
    assert row[0] == 20240229
    assert row[1] == dt.date(2024, 2, 29)
    assert row[3] == 1           # quarter
    assert row[5] == "2024-02"   # month_key
    assert row[6] == 4           # Thursday (ISO)
    assert row[7] is False
    assert row[8] is True        # month end


def test_calendar_rows_inclusive():
    rows = job.calendar_rows("2024-03-30", "2024-04-01")
    assert [r[0] for r in rows] == [20240330, 20240331, 20240401]
    assert rows[0][7] is True     # Saturday


def test_calendar_end():
    assert job.calendar_end("2024-03-31") == dt.date(2026, 12, 31)


def test_dataframe_matches_catalog(spark):
    df = job.transform(spark, "2024-01-01", "2024-01-31")
    assert df.count() == 31
