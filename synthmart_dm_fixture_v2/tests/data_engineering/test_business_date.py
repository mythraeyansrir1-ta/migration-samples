import datetime

import pytest

pytest.importorskip("pyspark")

from synthmart.data_engineering.utils import get_most_recent_business_date

CAL = "SYNTH_STAGE.stg_business_calendar"


@pytest.fixture
def calendar_spark(spark, fake_spark_cls):
    # a week of calendar rows, weekend flagged 0; served instead of the Hive table
    rows = []
    start = datetime.date(2025, 7, 21)
    for i in range(10):
        d = start + datetime.timedelta(days=i)
        rows.append((d, 1 if d.weekday() < 5 else 0, d - datetime.timedelta(days=1), "2025-07"))
    cal = spark.createDataFrame(rows, ["cal_date", "is_business_day", "prior_business_date", "fiscal_month"])
    return fake_spark_cls(tables={CAL: cal})


def test_sunday_goes_back_to_friday(calendar_spark):
    assert get_most_recent_business_date(calendar_spark, as_of="2025-07-27") == "2025-07-25"


def test_business_day_returns_itself(calendar_spark):
    assert get_most_recent_business_date(calendar_spark, as_of="2025-07-23") == "2025-07-23"


def test_reads_stage_calendar(calendar_spark):
    get_most_recent_business_date(calendar_spark, as_of="2025-07-28")
    assert calendar_spark.table_calls == [CAL]


def test_before_calendar_returns_as_of(calendar_spark):
    # nothing on or before -> as_of comes back unchanged
    assert get_most_recent_business_date(calendar_spark, as_of="2025-01-01") == "2025-01-01"


def test_default_as_of_is_today(calendar_spark):
    # calendar ends 2025-07-30, so "today" maps to the last business day in it
    assert get_most_recent_business_date(calendar_spark) == "2025-07-30"
