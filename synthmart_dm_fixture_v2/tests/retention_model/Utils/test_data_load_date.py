import sys
from unittest.mock import MagicMock

import pytest

from ..mock_helpers import SparkMock, install_mocks, load_module, rm_file

_MOCKED = []


def _load(monkeypatch):
    install_mocks(monkeypatch, _MOCKED)
    return load_module(rm_file("Utils", "data_load_date.py"))


@pytest.fixture
def dld(monkeypatch):
    return _load(monkeypatch)


def test_functions_exist(dld):
    for name in ["last_day_prev_month", "first_day_of_month", "month_end", "data_load_date", "_LoadDateLog"]:
        assert hasattr(dld, name)


@pytest.mark.parametrize("date,expected", [
    ("2025-03-15", "2025-02-28"),
    ("2024-03-01", "2024-02-29"),
    ("2025-01-31", "2024-12-31"),
    ("2025-08-01", "2025-07-31"),
])
def test_last_day_prev_month(dld, date, expected):
    assert dld.last_day_prev_month(date) == expected


def test_last_day_prev_month_today(dld):
    out = dld.last_day_prev_month()
    assert len(out) == 10 and out[4] == "-"


@pytest.mark.parametrize("date,first,end", [
    ("2025-02-14", "2025-02-01", "2025-02-28"),
    ("2024-02-14", "2024-02-01", "2024-02-29"),
    ("2025-12-31", "2025-12-01", "2025-12-31"),
])
def test_first_day_and_month_end(dld, date, first, end):
    assert dld.first_day_of_month(date) == first
    assert dld.month_end(date) == end


def test_data_load_date_query(dld):
    spark = SparkMock(name="spark")
    spark.sql.return_value.collect.return_value = [["2025-06-30"]]
    assert dld.data_load_date(spark, "synth_mart.cust_retention_scoring") == "2025-06-30"
    spark.sql.assert_called_once_with("select max(load_date) from synth_mart.cust_retention_scoring")
    dld.data_load_date(spark, "t", col="business_date")
    assert spark.sql.call_args[0][0] == "select max(business_date) from t"


def test_load_date_log_collect_is_plain_python(dld):
    # a method called collect() that is NOT a Spark action
    log = dld._LoadDateLog()
    log.add("2025-02-28")
    log.add("2025-01-31")
    log.add("2025-02-28")
    assert log.collect() == ["2025-01-31", "2025-02-28"]


def test_load_date_log_stringifies(dld):
    log = dld._LoadDateLog()
    log.add(20250131)
    assert log.collect() == ["20250131"]


@pytest.mark.spark
def test_real_spark_data_load_date(spark):
    from synthmart.retention_model.Utils.data_load_date import data_load_date
    spark.createDataFrame([("2025-05-31",), ("2025-06-30",)], "load_date string").createOrReplaceTempView("_rm_loads")
    try:
        assert data_load_date(spark, "_rm_loads") == "2025-06-30"
    finally:
        spark.catalog.dropTempView("_rm_loads")
