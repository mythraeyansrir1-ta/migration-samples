import re
import sys
from unittest.mock import MagicMock

import pytest

from ..mock_helpers import install_mocks, load_module, rm_file

_MOCKED = [
    "pyspark",
    "pyspark.sql",
]


class _Spark(object):
    """Fake session: every sql() returns the next answer (a value, or an exception to raise)."""

    def __init__(self, answers):
        self.answers = list(answers)
        self.queries = []

    def sql(self, query):
        self.queries.append(" ".join(query.split()))
        ans = self.answers.pop(0)
        if isinstance(ans, Exception):
            raise ans
        res = MagicMock(name="result")
        res.collect.return_value = ans if isinstance(ans, list) else [[ans]]
        return res


def _load(monkeypatch, answers=None):
    mocks = install_mocks(monkeypatch, _MOCKED)
    mocks["pyspark"].sql = mocks["pyspark.sql"]
    fake = _Spark(answers or [])
    mocks["pyspark.sql"].SparkSession.builder.getOrCreate.return_value = fake
    mod = load_module(rm_file("Utils", "maximum_date.py"))
    sleeps = []
    monkeypatch.setattr(mod.time, "sleep", lambda s: sleeps.append(s))
    return mod, fake, sleeps


def test_functions_exist(monkeypatch):
    mod, _, _ = _load(monkeypatch)
    for name in ["recent_date", "max_date", "get_max_date", "grab_max_partition", "_run_with_retry"]:
        assert hasattr(mod, name)


# ------------------------------------------------------------------------------------------------------
# recent_date
# ------------------------------------------------------------------------------------------------------
def test_recent_date_first_window(monkeypatch):
    mod, fake, _ = _load(monkeypatch, ["2025-01-30"])
    assert mod.recent_date("synth_raw_ref.ref_acct_h", "2025-01-31", "<") == "2025-01-30"
    q = fake.queries[0]
    assert "from synth_raw_ref.ref_acct_h" in q
    assert "ods_business_dt >= date_sub('2025-01-31', 10)" in q
    assert "ods_business_dt < '2025-01-31'" in q


def test_recent_date_default_includes_same_day(monkeypatch):
    mod, fake, _ = _load(monkeypatch, ["2025-01-31"])
    mod.recent_date("synth_raw_ref.ref_acct_h", "2025-01-31")
    assert "ods_business_dt <= '2025-01-31'" in fake.queries[0]


def test_recent_date_widens_the_window(monkeypatch):
    mod, fake, _ = _load(monkeypatch, [None, None, "2024-12-20"])
    assert mod.recent_date("t", "2025-01-31", "<") == "2024-12-20"
    windows = [re.search(r"date_sub\('([\d-]+)', (\d+)\)", q).groups() for q in fake.queries]
    # datestring moves back by i days and i grows by 10 every loop
    assert windows == [("2025-01-31", "10"), ("2025-01-21", "20"), ("2025-01-01", "30")]


def test_recent_date_gives_up_at_60(monkeypatch):
    mod, fake, _ = _load(monkeypatch, [None] * 10)
    assert mod.recent_date("t", "2025-01-31", "<") is None
    assert len(fake.queries) == 5      # i = 10, 20, 30, 40, 50


def test_recent_date_retries_socket_timeouts(monkeypatch, capsys):
    err = Exception("java.net.SocketTimeoutException: Read timed out")
    mod, fake, sleeps = _load(monkeypatch, [err, err, "2025-01-30"])
    assert mod.recent_date("t", "2025-01-31", "<") == "2025-01-30"
    assert sleeps == [30, 60]
    assert "SocketTimeoutException, retry 1 in 30 seconds" in capsys.readouterr().out


def test_recent_date_gives_up_after_three_timeouts(monkeypatch):
    err = Exception("SocketTimeoutException")
    mod, fake, sleeps = _load(monkeypatch, [err, err, err])
    with pytest.raises(Exception, match="SocketTimeoutException"):
        mod.recent_date("t", "2025-01-31", "<")
    assert sleeps == [30, 60]


def test_recent_date_other_errors_not_retried(monkeypatch):
    mod, fake, sleeps = _load(monkeypatch, [Exception("Table or view not found: t")])
    with pytest.raises(Exception, match="not found"):
        mod.recent_date("t", "2025-01-31", "<")
    assert sleeps == []


def test_max_date(monkeypatch):
    mod, fake, _ = _load(monkeypatch, ["2025-01-29"])
    assert mod.max_date("synth_raw_dep.dp_master_h") == "2025-01-29"
    assert fake.queries == ["select max(ods_business_dt) from synth_raw_dep.dp_master_h"]


# ------------------------------------------------------------------------------------------------------
# get_max_date / grab_max_partition (spark passed in)
# ------------------------------------------------------------------------------------------------------
def test_get_max_date_string(monkeypatch):
    mod, _, _ = _load(monkeypatch)
    spark = _Spark(["2025-06-30"])
    assert mod.get_max_date(spark, "synth_mart.cust_retention_scoring") == "2025-06-30"
    assert spark.queries == ["select max(business_date) as max_dt from synth_mart.cust_retention_scoring"]


def test_get_max_date_empty_raises(monkeypatch):
    mod, _, _ = _load(monkeypatch)
    with pytest.raises(ValueError, match="has no data"):
        mod.get_max_date(_Spark([None]), "synth_mart.cust_retention_scoring")


def test_get_max_date_other_column(monkeypatch):
    mod, _, _ = _load(monkeypatch)
    spark = _Spark([20250630])
    assert mod.get_max_date(spark, "t", col="load_date") == "20250630"
    assert "max(load_date)" in spark.queries[0]


def test_grab_max_partition(monkeypatch):
    mod, _, _ = _load(monkeypatch)
    parts = [["business_date=2025-04-30"], ["business_date=2025-06-30"], ["business_date=2025-05-31"]]
    spark = _Spark([parts])
    assert mod.grab_max_partition(spark, "synth_mart.cust_retention_scoring") == "2025-06-30"
    assert spark.queries == ["show partitions synth_mart.cust_retention_scoring"]


def test_grab_max_partition_multi_level(monkeypatch):
    mod, _, _ = _load(monkeypatch)
    parts = [["region=E/business_date=2025-04-30"], ["region=W/business_date=2025-05-31"]]
    assert mod.grab_max_partition(_Spark([parts]), "t") == "2025-05-31"
    assert mod.grab_max_partition(_Spark([parts]), "t", col="region") == "W"


def test_grab_max_partition_none(monkeypatch):
    mod, _, _ = _load(monkeypatch)
    assert mod.grab_max_partition(_Spark([[]]), "t") is None
    assert mod.grab_max_partition(_Spark([[["load_date=2025-01-01"]]]), "t") is None


@pytest.mark.spark
def test_get_max_date_real_spark(spark):
    from synthmart.retention_model.Utils.maximum_date import get_max_date
    spark.createDataFrame([("2025-04-30",), ("2025-06-30",)], "business_date string") \
        .createOrReplaceTempView("_rm_scoring_dates")
    try:
        assert get_max_date(spark, "_rm_scoring_dates") == "2025-06-30"
    finally:
        spark.catalog.dropTempView("_rm_scoring_dates")


@pytest.mark.spark
def test_get_max_date_real_spark_empty(spark):
    from synthmart.retention_model.Utils.maximum_date import get_max_date
    spark.createDataFrame([], "business_date string").createOrReplaceTempView("_rm_empty_dates")
    try:
        with pytest.raises(ValueError):
            get_max_date(spark, "_rm_empty_dates")
    finally:
        spark.catalog.dropTempView("_rm_empty_dates")


def test_main_block_reads_reference_table():
    src = open(rm_file("Utils", "maximum_date.py")).read()
    assert 'recent_date("synth_raw_ref.ref_acct_h", "2025-01-01", "<")' in src
