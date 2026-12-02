import pytest
pytest.importorskip("pyspark")
from synthmart.monitoring import row_count_checks as rcc
from synthmart.iq_pipelines.schema_constants import AUD_ROW_COUNTS, MART_NBS_RECOMMENDATIONS
from synthmart.monitoring import freshness as fr


def test_checks_config():
    assert "SYNTH_MART.mart_insights_feed" in rcc.CHECKS
    assert rcc.CHECKS[MART_NBS_RECOMMENDATIONS] == ("run_date", 5000)


def test_previous_count(spark, fake_spark_cls):
    aud = spark.createDataFrame(
        [("t", "2025-07-24", 900), ("t", "2025-07-25", 1000), ("t", "2025-07-27", 5)],
        ["table_nm", "business_date", "row_cnt"])
    s = fake_spark_cls(tables={AUD_ROW_COUNTS: aud})
    assert rcc.previous_count(s, "t", "2025-07-27") == 1000
    assert rcc.previous_count(s, "t", "2025-07-01") is None


def test_run_checks(spark, fake_spark_cls, monkeypatch):
    tables = {}
    for t, (pcol, _) in rcc.CHECKS.items():
        tables[t] = spark.createDataFrame([("C1", "2025-07-27")], ["cust_id", pcol])
    s = fake_spark_cls(tables=tables)
    counts = iter([{"n": 10}, {"n": 6000}])

    class _Q(object):
        def first(self):
            return next(counts)

    s.sql = lambda q: _Q()
    monkeypatch.setattr(rcc, "previous_count", lambda sp, t, p: 6100)
    fails = rcc.run_checks(s, "2025-07-27")
    # first table is below its minimum, the second is within tolerance of 6100
    assert len(fails) == 1
    assert "below minimum" in fails[0][1]


# ------------------------------------------------------------
# moved in from test_freshness.py
class _Row(tuple):
    pass


class _Res(object):
    def __init__(self, vals):
        self.vals = vals

    def collect(self):
        return [_Row((v,)) for v in self.vals]


class _Spark(object):
    """SHOW PARTITIONS stand-in; one list of partition specs per table."""

    def __init__(self, parts):
        self.parts = parts

    def sql(self, stmt):
        table = stmt.split()[-1]
        return _Res(self.parts.get(table, []))


def test_newest_partition():
    s = _Spark({"t": ["business_date=2025-07-01", "business_date=2025-07-25", "business_date=2025-06-30"]})
    assert fr.newest_partition(s, "t") == "2025-07-25"


def test_newest_partition_empty():
    assert fr.newest_partition(_Spark({}), "t") is None


def test_check_flags_stale_and_missing():
    fresh = ["business_date=2025-07-26"]
    parts = {t: fresh for t in fr.TABLES}
    parts[fr.TABLES[0]] = ["business_date=2025-07-01"]
    parts.pop(fr.TABLES[1])
    stale = fr.check(_Spark(parts), "2025-07-27")
    assert stale == [(fr.TABLES[0], "2025-07-01"), (fr.TABLES[1], None)]


def test_max_lag():
    assert fr.MAX_LAG_DAYS == 3
