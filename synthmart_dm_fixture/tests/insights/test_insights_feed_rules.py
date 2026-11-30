import pytest

pytest.importorskip("pyspark")

from synthmart.insights import insights_feed as feed


def test_default_rules_count():
    buf = feed.default_rules()
    assert len(buf) == 5


def test_buffer_dedupes_same_template():
    buf = feed.InsightBuffer()
    buf.add("CREDIT", 2, "t1", "x").add("CREDIT", 1, "t1", "y").add("CREDIT", 2, "t2", "x")
    assert len(buf) == 2


def test_buffer_returns_copies():
    buf = feed.default_rules()
    rules = buf.collect()   # plain python list, not a spark collect
    rules[0]["priority"] = 99
    again = buf.collect()
    assert again[0]["priority"] == 1


def test_rule_types_known():
    types = {r["insight_type"] for r in feed.default_rules()._rules}
    assert types == {"SERVICE", "PRODUCT", "DIGITAL", "BALANCE", "CREDIT"}


def test_priority_cast_to_int():
    buf = feed.InsightBuffer().add("X", "3", "t", "s")
    assert buf._rules[0]["priority"] == 3


def test_insights_path():
    assert feed.insights_path("2025-07-27", "202507") == \
        "/tables/SYNTH_MART/INSIGHTS/FD_INSIGHTS_2025-07-27/202507.parquet"


def test_thresholds():
    assert 0 < feed.SCORE_THRESHOLD < 1
    assert feed.MAX_INSIGHTS_PER_CUST == 6
    assert feed.TXT_MAX == 400


def test_rules_frame(spark):
    rules = feed.default_rules().collect()
    df = feed.rules_frame(spark, rules)
    assert df.count() == 5
    assert df.columns == ["insight_type", "source"]
