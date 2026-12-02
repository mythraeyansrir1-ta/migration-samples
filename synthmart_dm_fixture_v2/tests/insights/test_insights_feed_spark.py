import pytest

pytest.importorskip("pyspark")

from synthmart.insights import insights_feed as feed


@pytest.fixture
def insights(spark):
    rows = [
        ("C1", "CREDIT", "Card utilisation at 0.9", 2, "U1"),
        ("C1", "CREDIT", "Card utilisation at 0.9", 1, "U1"),
        ("C1", "SERVICE", "Attrition risk is high", 1, "U1"),
        ("C2", "PRODUCT", "Good fit for CARD", 3, None),
    ]
    return spark.createDataFrame(rows, ["cust_id", "insight_type", "insight_txt", "priority", "a_user_id"])


def test_dedupe_keeps_best_priority(insights):
    out = feed.dedupe_texts(insights)
    assert out.count() == 3
    r = out.where("insight_type = 'CREDIT'").first()
    assert r["priority"] == 1
    assert "dn" not in out.columns


def test_align_orders_and_skips(spark, insights):
    bad = spark.createDataFrame([("C9", "X")], ["cust_id", "insight_type"])
    frames = feed.align([insights, bad])
    assert len(frames) == 1
    assert frames[0].columns == ["cust_id", "insight_type", "insight_txt", "priority"]


def test_rm_coverage(insights):
    assert feed.rm_coverage(insights) == 1


def test_latest_partition(spark, fake_spark_cls, insights):
    tbl = insights.withColumn("business_date", insights["priority"].cast("string"))
    s = fake_spark_cls(tables={"x.t": tbl})
    assert feed.latest_partition(s, "x.t", "business_date", "2") == "2"


def test_checking_dataframe_values(insights):
    feed.checking_dataframe_values(insights, "feed")


def test_priority_mix_prints(insights, capsys):
    feed.priority_mix(insights)
    out = capsys.readouterr().out
    assert "CREDIT" in out and "priority" in out


def test_service_insights_sql(fake_spark):
    feed.service_insights(fake_spark, "2025-07-27")
    q = fake_spark.statements[0]
    assert "run_date = '2025-07-27'" in q
    assert "s.score >= %s" % feed.SCORE_THRESHOLD in q
    assert "mart_attrition_scores" in q


def test_product_insights(spark, fake_spark_cls):
    from synthmart.iq_pipelines.schema_constants import MART_NBS_RECOMMENDATIONS
    nbs = spark.createDataFrame(
        [("C1", 1, "CARD", 0.456, "R01;R05", "2025-07-27"),
         ("C1", 2, "SAV", 0.2, "R05", "2025-07-27"),
         ("C2", 1, "DDA", 0.3, "R02", "2025-06-29")],
        ["cust_id", "rec_rank", "product_family", "propensity", "reason_cd", "run_date"])
    s = fake_spark_cls(tables={MART_NBS_RECOMMENDATIONS: nbs})
    out = feed.product_insights(s, "2025-07-27")
    rows = sorted((r["insight_type"], r["insight_txt"]) for r in out.take(10))
    assert rows[0] == ("DIGITAL", "Customer has not enrolled in digital banking; offer onboarding")
    assert rows[1] == ("PRODUCT", "Customer is a good fit for CARD (propensity 0.46)")
    assert len(rows) == 2
