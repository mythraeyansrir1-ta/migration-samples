import pytest

pytest.importorskip("pyspark")

from synthmart.common import table_names as tn  # noqa: E402
from synthmart.common.catalog_columns import column_names  # noqa: E402
from synthmart.features import interaction_signals as sig  # noqa: E402

SCHEMA = "customer_sk BIGINT, channel STRING, interaction_type STRING, sentiment_score DOUBLE, tags ARRAY<STRING>, event_date STRING"


def test_contract():
    assert sig.OUTPUTS == [tn.FEAT_INTERACTION_SIGNALS]
    assert sig.MAX_TAGS == 10


def test_transform(spark, run_date):
    rows = [
        (1, "MOBILE", "ENQUIRY", 0.5, ["card", "limit"], "2024-03-30"),
        (1, "MOBILE", "COMPLAINT", -0.5, ["fee"], "2024-03-20"),
        (1, "BRANCH", "COMPLAINT", -0.9, None, "2024-01-10"),
    ]
    out = sig.transform(spark.createDataFrame(rows, SCHEMA), run_date)
    assert sorted(out.columns) == sorted(column_names(tn.FEAT_INTERACTION_SIGNALS))
    row = out.first()
    assert row.interactions_30d == 2
    assert row.complaints_90d == 2
    assert row.top_channel == "MOBILE"
    assert row.recent_tags == ["card", "fee", "limit"]
    assert row.avg_sentiment_30d == pytest.approx(0.0)
