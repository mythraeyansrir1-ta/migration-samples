import pytest

pytest.importorskip("pyspark")

from synthmart.common import table_names as tn  # noqa: E402
from synthmart.common.dataframe_utils import missing_columns  # noqa: E402
from synthmart.ingestion import ingest_interactions as job  # noqa: E402


@pytest.mark.parametrize("value,expected", [(2.5, 1.0), (-3, -1.0), (0.2, 0.2), (None, None)])
def test_clamp_sentiment(value, expected):
    assert job.clamp_sentiment(value) == expected


def test_transform(spark, run_date):
    raw = spark.createDataFrame(
        [("I1", "C1", "app", "complaint", "2024-03-31 08:00:00", 99999, 1.7, [" Fees", "fees ", "LATE"])],
        "interaction_id string, customer_id string, channel string, interaction_type string, "
        "event_ts string, duration_seconds int, sentiment_score double, tags array<string>")
    out = job.transform(raw, run_date)
    assert missing_columns(out, tn.STG_INTERACTIONS) == []
    row = out.collect()[0]
    assert row.duration_seconds == job.MAX_DURATION_SECONDS
    assert row.sentiment_score == 1.0
    assert sorted(row.tags) == ["fees", "late"]
    assert row.interaction_type == "COMPLAINT"
