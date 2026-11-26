import pytest

pytest.importorskip("pyspark")

from synthmart.features import point_in_time_join as pit  # noqa: E402


def test_pick_feature_date():
    dates = ["2024-01-31", "2024-02-29", "2024-03-31"]
    assert pit.pick_feature_date("2024-03-15", dates) == "2024-02-29"
    assert pit.pick_feature_date("2024-01-01", dates) is None
    assert pit.pick_feature_date("2024-03-31", dates) == "2024-03-31"
    assert pit.pick_feature_date("2024-03-15", dates, max_staleness_days=7) is None


def test_point_in_time_join(spark):
    events = spark.createDataFrame([(1, "2024-03-15"), (2, "2024-01-01")], "customer_sk BIGINT, event_date STRING")
    feats = spark.createDataFrame([(1, 5, "2024-02-29"), (1, 9, "2024-03-31"), (2, 3, "2024-02-29")],
                                  "customer_sk BIGINT, txn_count_30d INT, feature_date STRING")
    out = {r.customer_sk: r for r in pit.point_in_time_join(events, feats).collect()}
    assert out[1].txn_count_30d == 5
    assert out[2].txn_count_30d is None
