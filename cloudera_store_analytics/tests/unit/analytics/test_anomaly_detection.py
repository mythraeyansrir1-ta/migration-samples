"""Tests for store_analytics.analytics.anomaly_detection."""
import datetime

import pytest

from store_analytics.analytics import anomaly_detection as ad

from sa_testkit.spark_helpers import create_df, rows_as_dicts

DDL = "store_id STRING, business_dt STRING, minutes DOUBLE"
BASE = [12.0, 13.0, 12.5, 11.8, 12.2, 13.1, 12.7, 12.4, 12.9, 12.1, 12.6, 13.0]


def _series(values, store="S0101", start=datetime.date(2023, 12, 1)):
    return [{"store_id": store, "business_dt": str(start + datetime.timedelta(days=i)), "minutes": v}
            for i, v in enumerate(values)]


def _flagged(spark, rows, **kwargs):
    df = create_df(spark, rows, DDL)
    params = dict(method="zscore", threshold=3.0, window=28)
    params.update(kwargs)
    return rows_as_dicts(ad.detect_anomalies(df, "minutes", ["store_id"], "business_dt", **params),
                         order_by=["store_id", "business_dt"])


def test_zscore_flags_spike_but_not_history(spark):
    rows = _flagged(spark, _series(BASE + [30.0, 12.5]))
    spike = rows[len(BASE)]
    assert spike["is_anomaly"] is True
    assert spike["anomaly_direction"] == "HIGH"
    assert spike["anomaly_score"] > 10
    assert spike["history_count"] == len(BASE)
    assert rows[-1]["is_anomaly"] is False
    # the first rows have too little history to be scored
    assert rows[0]["anomaly_score"] is None and rows[0]["is_anomaly"] is False
    assert all(r["is_anomaly"] is False for r in rows[:len(BASE)])


def test_spark_scores_match_python_reference(spark):
    values = BASE + [30.0, 5.0, 12.5]
    for method, threshold in (("zscore", 3.0), ("mad", 3.0), ("iqr", 1.5), ("pct_change", 50.0)):
        spark_rows = _flagged(spark, _series(values), method=method, threshold=threshold, window=10, min_periods=5)
        local = ad.score_series(values, method=method, threshold=threshold, window=10, min_periods=5)
        for got, expected in zip(spark_rows, local):
            if expected["anomaly_score"] is None:
                assert got["anomaly_score"] is None, method
            else:
                assert got["anomaly_score"] == pytest.approx(expected["anomaly_score"], rel=1e-6), method
            assert got["is_anomaly"] == expected["is_anomaly"], method


def test_groups_are_scored_independently(spark):
    rows = _series(BASE + [30.0]) + _series([30.0] * 13, store="S0102")
    flagged = _flagged(spark, rows)
    other = [r for r in flagged if r["store_id"] == "S0102"]
    assert not any(r["is_anomaly"] for r in other)
    assert [r for r in flagged if r["store_id"] == "S0101"][-1]["is_anomaly"] is True


def test_direction_filters(spark):
    values = BASE + [2.0]
    high = _flagged(spark, _series(values), direction="high")
    low = _flagged(spark, _series(values), direction="low")
    assert high[-1]["is_anomaly"] is False
    assert low[-1]["is_anomaly"] is True
    assert low[-1]["anomaly_direction"] == "LOW"


def test_flat_history_uses_relative_std_floor(spark):
    rows = _flagged(spark, _series([12.0] * 10 + [12.0, 15.0]))
    assert rows[-2]["anomaly_score"] == 0.0
    assert rows[-1]["is_anomaly"] is True


def test_seasonal_period_compares_same_weekday(spark):
    # Saturdays (every 7th day) are always busy - not an anomaly when compared like-for-like
    values = [30.0 if i % 7 == 0 else 10.0 for i in range(70)]
    start = datetime.date(2023, 10, 7)  # a Saturday
    plain = _flagged(spark, _series(values, start=start), threshold=2.0, min_periods=7)
    seasonal = _flagged(spark, _series(values, start=start), threshold=2.0, seasonal_period=7, min_periods=3)
    assert any(r["is_anomaly"] for r in plain)
    assert not any(r["is_anomaly"] for r in seasonal)


def test_existing_output_columns_are_replaced(spark):
    df = create_df(spark, _series(BASE), DDL + ", is_anomaly BOOLEAN")
    result = ad.detect_anomalies(df, "minutes", ["store_id"], "business_dt")
    assert result.columns.count("is_anomaly") == 1


@pytest.mark.parametrize("kwargs", [dict(method="prophet"), dict(threshold=0), dict(window=1),
                                    dict(direction="up"), dict(method="mad", window=500, min_periods=10)])
def test_invalid_arguments(spark, kwargs):
    df = create_df(spark, _series(BASE), DDL)
    params = dict(method="zscore", threshold=3.0, window=28, min_periods=7)
    params.update(kwargs)
    with pytest.raises(ValueError):
        ad.detect_anomalies(df, "minutes", ["store_id"], "business_dt", **params)


def test_score_series_keeps_missing_values():
    result = ad.score_series([10, 11, None, 10, 11, 10, 11, 10, 40], window=8, min_periods=5)
    assert result[2]["anomaly_score"] is None
    assert result[-1]["is_anomaly"] is True
    assert result[-1]["baseline_value"] == pytest.approx(73 / 7.0)


def test_summaries_and_alert_lines(spark):
    flagged = ad.detect_anomalies(create_df(spark, _series(BASE + [30.0]) + _series(BASE, store="S0102"), DDL),
                                  "minutes", ["store_id"], "business_dt")
    summary = rows_as_dicts(ad.summarize_anomalies(flagged, ["store_id"], "business_dt"))
    assert summary[0]["store_id"] == "S0101"
    assert summary[0]["anomaly_count"] == 1
    assert summary[0]["first_anomaly"] == "2023-12-13"
    recent = ad.recent_anomalies(flagged, "business_dt", "2023-12-10").collect()
    assert len(recent) == 1
    lines = ad.format_anomaly_lines(recent, "minutes", ["store_id"], "business_dt")
    assert lines[0].startswith("2023-12-13 S0101: minutes=30.00")
    assert "HIGH" in lines[0]
