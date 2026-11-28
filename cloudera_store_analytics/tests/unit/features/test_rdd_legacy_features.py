"""Unit tests for features/rdd_legacy_features.py (legacy RDD frequency / recency / activity code)."""
import datetime
from decimal import Decimal

import pytest

from store_analytics.features import rdd_legacy_features as legacy

from sa_testkit.spark_helpers import create_df

AS_OF = datetime.date(2024, 1, 15)

RAW = [
    ("L000100200", "2024-01-10", "100.00", "30.00", False),
    ("L000100200", datetime.date(2023, 11, 2), Decimal("50.00"), Decimal("12.50"), False),
    ("L000100200", "2023-11-05", "-20.00", "-5.00", True),
    ("L000100217", "2023-03-01", "80.00", "20.00", False),
    ("L000100217", "2022-12-01", "500.00", "100.00", False),        # outside the 365-day window
    ("L000100234", "2023-10-20", "10.00", "1.00", False),
    (None, "2024-01-10", "15.00", "4.00", False),                    # anonymous
    ("L999000001", "2024-01-10", "15.00", "4.00", False),            # employee card
    ("L000100251", "not-a-date", "15.00", "4.00", False),
    ("L000100268", "2024-01-02", "abc", "4.00", False),
]


@pytest.fixture
def txn_rdd(spark):
    return spark.sparkContext.parallelize(RAW, 2)


def test_parse_txn_record_and_exclusions():
    record = legacy.parse_txn_record(RAW[0])
    assert record == legacy.TxnRecord("L000100200", datetime.date(2024, 1, 10), Decimal("100.00"),
                                      Decimal("30.00"), False)
    assert legacy.parse_txn_record(RAW[6]) is None
    assert legacy.parse_txn_record(RAW[7]) is None
    assert legacy.parse_txn_record(RAW[8]) is None
    assert legacy.parse_txn_record(RAW[9]) is None
    assert legacy.parse_txn_record(("L000100285", "2024-01-02", "1.00", "0.10", False),
                                   excluded_ids={"L000100285"}) is None
    assert legacy.is_excluded_loyalty_id("L000000123")
    assert not legacy.is_excluded_loyalty_id("L000100200")


@pytest.mark.spark
def test_frequency_rdd_and_counters(spark, txn_rdd):
    counters = legacy.LegacyCounters(spark.sparkContext)
    freq = dict(legacy.legacy_customer_frequency_rdd(txn_rdd, AS_OF, 365, counters).collect())
    assert sorted(freq) == ["L000100200", "L000100217", "L000100234"]
    customer = freq["L000100200"]
    assert (customer.txn_count, customer.return_count) == (2, 1)
    assert customer.net_amt == Decimal("130.00")
    assert customer.margin_amt == Decimal("37.50")
    assert customer.first_purchase_dt == datetime.date(2023, 11, 2)
    assert customer.last_purchase_dt == datetime.date(2024, 1, 10)
    assert freq["L000100217"].net_amt == Decimal("80.00")
    stats = counters.as_dict()
    assert stats["no_customer"] == 1 and stats["excluded"] == 1
    assert stats["bad_date"] == 1 and stats["bad_amount"] == 1
    assert stats["parsed"] == 6                                    # parsed before the window filter


@pytest.mark.spark
def test_recency_buckets(spark, txn_rdd):
    freq = legacy.legacy_customer_frequency_rdd(txn_rdd, AS_OF, 365)
    buckets = dict(legacy.legacy_recency_buckets(freq, AS_OF).collect())
    assert buckets["L000100200"] == (5, "R0_30")
    assert buckets["L000100234"] == (87, "R61_90")
    assert buckets["L000100217"] == (320, "R181_365")
    assert legacy.recency_bucket_counts(legacy.legacy_recency_buckets(freq, AS_OF)) == \
        {"R0_30": 1, "R181_365": 1, "R61_90": 1}
    assert legacy.recency_bucket(None) == legacy.OVER_LABEL
    assert legacy.recency_bucket(400) == legacy.OVER_LABEL


@pytest.mark.spark
def test_monthly_activity_to_frame(spark, txn_rdd):
    activity = legacy.legacy_monthly_activity_rdd(txn_rdd)
    rows = dict(((r["loyalty_id"], r["activity_month"]), r)
                for r in legacy.activity_rdd_to_frame(spark, activity).collect())
    november = rows[("L000100200", "2023-11")]
    assert november["txn_cnt"] == 1
    assert november["net_amt_usd"] == Decimal("30.00")
    assert november["margin_amt_usd"] == Decimal("7.50")
    assert november["first_txn_dt"] == datetime.date(2023, 11, 2)
    assert ("L000100217", "2022-12") in rows                       # no window on the activity path


@pytest.mark.spark
def test_txn_frame_to_rdd_and_frequency_frame(spark):
    df = create_df(spark, [
        {"loyalty_id": "L000100200", "sale_dt": "2024-01-10", "net_amt_usd": "10.00", "margin_amt": "3.00",
         "is_return_txn": False},
        {"loyalty_id": "L000100200", "sale_dt": "2024-01-12", "net_amt_usd": "20.00", "margin_amt": "6.00",
         "is_return_txn": False},
    ], "loyalty_id STRING, sale_dt STRING, net_amt_usd DECIMAL(18,2), margin_amt DECIMAL(18,2), is_return_txn BOOLEAN")
    freq = legacy.legacy_customer_frequency_rdd(legacy.txn_frame_to_rdd(df), AS_OF, 30)
    frame = legacy.frequency_rdd_to_frame(spark, freq).collect()
    assert len(frame) == 1
    assert (frame[0]["txn_count"], frame[0]["margin_amt"]) == (2, Decimal("9.00"))


@pytest.mark.spark
def test_collect_customer_summary_and_deciles(spark):
    freq = spark.sparkContext.parallelize([
        ("L%09d" % i, legacy.CustomerFrequency(1, 0, Decimal(i * 10), Decimal(i), None, None)) for i in range(1, 11)
    ])
    summary = legacy.collect_customer_summary(freq, n_buckets=5, top_n=2)
    assert summary["customers"] == 10
    assert summary["total_margin_amt"] == Decimal(55)
    assert summary["thresholds"] == [Decimal(3), Decimal(5), Decimal(6), Decimal(8)]
    assert summary["top_customers"] == [("L000000010", Decimal(10)), ("L000000009", Decimal(9))]
    assert summary["zero_or_negative"] == 0
    deciles = dict(legacy.legacy_deciles_rdd(freq, summary["thresholds"]).collect())
    assert deciles["L000000001"] == 1 and deciles["L000000003"] == 1 and deciles["L000000004"] == 2
    assert deciles["L000000010"] == 5
    current = spark.sparkContext.parallelize([("L000000001", 1), ("L000000010", 4), ("L999999999", 3)])
    assert legacy.decile_agreement(legacy.legacy_deciles_rdd(freq, summary["thresholds"]), current) == (50.0, 2)


def test_assign_legacy_decile_edges():
    cuts = [Decimal(10), Decimal(20)]
    assert legacy.assign_legacy_decile(None, cuts) is None
    assert legacy.assign_legacy_decile(Decimal(10), cuts) == 1
    assert legacy.assign_legacy_decile(Decimal("10.01"), cuts) == 2
    assert legacy.assign_legacy_decile(Decimal(25), cuts) == 3
