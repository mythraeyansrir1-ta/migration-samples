"""Tests for store_analytics.features.customer_rfm."""
import datetime
import json
from decimal import Decimal

import pytest

from store_analytics.common.business_rules import rfm_score, rfm_segment
from store_analytics.common.table_registry import Tables
from store_analytics.features import customer_rfm as rfm

from sa_testkit.builders import fact_sales_txn_df, v_customer_current_df
from sa_testkit.spark_helpers import rows_as_dicts, stub_job_io, table_df

D = datetime.date
SNAPSHOT = D(2024, 1, 15)


def txn(txn_id, loyalty_id, sale_dt, net, customer_sk=1, is_return=False):
    sale_dt = sale_dt if isinstance(sale_dt, D) else datetime.datetime.strptime(sale_dt, "%Y-%m-%d").date()
    return {"txn_id": txn_id, "customer_sk": customer_sk, "loyalty_id": loyalty_id,
            "sale_ts": datetime.datetime.combine(sale_dt, datetime.time(12, 0)), "net_amt_usd": Decimal(str(net)),
            "is_return_txn": is_return, "sale_dt": sale_dt.isoformat(), "channel": "STORE"}


@pytest.fixture
def txns(spark):
    rows = [
        # L000100200: recent, frequent
        txn("T1", "L000100200", "2024-01-15", 50.00), txn("T2", "L000100200", "2024-01-10", 30.00),
        txn("T3", "L000100200", "2023-12-01", 20.00), txn("T4", "L000100200", "2023-03-01", 100.00),
        # return reduces monetary but is not a purchase
        txn("T5", "L000100200", "2024-01-12", -10.00, is_return=True),
        # L000100608 changed SCD2 version (sk 8 -> 10) during the window
        txn("T6", "L000100608", "2023-11-01", 80.00, customer_sk=8),
        txn("T7", "L000100608", "2023-12-20", 40.00, customer_sk=10),
        # L000100251: only a purchase older than 90 days
        txn("T8", "L000100251", "2023-06-30", 15.00, customer_sk=4),
        # outside the 365 day window and anonymous transactions are ignored
        txn("T9", "L000100251", "2023-01-15", 999.00, customer_sk=4),
        txn("T10", None, "2024-01-15", 70.00, customer_sk=-1),
    ]
    return table_df(spark, Tables.FACT_SALES_TXN, rows)


def test_compute_rfm_metrics(txns):
    out = dict((r["loyalty_id"], r) for r in rfm.compute_rfm_metrics(txns, SNAPSHOT, lookback_days=365).collect())
    assert set(out) == {"L000100200", "L000100608", "L000100251"}
    top = out["L000100200"]
    assert top["recency_days"] == 0
    assert top["frequency_90d"] == 3
    assert top["frequency_365d"] == 4
    assert top["monetary_90d"] == Decimal("90.00")
    assert top["monetary_365d"] == Decimal("190.00")
    assert top["avg_basket_value_365d"] == Decimal("50.00")
    assert top["first_purchase_dt"] == D(2023, 3, 1)
    assert top["last_purchase_dt"] == D(2024, 1, 15)
    assert out["L000100608"]["customer_sk"] == 10      # latest version seen
    assert out["L000100251"]["frequency_90d"] == 0
    assert out["L000100251"]["monetary_90d"] == Decimal("0.00")
    assert out["L000100251"]["recency_days"] == (SNAPSHOT - D(2023, 6, 30)).days


def test_compute_rfm_metrics_short_lookback(txns):
    out = dict((r["loyalty_id"], r) for r in rfm.compute_rfm_metrics(txns, SNAPSHOT, lookback_days=30).collect())
    assert set(out) == {"L000100200", "L000100608"}
    assert out["L000100200"]["frequency_365d"] == 2
    assert out["L000100608"]["first_purchase_dt"] == D(2023, 12, 20)


def test_return_only_member_has_no_recency(spark):
    df = table_df(spark, Tables.FACT_SALES_TXN, [txn("T1", "L1", "2024-01-14", -25.0, is_return=True)])
    row = rfm.compute_rfm_metrics(df, SNAPSHOT).collect()[0]
    assert row["recency_days"] is None
    assert row["frequency_365d"] == 0
    assert row["monetary_365d"] == Decimal("-25.00")
    assert row["avg_basket_value_365d"] is None


def test_score_thresholds_and_scores_match_business_rules(spark):
    rows = [{"loyalty_id": "L%d" % i, "recency_days": i * 3, "frequency_365d": i, "monetary_365d": Decimal(i * 10)}
            for i in range(1, 101)]
    metrics = spark.createDataFrame(rows, "loyalty_id string, recency_days int, frequency_365d int, "
                                          "monetary_365d decimal(18,2)")
    thresholds = rfm.compute_score_thresholds(metrics, relative_error=0.0)
    assert thresholds["frequency_365d"] == [20.0, 40.0, 60.0, 80.0]
    scored = dict((r["loyalty_id"], r) for r in rfm.score_rfm(metrics, thresholds).collect())
    for row in rows:
        got = scored[row["loyalty_id"]]
        assert got["f_score"] == rfm_score(row["frequency_365d"], thresholds["frequency_365d"])
        assert got["m_score"] == rfm_score(row["monetary_365d"], thresholds["monetary_365d"])
        assert got["r_score"] == rfm_score(row["recency_days"], thresholds["recency_days"], higher_is_better=False)
    # a value equal to a cut point falls into the lower bucket
    assert scored["L20"]["f_score"] == 1 and scored["L21"]["f_score"] == 2


def test_inactive_members_score_recency_one(spark):
    metrics = spark.createDataFrame([("L1", 5, 0, Decimal("0")), ("L2", None, 0, Decimal("0"))],
                                    "loyalty_id string, recency_days int, frequency_365d int, "
                                    "monetary_365d decimal(18,2)")
    scored = rfm.score_rfm(metrics, rfm.DEFAULT_THRESHOLDS).collect()
    assert [r["r_score"] for r in scored] == [1, 1]
    assert [r["f_score"] for r in scored] == [1, 1]


def test_thresholds_fallback_and_monotonic(spark):
    empty = spark.createDataFrame([], "loyalty_id string, recency_days int, frequency_365d int, "
                                      "monetary_365d decimal(18,2)")
    assert rfm.compute_score_thresholds(empty) == rfm.DEFAULT_THRESHOLDS
    assert rfm._ascending([3, 2, 5, 4]) == [3.0, 3.0, 5.0, 5.0]
    with pytest.raises(ValueError):
        rfm.score_rfm(empty, {"recency_days": [1, 2], "frequency_365d": [1, 2, 3, 4], "monetary_365d": [1, 2, 3, 4]})


def test_segment_expression_matches_rule_for_all_125_combinations(spark):
    grid = rfm.segment_grid()
    df = spark.createDataFrame([(r, f, m) for (r, f, m) in grid], "r_score int, f_score int, m_score int")
    out = rfm.assign_rfm_segments(df).collect()
    assert len(out) == 125
    for row in out:
        assert row["rfm_segment"] == rfm_segment(row["r_score"], row["f_score"], row["m_score"])


def test_merge_with_history_carries_dates_and_rekeys(spark, txns):
    metrics = rfm.compute_rfm_metrics(txns, SNAPSHOT)
    customers = v_customer_current_df(spark)
    prior = spark.createDataFrame([("L000100200", D(2019, 5, 1), D(2024, 1, 14)),
                                   ("L000100540", D(2020, 2, 2), D(2022, 12, 1)),
                                   ("L000100999", D(2020, 1, 1), D(2023, 1, 1))],
                                  "loyalty_id string, first_purchase_dt date, last_purchase_dt date")
    merged = dict((r["loyalty_id"], r) for r in rfm.merge_with_history(metrics, customers, prior, SNAPSHOT).collect())
    # L000100999 is not a current member; L000100710 (deleted) never appears
    assert "L000100999" not in merged and "L000100710" not in merged
    assert merged["L000100200"]["first_purchase_dt"] == D(2019, 5, 1)
    assert merged["L000100200"]["last_purchase_dt"] == D(2024, 1, 15)
    carried = merged["L000100540"]
    assert carried["frequency_365d"] == 0
    assert carried["monetary_365d"] == Decimal("0.00")
    assert carried["recency_days"] == (SNAPSHOT - D(2022, 12, 1)).days
    assert carried["tenure_days"] == (SNAPSHOT - D(2019, 4, 27)).days   # enrollment date
    assert merged["L000100608"]["customer_sk"] == 10

    no_prior = dict((r["loyalty_id"], r) for r in rfm.merge_with_history(metrics, customers, None, SNAPSHOT)
                    .collect())
    assert set(no_prior) == {"L000100200", "L000100608", "L000100251"}


def test_segment_distribution_and_check(spark):
    df = spark.createDataFrame([("LOST",)] * 7 + [("CHAMPIONS",)] * 3, "rfm_segment string")
    distribution = rfm.segment_distribution(df)
    assert list(distribution)[0] == "CHAMPIONS"
    assert distribution["LOST"] == 7 and distribution["NEW"] == 0
    warnings = rfm.check_segment_distribution(distribution)
    assert len(warnings) == 1 and "LOST" in warnings[0]
    assert rfm.check_segment_distribution({"LOST": 0}) == ["no members scored"]


def _rfm_job(spark, job_config, tables, **params):
    config = job_config.with_overrides({"features.write_metadata": False})
    job = rfm.CustomerRfmJob(spark, config, SNAPSHOT, params=params)
    captured = stub_job_io(job, tables)
    return job, captured


def test_job_writes_conformed_partition(spark, job_config, txns):
    prior = table_df(spark, Tables.FEAT_CUSTOMER_RFM_DAILY, [
        {"customer_sk": 7, "loyalty_id": "L000100540", "first_purchase_dt": D(2020, 2, 2),
         "last_purchase_dt": D(2023, 12, 31), "snapshot_dt": "2024-01-14"}])
    job, captured = _rfm_job(spark, job_config, {Tables.FACT_SALES_TXN: txns,
                                                 Tables.V_CUSTOMER_CURRENT: v_customer_current_df(spark),
                                                 Tables.FEAT_CUSTOMER_RFM_DAILY: prior})
    metrics = job.execute()
    assert metrics["partition"] == "2024-01-15"
    out = captured[Tables.FEAT_CUSTOMER_RFM_DAILY]
    assert out.columns[-1] == "snapshot_dt"
    rows = dict((r["loyalty_id"], r) for r in rows_as_dicts(out))
    assert set(rows) == {"L000100200", "L000100608", "L000100251", "L000100540"}
    assert all(r["snapshot_dt"] == "2024-01-15" for r in rows.values())
    assert rows["L000100540"]["r_score"] == 1
    assert rows["L000100540"]["recency_days"] == 15
    for row in rows.values():
        assert row["rfm_segment"] == rfm_segment(row["r_score"], row["f_score"], row["m_score"])
    assert job.metrics["segment.CHAMPIONS"] + job.metrics["segment.LOST"] >= 0
    assert sum(job.distribution.values()) == 4
    assert set(job.thresholds) == {"recency_days", "frequency_365d", "monetary_365d"}
    extra = job.metadata_extra()
    assert extra["lookback_days"] == 365
    # the reads were partition pruned
    txn_read = [r for r in captured.reads if r[0] == Tables.FACT_SALES_TXN][0]
    assert "2023-01-16" in txn_read[1] and "2024-01-15" in txn_read[1]


def test_job_without_prior_snapshot_and_threshold_override(spark, job_config, txns):
    thresholds = {"recency_days": [1, 2, 3, 4], "frequency_365d": [0, 1, 2, 3], "monetary_365d": [0, 10, 20, 30]}
    empty_prior = table_df(spark, Tables.FEAT_CUSTOMER_RFM_DAILY, [])
    job, captured = _rfm_job(spark, job_config, {Tables.FACT_SALES_TXN: txns,
                                                 Tables.V_CUSTOMER_CURRENT: v_customer_current_df(spark),
                                                 Tables.FEAT_CUSTOMER_RFM_DAILY: empty_prior},
                             thresholds_json=json.dumps(thresholds))
    job.execute()
    assert job.metrics["prior_snapshot_missing"] == 1
    assert job.thresholds["frequency_365d"] == [0.0, 1.0, 2.0, 3.0]
    rows = dict((r["loyalty_id"], r) for r in rows_as_dicts(captured[Tables.FEAT_CUSTOMER_RFM_DAILY]))
    assert rows["L000100200"]["f_score"] == 5
    assert rows["L000100200"]["r_score"] == 5


def test_job_on_sample_facts(spark, job_config):
    job, captured = _rfm_job(spark, job_config, {Tables.FACT_SALES_TXN: fact_sales_txn_df(spark),
                                                 Tables.V_CUSTOMER_CURRENT: v_customer_current_df(spark)},
                             carry_forward="false")
    job.execute()
    out = rows_as_dicts(captured[Tables.FEAT_CUSTOMER_RFM_DAILY])
    assert out, "sample transactions of members must produce rows"
    assert len(set(r["customer_sk"] for r in out)) == len(out)


def test_threshold_drift_messages():
    previous = {"monetary_365d": [40.0, 150.0, 400.0, 1100.0], "frequency_365d": [1.0, 3.0, 6.0, 14.0]}
    current = {"monetary_365d": [41.0, 150.0, 600.0, 1100.0], "frequency_365d": [1.0, 3.0, 6.0, 14.0]}
    messages = rfm.threshold_drift(previous, current, max_relative_change=0.25)
    assert len(messages) == 1 and "monetary_365d cut 3" in messages[0]
    assert rfm.threshold_drift(None, current) == []


def test_segment_migration_and_summary(spark):
    prior = spark.createDataFrame([("L1", "CHAMPIONS"), ("L2", "LOYAL"), ("L3", "LOST")],
                                  "loyalty_id string, rfm_segment string")
    current = spark.createDataFrame([("L1", "AT_RISK"), ("L2", "LOYAL"), ("L3", "LOST"), ("L4", "NEW")],
                                    "loyalty_id string, rfm_segment string")
    migration = rfm.segment_migration(prior, current)
    assert migration[("CHAMPIONS", "AT_RISK")] == 1
    assert migration[(None, "NEW")] == 1
    summary = rfm.migration_summary(migration)
    assert summary["carried_members"] == 3
    assert summary["changed_members"] == 1
    assert summary["CHAMPIONS_to_AT_RISK"] == 1
    assert summary["new_members"] == 1


def test_segment_profile(spark):
    df = spark.createDataFrame([("LOST", 200, Decimal("10.00"), 1), ("LOST", 100, Decimal("30.00"), 1)],
                               "rfm_segment string, recency_days int, monetary_365d decimal(18,2), "
                               "frequency_365d int")
    profile = rfm.segment_profile(df)
    assert list(profile) == ["LOST"]
    assert profile["LOST"]["members"] == 2
    assert profile["LOST"]["avg_recency_days"] == 150.0
    assert profile["LOST"]["avg_monetary_365d"] == 20.0


def test_backfill_runs_days_in_order(spark, job_config, txns):
    job, captured = _rfm_job(spark, job_config, {Tables.FACT_SALES_TXN: txns,
                                                 Tables.V_CUSTOMER_CURRENT: v_customer_current_df(spark)},
                             backfill_start="2024-01-14", carry_forward="false")
    metrics = job.execute()
    assert metrics["backfill_days"] == 2
    assert metrics["partitions_written"] == 2
    assert metrics["partition"] == "2024-01-15"
    assert [c[0] for c in captured.calls] == [Tables.FEAT_CUSTOMER_RFM_DAILY] * 2
    with pytest.raises(ValueError):
        _rfm_job(spark, job_config, {}, backfill_start="2024-02-01")[0].backfill_dates()
