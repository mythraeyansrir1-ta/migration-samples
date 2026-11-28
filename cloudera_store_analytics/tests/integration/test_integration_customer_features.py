"""
Customer feature chain: core facts -> customer_rfm_daily + customer_behavior_features ->
the joined latest-features view the churn and propensity scorers read.

Runs both jobs end to end (``job.run()``) on the canonical sample rows plus a year of
generated member history, with I/O stubbed, and checks the outputs against the table
schemas, the feature catalogue and the model feature sets.
"""
import datetime
import json
import os
import random
from decimal import Decimal

import pytest
from pyspark.sql import functions as F

from store_analytics.common.business_rules import rfm_segment
from store_analytics.common.config_loader import load_config
from store_analytics.common.constants import STATUS_SUCCESS
from store_analytics.common.table_registry import Tables
from store_analytics.features.customer_behavior import CustomerBehaviorFeaturesJob
from store_analytics.features.customer_rfm import CustomerRfmJob
from store_analytics.features.feature_definitions import (
    MODEL_FEATURE_SETS,
    derived_feature_expression,
    get_feature_specs,
)
from store_analytics.features.feature_validation import population_stability_index, validate_feature_frame

from sa_testkit import sample_rows
from sa_testkit.builders import (
    fact_loyalty_ledger_df,
    fact_returns_df,
    fact_sales_line_df,
    fact_sales_txn_df,
    v_customer_current_df,
    v_product_current_df,
)
from sa_testkit.spark_helpers import assert_matches_table_schema, rows_as_dicts, stub_job_io, table_df

pytestmark = pytest.mark.integration

RUN_DATE = datetime.date(2024, 1, 15)
MEMBERS = ("L000100200", "L000100217", "L000100234", "L000100251", "L000100336", "L000100540", "L000100608")
SKUS = ("SKU0000101", "SKU0000104", "SKU0000112", "SKU0000116", "SKU0000124", "SKU0000132")
CHANNEL_STORE = {"STORE": "S0101", "WEB": "S0900", "APP": "S0900"}


def _history(seed=20240115):
    """A year of purchases per member with member-specific cadence and channel habits."""
    rnd = random.Random(seed)
    txns, lines = [], []
    for index, loyalty_id in enumerate(MEMBERS):
        gap = 5 + index * 9                       # L000100200 shops every 5 days, L000100608 every 59
        channel = ("STORE", "WEB", "APP")[index % 3]
        day = RUN_DATE - datetime.timedelta(days=2 + index)
        seq = 0
        while day > RUN_DATE - datetime.timedelta(days=360):
            seq += 1
            txn_id = "H%s%04d" % (loyalty_id[-4:], seq)
            sku_ids = rnd.sample(SKUS, 2)
            amounts = [Decimal("%.2f" % rnd.uniform(5, 60)) for _ in sku_ids]
            sale_ts = datetime.datetime.combine(day, datetime.time(11, 30))
            customer_sk = sample_rows.customer_sk_for(loyalty_id, sale_ts)
            txns.append({"txn_id": txn_id, "channel": channel, "store_id": CHANNEL_STORE[channel],
                         "customer_sk": customer_sk, "loyalty_id": loyalty_id, "sale_ts": sale_ts,
                         "line_count": 2, "unit_count": 2, "net_amt": sum(amounts), "net_amt_usd": sum(amounts),
                         "is_return_txn": False, "sale_dt": day.isoformat()})
            for line_nbr, (sku_id, amount) in enumerate(zip(sku_ids, amounts), 1):
                lines.append({"sales_line_id": "%s-%d" % (txn_id, line_nbr), "txn_id": txn_id, "line_nbr": line_nbr,
                              "channel": channel, "store_id": CHANNEL_STORE[channel], "sku_id": sku_id,
                              "customer_sk": customer_sk, "loyalty_id": loyalty_id, "sale_ts": sale_ts, "qty": 1,
                              "net_amt": amount, "net_amt_usd": amount,
                              "promo_id": "PRM240121" if seq % 4 == 0 else None, "is_return": False,
                              "sale_dt": day.isoformat()})
            day -= datetime.timedelta(days=gap)
    return txns, lines


def _sessions():
    rows = []
    for index, loyalty_id in enumerate(MEMBERS[:4]):
        for n in range(index + 1):
            day = RUN_DATE - datetime.timedelta(days=3 * n + 1)
            rows.append({"session_id": "sess-%s-%d" % (loyalty_id, n), "loyalty_id": loyalty_id,
                         "product_views": 3 + n, "add_to_cart_cnt": n % 2, "purchase_flag": n == 0,
                         "is_bot": False, "session_dt": day.isoformat()})
    return rows


@pytest.fixture(scope="module")
def frames(spark):
    txns, lines = _history()
    sales_txn = fact_sales_txn_df(spark).unionByName(table_df(spark, Tables.FACT_SALES_TXN, txns))
    sales_line = fact_sales_line_df(spark).unionByName(table_df(spark, Tables.FACT_SALES_LINE, lines))
    return {
        Tables.FACT_SALES_TXN: sales_txn.cache(),
        Tables.FACT_SALES_LINE: sales_line.cache(),
        Tables.FACT_RETURNS: fact_returns_df(spark),
        Tables.FACT_WEB_SESSIONS: table_df(spark, Tables.FACT_WEB_SESSIONS, _sessions()),
        Tables.FACT_LOYALTY_LEDGER: fact_loyalty_ledger_df(spark),
        Tables.V_CUSTOMER_CURRENT: v_customer_current_df(spark),
        Tables.V_PRODUCT_CURRENT: v_product_current_df(spark),
        Tables.FEAT_CUSTOMER_RFM_DAILY: table_df(spark, Tables.FEAT_CUSTOMER_RFM_DAILY, []),
    }


@pytest.fixture(scope="module")
def outputs(spark, frames):
    config = load_config("dev", config_dir=os.environ["SA_CONFIG_DIR"], overrides={
        "audit.enabled": False, "impala.refresh_after_write": False, "alerting.enabled": False,
        "metrics.enabled": False, "features.write_metadata": False})
    results, written = {}, {}
    for cls in (CustomerRfmJob, CustomerBehaviorFeaturesJob):
        job = cls(spark, config, RUN_DATE)
        captured = stub_job_io(job, frames)
        results[cls.job_name] = (job, job.run())
        written.update(captured)
    return results, written


def test_both_jobs_succeed(outputs):
    results, written = outputs
    for name, (job, result) in results.items():
        assert result.status == STATUS_SUCCESS, (name, result.error)
        assert result.metrics["partition"] == "2024-01-15"
    assert set(written) == {Tables.FEAT_CUSTOMER_RFM_DAILY, Tables.FEAT_CUSTOMER_BEHAVIOR}


@pytest.mark.parametrize("table", [Tables.FEAT_CUSTOMER_RFM_DAILY, Tables.FEAT_CUSTOMER_BEHAVIOR])
def test_outputs_match_table_schema(outputs, table):
    _, written = outputs
    assert_matches_table_schema(written[table], table)


def test_rfm_output_is_consistent(outputs):
    results, written = outputs
    rows = rows_as_dicts(written[Tables.FEAT_CUSTOMER_RFM_DAILY])
    by_member = dict((r["loyalty_id"], r) for r in rows)
    assert set(MEMBERS) <= set(by_member)
    assert "L000100710" not in by_member              # soft-deleted member
    for row in rows:
        assert row["rfm_segment"] == rfm_segment(row["r_score"], row["f_score"], row["m_score"])
        assert row["frequency_90d"] <= row["frequency_365d"]
        assert row["tenure_days"] >= row["recency_days"] or row["recency_days"] is None
    # the most frequent shopper outranks the least frequent one
    assert by_member["L000100200"]["f_score"] > by_member["L000100608"]["f_score"]
    assert by_member["L000100608"]["customer_sk"] == 10   # current SCD2 version
    job = results["feat_customer_rfm"][0]
    assert sum(job.distribution.values()) == len(rows)
    json.dumps(job.metadata_extra())                     # metadata must be JSON serialisable


def test_behavior_output_is_consistent(outputs):
    _, written = outputs
    rows = dict((r["loyalty_id"], r) for r in rows_as_dicts(written[Tables.FEAT_CUSTOMER_BEHAVIOR]))
    assert set(MEMBERS) <= set(rows)
    assert rows["L000100217"]["preferred_channel"] == "WEB"
    assert rows["L000100234"]["preferred_channel"] == "APP"
    for row in rows.values():
        if row["category_share"]:
            assert sum(row["category_share"].values()) == pytest.approx(1.0, abs=1e-4)
        if row["promo_purchase_ratio"] is not None:
            assert Decimal("0") <= row["promo_purchase_ratio"] <= Decimal("1")
    assert rows["L000100251"]["web_sessions_30d"] == 4
    assert rows["L000100200"]["web_sessions_30d"] == 1


def test_outputs_pass_catalogue_validation(outputs):
    _, written = outputs
    for table, group in ((Tables.FEAT_CUSTOMER_RFM_DAILY, "customer_rfm"),
                         (Tables.FEAT_CUSTOMER_BEHAVIOR, "customer_behavior")):
        report = validate_feature_frame(written[table], get_feature_specs(group), table=table,
                                        key_cols=["customer_sk"], check_duplicates=True)
        assert not report.has_errors, report.summary()


def test_latest_features_view_feeds_churn_inputs(outputs):
    """Same join as sql/views/v_customer_features_latest.hql (LTV columns left out here)."""
    _, written = outputs
    rfm = written[Tables.FEAT_CUSTOMER_RFM_DAILY].drop("load_ts")
    behavior = written[Tables.FEAT_CUSTOMER_BEHAVIOR].drop("load_ts", "loyalty_id", "snapshot_dt")
    latest = (rfm.join(behavior, "customer_sk", "inner")
              .withColumn("trailing_12m_txn_cnt", F.col("frequency_365d"))
              .withColumn("months_active", F.lit(1)))
    churn_inputs = []
    for name in MODEL_FEATURE_SETS["churn_gbt"]:
        expr = F.expr(derived_feature_expression(name)) if name.startswith("pref_channel_") else F.col(name)
        churn_inputs.append(expr.cast("double").alias(name))
    assembled = latest.select("customer_sk", *churn_inputs)
    rows = rows_as_dicts(assembled)
    assert len(rows) == latest.count() >= len(MEMBERS)
    assert all(r["pref_channel_WEB"] in (0.0, 1.0) for r in rows)
    propensity = latest.select(*[F.expr(derived_feature_expression(n)).alias(n)
                                 for n in MODEL_FEATURE_SETS["propensity_category"] if n.startswith("share_")])
    totals = [sum(v for v in r.asDict().values()) for r in propensity.collect()]
    assert all(t == pytest.approx(1.0, abs=1e-4) or t == 0.0 for t in totals)


def test_rfm_recompute_on_next_day_is_stable(spark, frames, outputs):
    """Next day's snapshot carries the previous partition; the monetary distribution barely moves."""
    _, written = outputs
    config = load_config("dev", config_dir=os.environ["SA_CONFIG_DIR"], overrides={
        "audit.enabled": False, "impala.refresh_after_write": False, "features.write_metadata": False})
    next_frames = dict(frames)
    next_frames[Tables.FEAT_CUSTOMER_RFM_DAILY] = written[Tables.FEAT_CUSTOMER_RFM_DAILY]
    job = CustomerRfmJob(spark, config, RUN_DATE + datetime.timedelta(days=1))
    captured = stub_job_io(job, next_frames)
    job.execute()
    today = [float(r["monetary_365d"]) for r in rows_as_dicts(written[Tables.FEAT_CUSTOMER_RFM_DAILY])]
    tomorrow_rows = rows_as_dicts(captured[Tables.FEAT_CUSTOMER_RFM_DAILY])
    tomorrow = [float(r["monetary_365d"]) for r in tomorrow_rows]
    assert population_stability_index(today, tomorrow, bins=4) < 0.25
    assert all(r["snapshot_dt"] == "2024-01-16" for r in tomorrow_rows)
    assert all(r["recency_days"] is None or r["recency_days"] >= 1 for r in tomorrow_rows)
