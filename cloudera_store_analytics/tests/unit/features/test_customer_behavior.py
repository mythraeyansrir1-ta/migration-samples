"""Tests for store_analytics.features.customer_behavior."""
import datetime
from decimal import Decimal

import pytest

from store_analytics.common.table_registry import Tables
from store_analytics.features import customer_behavior as cb

from sa_testkit.builders import fact_loyalty_ledger_df, fact_returns_df, fact_sales_line_df, v_customer_current_df, \
    v_product_current_df
from sa_testkit.spark_helpers import rows_as_dicts, stub_job_io, table_df

D = datetime.date
SNAPSHOT = D(2024, 1, 15)


def line(txn_id, loyalty_id, sku_id, net, channel="STORE", store_id="S0101", sale_dt="2024-01-10", promo_id=None,
         is_return=False):
    return {"sales_line_id": "%s-%s" % (txn_id, sku_id), "txn_id": txn_id, "line_nbr": 1, "channel": channel,
            "store_id": store_id, "sku_id": sku_id, "loyalty_id": loyalty_id, "net_amt_usd": Decimal(str(net)),
            "promo_id": promo_id, "is_return": is_return, "sale_dt": sale_dt}


@pytest.fixture
def lines(spark):
    rows = [
        line("T1", "L000100200", "SKU0000101", 30.00, sale_dt="2024-01-01", promo_id="PRM240121"),
        line("T1", "L000100200", "SKU0000104", 10.00, sale_dt="2024-01-01"),
        line("W1", "L000100200", "SKU0000124", 60.00, channel="WEB", store_id="S0900", sale_dt="2024-01-11"),
        line("T2", "L000100200", "SKU0000112", 20.00, store_id="S0102", sale_dt="2024-01-15"),
        line("R1", "L000100200", "SKU0000104", -10.00, sale_dt="2024-01-15", is_return=True),
        # app-only member
        line("A1", "L000100217", "SKU0000128", 15.00, channel="APP", store_id="S0900", sale_dt="2024-01-12"),
        # a line of a SKU missing from the product dimension
        line("T3", "L000100217", "SKU9999999", 5.00, sale_dt="2024-01-12"),
        line("T9", None, "SKU0000101", 99.00),
    ]
    return table_df(spark, Tables.FACT_SALES_LINE, rows)


def test_channel_mix_is_dense_and_prefers_highest_spend(spark, lines):
    out = dict((r["loyalty_id"], r) for r in cb.channel_mix(lines, spark).collect())
    assert set(out) == {"L000100200", "L000100217"}
    mix = out["L000100200"]["channel_mix"]
    assert set(mix) == {"STORE", "WEB", "APP"}
    assert mix["STORE"] == pytest.approx(0.5)
    assert mix["WEB"] == pytest.approx(0.5)
    assert mix["APP"] == 0.0
    # tie between STORE and WEB goes to STORE
    assert out["L000100200"]["preferred_channel"] == "STORE"
    assert out["L000100217"]["preferred_channel"] == "APP"
    assert out["L000100217"]["channel_mix"]["APP"] == pytest.approx(0.75)


def test_channel_mix_zero_spend_has_no_preferred_channel(spark):
    df = table_df(spark, Tables.FACT_SALES_LINE, [line("T1", "L1", "SKU0000101", 0.0)])
    row = cb.channel_mix(df, spark).collect()[0]
    assert row["preferred_channel"] is None
    assert row["channel_mix"] == {"STORE": 0.0, "WEB": 0.0, "APP": 0.0}


def test_category_share_uses_current_hierarchy(spark, lines):
    out = dict((r["loyalty_id"], r) for r in cb.category_share(lines, v_product_current_df(spark)).collect())
    shares = out["L000100200"]["category_share"]
    assert shares == pytest.approx({"C1010": 0.25, "C1020": 1 / 12.0, "C4010": 0.5, "C1050": 1 / 6.0}, abs=1e-5)
    assert out["L000100200"]["top_category_cd"] == "C4010"
    assert out["L000100200"]["distinct_categories_365d"] == 4
    # the unknown SKU is ignored
    assert out["L000100217"]["category_share"] == {"C5010": 1.0}


def test_purchase_cadence(lines):
    out = dict((r["loyalty_id"], r) for r in cb.purchase_cadence(lines).collect())
    top = out["L000100200"]
    # purchase days 2024-01-01, 01-11, 01-15 -> 14 days over 2 gaps
    assert top["avg_days_between_purchases"] == pytest.approx(7.0)
    assert top["distinct_stores_365d"] == 2       # S0101, S0102 (web order not a store visit)
    assert top["promo_purchase_ratio"] == pytest.approx(1 / 3.0)
    assert out["L000100217"]["avg_days_between_purchases"] is None
    assert out["L000100217"]["distinct_stores_365d"] == 1


def test_return_metrics(spark, lines):
    returns = table_df(spark, Tables.FACT_RETURNS, [
        {"return_id": "RTN1", "loyalty_id": "L000100200", "refund_amt_usd": Decimal("-12.00"),
         "return_dt": "2024-01-14"},
        {"return_id": "RTN2", "loyalty_id": "L000100217", "refund_amt_usd": Decimal("-500.00"),
         "return_dt": "2024-01-14"},
        {"return_id": "RTN3", "loyalty_id": "L000100336", "refund_amt_usd": Decimal("-5.00"),
         "return_dt": "2024-01-14"}])
    out = dict((r["loyalty_id"], r) for r in cb.return_metrics(lines, returns).collect())
    assert out["L000100200"]["return_rate_365d"] == pytest.approx(0.1)
    assert out["L000100217"]["return_rate_365d"] == 1.0          # capped
    assert out["L000100336"]["return_rate_365d"] is None         # no purchases in the window
    assert out["L000100336"]["returns_365d"] == 1


def _session(session_id, loyalty_id, session_dt, product_views=0, carts=0, purchased=False, is_bot=False):
    return {"session_id": session_id, "loyalty_id": loyalty_id, "product_views": product_views,
            "add_to_cart_cnt": carts, "purchase_flag": purchased, "is_bot": is_bot, "session_dt": session_dt}


def test_web_funnel_metrics(spark):
    sessions = table_df(spark, Tables.FACT_WEB_SESSIONS, [
        _session("s1", "L000100200", "2024-01-14", product_views=5, carts=2, purchased=True),
        _session("s2", "L000100200", "2024-01-10", product_views=3, carts=1),
        _session("s3", "L000100200", "2023-11-20", product_views=9, carts=0),       # in 90d only
        _session("s4", "L000100200", "2023-12-01", is_bot=True, purchased=True),     # bots excluded
        _session("s5", "L000100217", "2023-12-01", product_views=1),
        _session("s6", None, "2024-01-14", product_views=4),
    ])
    out = dict((r["loyalty_id"], r) for r in cb.web_funnel_metrics(sessions, SNAPSHOT).collect())
    top = out["L000100200"]
    assert top["web_sessions_30d"] == 2
    assert top["web_product_views_30d"] == 8
    assert top["web_add_to_cart_30d"] == 3
    assert top["web_purchases_30d"] == 1
    assert top["cart_abandon_rate_30d"] == pytest.approx(0.5)
    assert top["web_conversion_rate_90d"] == pytest.approx(1 / 3.0)
    assert top["days_since_last_web_visit"] == 1
    other = out["L000100217"]
    assert other["web_sessions_30d"] == 0
    assert other["cart_abandon_rate_30d"] is None
    assert other["days_since_last_web_visit"] == 45


def test_loyalty_metrics_from_sample_ledger(spark):
    ledger = fact_loyalty_ledger_df(spark)
    out = dict((r["loyalty_id"], r) for r in cb.loyalty_metrics(ledger, SNAPSHOT).collect())
    assert out, "sample ledger has member events"
    for row in out.values():
        assert row["points_balance"] >= 0
        assert row["points_redeemed_365d"] >= 0


def test_loyalty_metrics_latest_balance_and_counts(spark):
    def ev(event_id, event_type, points, balance, ts):
        return {"event_id": event_id, "loyalty_id": "L000100608", "event_type": event_type, "points": points,
                "running_points_balance": balance, "event_ts": ts, "event_dt": ts.strftime("%Y-%m-%d")}
    dt = datetime.datetime
    ledger = table_df(spark, Tables.FACT_LOYALTY_LEDGER, [
        ev("e1", "EARN", 100, 6580, dt(2024, 1, 2, 10)), ev("e2", "REDEEM", -500, 6080, dt(2024, 1, 9, 10)),
        ev("e3", "TIER_CHANGE", 0, 6080, dt(2023, 11, 20, 8)), ev("e4", "EARN", 40, 6120, dt(2024, 1, 14, 9)),
        ev("e5", "EARN", 999, 7119, dt(2024, 1, 16, 9))])   # after the snapshot
    row = cb.loyalty_metrics(ledger, SNAPSHOT).collect()[0]
    assert row["points_balance"] == 6120
    assert row["points_redeemed_365d"] == 500
    assert row["tier_changes_365d"] == 1


def test_assemble_defaults(spark):
    customers = v_customer_current_df(spark)
    web_only = spark.createDataFrame([("L000100251", 2, 3, 1, 0, None, 0.0, 4)],
                                     "loyalty_id string, web_sessions_30d int, web_product_views_30d int, "
                                     "web_add_to_cart_30d int, web_purchases_30d int, cart_abandon_rate_30d double, "
                                     "web_conversion_rate_90d double, days_since_last_web_visit int")
    out = cb.assemble_behavior_features(customers, [web_only]).collect()
    assert len(out) == 1
    row = out[0]
    assert row["customer_sk"] == 4
    assert row["channel_mix"] == {"STORE": 0.0, "WEB": 0.0, "APP": 0.0}
    assert row["distinct_categories_365d"] == 0
    assert row["points_redeemed_365d"] == 0
    assert row["web_conversion_rate_90d"] == Decimal("0.0000")
    assert row["return_rate_365d"] is None


def test_channel_dimension_is_three_rows(spark):
    rows = cb.channel_dimension(spark).orderBy("channel_priority").collect()
    assert [r["channel"] for r in rows] == ["STORE", "WEB", "APP"]


def _behavior_job(spark, job_config, tables, **params):
    config = job_config.with_overrides({"features.write_metadata": False})
    job = cb.CustomerBehaviorFeaturesJob(spark, config, SNAPSHOT, params=params)
    return job, stub_job_io(job, tables)


def test_job_on_sample_data(spark, job_config):
    sessions = table_df(spark, Tables.FACT_WEB_SESSIONS, [
        _session("s1", "L000100217", "2024-01-14", product_views=2, carts=1, purchased=True)])
    tables = {Tables.FACT_SALES_LINE: fact_sales_line_df(spark), Tables.FACT_RETURNS: fact_returns_df(spark),
              Tables.FACT_WEB_SESSIONS: sessions, Tables.FACT_LOYALTY_LEDGER: fact_loyalty_ledger_df(spark),
              Tables.V_CUSTOMER_CURRENT: v_customer_current_df(spark),
              Tables.V_PRODUCT_CURRENT: v_product_current_df(spark)}
    job, captured = _behavior_job(spark, job_config, tables)
    metrics = job.execute()
    out = captured[Tables.FEAT_CUSTOMER_BEHAVIOR]
    assert out.columns[-1] == "snapshot_dt"
    rows = rows_as_dicts(out)
    assert metrics["rows"] == len(rows) > 0
    assert len(set(r["customer_sk"] for r in rows)) == len(rows)
    for row in rows:
        assert set(row["channel_mix"]) == {"STORE", "WEB", "APP"}
        total = sum(row["channel_mix"].values())
        assert total == pytest.approx(1.0, abs=1e-5) or total == 0.0
    web = [r for r in rows if r["loyalty_id"] == "L000100217"][0]
    assert web["web_sessions_30d"] == 1
    assert web["web_conversion_rate_90d"] == Decimal("1.0000")
    assert any(k.startswith("preferred_channel.") for k in job.metrics)
    assert job.validation_report is not None and not job.validation_report.has_errors


def test_job_skip_families(spark, job_config):
    tables = {Tables.FACT_SALES_LINE: fact_sales_line_df(spark),
              Tables.V_CUSTOMER_CURRENT: v_customer_current_df(spark),
              Tables.V_PRODUCT_CURRENT: v_product_current_df(spark)}
    job, captured = _behavior_job(spark, job_config, tables, skip_families="web,loyalty,returns,bogus")
    job.execute()
    read = set(captured.tables_read())
    assert Tables.FACT_WEB_SESSIONS not in read and Tables.FACT_LOYALTY_LEDGER not in read
    assert job.metrics["skipped_families"] == "web,loyalty,returns"
    rows = rows_as_dicts(captured[Tables.FEAT_CUSTOMER_BEHAVIOR])
    assert all(r["web_sessions_30d"] == 0 and r["points_balance"] is None for r in rows)
    assert job.metadata_extra()["windows"]["long"] == 365
