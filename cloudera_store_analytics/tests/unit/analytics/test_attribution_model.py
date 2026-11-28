"""Tests for store_analytics.analytics.attribution_model."""
import datetime
from decimal import Decimal

import pytest

from store_analytics.analytics import attribution_model as am
from store_analytics.common.constants import STATUS_SKIPPED, STATUS_SUCCESS
from store_analytics.common.exceptions import ConfigError
from store_analytics.common.table_registry import Tables

from sa_testkit.spark_helpers import rows_as_dicts, stub_job_io, table_df

RUN_DATE = datetime.date(2024, 1, 15)
TS = datetime.datetime


def session(session_id, start, source, loyalty_id=None, anonymous_id="anon-0000000000a1", order_id=None,
            is_bot=False, device="desktop"):
    return {"session_id": session_id, "anonymous_id": anonymous_id, "loyalty_id": loyalty_id,
            "session_start_ts": start, "traffic_source": source, "device_type": device,
            "purchase_flag": order_id is not None, "order_id": order_id, "is_bot": is_bot,
            "session_dt": start.date().isoformat()}


def order(order_id, ts, value, channel="WEB", status="SHIPPED", loyalty_id=None):
    return {"order_id": order_id, "order_ts": ts, "channel": channel, "loyalty_id": loyalty_id,
            "payment_amt": Decimal(str(value)), "order_status": status, "order_dt": ts.date().isoformat()}


@pytest.fixture
def inputs(spark):
    sessions = [
        # logged-in customer: 4 touches across devices, converts on the 15th
        session("S1", TS(2023, 12, 20, 9), "email", loyalty_id="L000100200", anonymous_id="anon-00000000aa01"),
        session("S2", TS(2024, 1, 5, 9), "SEARCH", loyalty_id="L000100200", anonymous_id="anon-00000000aa02",
                device="mobile"),
        session("S3", TS(2024, 1, 12, 9), "SOCIAL", loyalty_id="L000100200", anonymous_id="anon-00000000aa02"),
        session("S4", TS(2024, 1, 15, 9), "DIRECT", loyalty_id="L000100200", anonymous_id="anon-00000000aa01",
                order_id="W0000000001"),
        # older than the 30-day lookback: not a touch
        session("S0", TS(2023, 12, 1, 9), "AFFILIATE", loyalty_id="L000100200"),
        # anonymous visitor with two touches
        session("A1", TS(2024, 1, 14, 20), "SEARCH", anonymous_id="anon-0000000000b1"),
        session("A2", TS(2024, 1, 15, 8), "EMAIL", anonymous_id="anon-0000000000b1", order_id="W0000000002",
                device="mobile"),
        # bot traffic is ignored, single-touch app order
        session("B1", TS(2024, 1, 15, 7), "DIRECT", anonymous_id="anon-0000000000b1", is_bot=True),
        session("C1", TS(2024, 1, 15, 12), "PUSH", anonymous_id="anon-0000000000c1", order_id="W0000000003",
                device="mobile"),
    ]
    orders = [
        order("W0000000001", TS(2024, 1, 15, 9, 20), 100.0, loyalty_id="L000100200"),
        order("W0000000002", TS(2024, 1, 15, 8, 30), 50.0),
        order("W0000000003", TS(2024, 1, 15, 12, 10), 30.0, channel="APP"),
        order("W0000000004", TS(2024, 1, 15, 13, 0), 999.0, status="CANCELLED"),
        order("W0000000005", TS(2024, 1, 15, 14, 0), 20.0, channel="APP"),       # "buy again", no session
    ]
    return {Tables.FACT_WEB_SESSIONS: table_df(spark, Tables.FACT_WEB_SESSIONS, sessions),
            Tables.STG_ECOM_ORDERS: table_df(spark, Tables.STG_ECOM_ORDERS, orders)}


def credited_frame(inputs, lookback=30, half_life=7.0):
    orders = am.online_orders(inputs[Tables.STG_ECOM_ORDERS])
    sessions = am.prepare_sessions(inputs[Tables.FACT_WEB_SESSIONS])
    paths = am.build_paths(am.converting_sessions(sessions, orders), sessions, lookback)
    return am.assign_credit(paths, half_life)


def test_paths_respect_lookback_identity_and_bots(spark, inputs):
    rows = rows_as_dicts(credited_frame(inputs), order_by=["order_id", "pos"])
    paths = {}
    for row in rows:
        paths.setdefault(row["order_id"], []).append(row["traffic_source"])
    assert paths == {"W0000000001": ["EMAIL", "SEARCH", "SOCIAL", "DIRECT"],
                     "W0000000002": ["SEARCH", "EMAIL"],
                     "W0000000003": ["PUSH"]}


def test_credit_per_model(spark, inputs):
    rows = dict(((r["order_id"], r["pos"]), r) for r in rows_as_dicts(credited_frame(inputs)))
    first, last = rows[("W0000000001", 1)], rows[("W0000000001", 4)]
    assert (first["first_touch"], first["last_touch"]) == (1.0, 0.0)
    assert (last["first_touch"], last["last_touch"]) == (0.0, 1.0)
    assert first["linear"] == pytest.approx(0.25)
    assert first["position_40_20_40"] == pytest.approx(0.4)
    assert rows[("W0000000001", 2)]["position_40_20_40"] == pytest.approx(0.1)
    assert rows[("W0000000002", 1)]["position_40_20_40"] == pytest.approx(0.5)
    assert rows[("W0000000003", 1)]["time_decay"] == pytest.approx(1.0)
    # time decay: the converting session (0 days) weighs 2^(26/7) times the 26-day-old first touch
    assert last["time_decay"] / first["time_decay"] == pytest.approx(2 ** (26.0 / 7.0), rel=1e-6)
    assert max(am.credit_check(credited_frame(inputs)).values()) < 1e-9


def test_attribution_by_source_shares(spark, inputs):
    out = dict(((r["model"], r["channel"], r["traffic_source"]), r)
               for r in rows_as_dicts(am.attribution_by_source(credited_frame(inputs))))
    assert out[("last_touch", "WEB", "DIRECT")]["attributed_revenue"] == pytest.approx(100.0)
    assert out[("last_touch", "WEB", "SEARCH")]["attributed_revenue"] == pytest.approx(0.0)
    assert out[("first_touch", "WEB", "SEARCH")]["attributed_revenue"] == pytest.approx(50.0)
    assert out[("linear", "WEB", "EMAIL")]["attributed_revenue"] == pytest.approx(25.0 + 25.0)
    assert out[("position_40_20_40", "WEB", "EMAIL")]["attributed_orders"] == pytest.approx(0.9)
    assert out[("position_40_20_40", "WEB", "EMAIL")]["is_default_model"] is True
    assert out[("linear", "APP", "PUSH")]["revenue_share_pct"] == pytest.approx(100.0)
    web_shares = [r["revenue_share_pct"] for k, r in out.items() if k[0] == "time_decay" and k[1] == "WEB"]
    assert sum(web_shares) == pytest.approx(100.0, abs=1e-3)


def test_top_paths(spark, inputs):
    paths = rows_as_dicts(am.top_paths(credited_frame(inputs), limit=2))
    assert [p["path"] for p in paths] == ["EMAIL > SEARCH > SOCIAL > DIRECT", "PUSH"]
    assert paths[0]["touches"] == 4 and paths[0]["revenue"] == pytest.approx(100.0)


def make_job(spark, job_config, inputs, params=None):
    job = am.AttributionModelJob(spark, job_config, RUN_DATE, params=params)
    stub_job_io(job, inputs)
    exports = {}
    job.write_export = lambda df, name: exports.__setitem__(name, rows_as_dicts(df))
    job.write_summary = lambda payload: exports.__setitem__("summary", dict(payload))
    return job, exports


def test_job_exports_attribution(spark, job_config, inputs):
    job, exports = make_job(spark, job_config, inputs)
    result = job.run(raise_on_failure=True)
    assert result.status == STATUS_SUCCESS, result.error
    assert result.metrics["orders"] == 4                       # cancelled order excluded
    assert result.metrics["orders_attributed"] == 3
    assert result.metrics["coverage_pct"] == pytest.approx(75.0)
    assert result.metrics["mean_path_len"] == pytest.approx((4 + 2 + 1) / 3.0, abs=1e-3)
    assert set(exports) == {"by_source", "model_comparison", "paths", "summary"}
    assert result.metrics["multi_device_pct"] == pytest.approx(66.67)       # orders 1 and 2 span two devices
    assert exports["summary"]["path_length_bands"] == {"1": 1, "2": 1, "4-5": 1}
    assert len(set(r["model"] for r in exports["by_source"])) == len(am.MODELS)


def test_shorter_lookback_drops_old_touches(spark, job_config, inputs):
    rows = rows_as_dicts(credited_frame(inputs, lookback=7))
    assert sorted(r["session_id"] for r in rows if r["order_id"] == "W0000000001") == ["S3", "S4"]


def test_job_skips_without_orders(spark, job_config, inputs):
    inputs[Tables.STG_ECOM_ORDERS] = table_df(spark, Tables.STG_ECOM_ORDERS, [])
    job, exports = make_job(spark, job_config, inputs)
    assert job.run(raise_on_failure=True).status == STATUS_SKIPPED
    assert exports == {}


def test_invalid_settings(spark, job_config, inputs):
    job, _ = make_job(spark, job_config, inputs, params={"lookback_days": "120"})
    with pytest.raises(ConfigError):
        job.settings()
    with pytest.raises(ValueError):
        am.assign_credit(None, half_life_days=0)


def test_model_comparison_against_last_touch(spark, inputs):
    by_source = am.attribution_by_source(credited_frame(inputs))
    out = dict(((r["model"], r["channel"], r["traffic_source"]), r)
               for r in rows_as_dicts(am.model_comparison(by_source)))
    assert all(key[0] != "last_touch" for key in out)
    email = out[("position_40_20_40", "WEB", "EMAIL")]
    # last touch: EMAIL 50 of 150 WEB revenue; position based: 0.4 x 100 + 0.5 x 50 = 65
    assert email["baseline_share_pct"] == pytest.approx(100.0 / 3, abs=1e-3)
    assert email["revenue_vs_baseline_pct"] == pytest.approx(30.0)
    assert out[("first_touch", "WEB", "SEARCH")]["revenue_vs_baseline_pct"] is None   # no last-touch revenue
