"""Unit tests for engineering.core.web_sessionization."""
import datetime
import hashlib
from decimal import Decimal

import pytest

from store_analytics.common.exceptions import ConfigError
from store_analytics.common.table_registry import Tables

from sa_testkit import builders, sample_rows
from sa_testkit.spark_helpers import assert_rows_equal, create_df, rows_as_dicts, stub_job_io

F = pytest.importorskip("pyspark.sql.functions")
ws = pytest.importorskip("store_analytics.engineering.core.web_sessionization")

pytestmark = pytest.mark.spark

dt = datetime.datetime
EVENT_SCHEMA = ("event_id STRING, event_ts TIMESTAMP, anonymous_id STRING, loyalty_id STRING, event_type STRING, "
                "page_type STRING, referrer_domain STRING, sku_id STRING, order_id STRING, device_type STRING, "
                "browser STRING, geo_country_cd STRING, properties MAP<STRING,STRING>, is_bot BOOLEAN")


def _md5_session(anonymous_id, start):
    return hashlib.md5(("%s|%s" % (anonymous_id, start.strftime("%Y-%m-%d %H:%M:%S"))).encode("utf-8")).hexdigest()


def _event(anon, ts, event_type="page_view", **extra):
    row = {"event_id": "%s-%s" % (anon, ts.strftime("%H%M%S")), "event_ts": ts, "anonymous_id": anon,
           "event_type": event_type, "page_type": "HOME", "device_type": "desktop", "browser": "Chrome",
           "geo_country_cd": "US", "properties": {}, "is_bot": False}
    row.update(extra)
    return row


@pytest.fixture(scope="module")
def sample_events(spark):
    return builders.stg_clickstream_events_df(spark)


class MemoryHdfs(object):
    """Just enough of HdfsClient for the backfill progress file."""

    def __init__(self):
        self.files = {}

    def exists(self, path):
        return path in self.files

    def read_json(self, path):
        return self.files[path]

    def write_json(self, path, payload):
        import json
        self.files[path] = json.loads(json.dumps(payload))


# ---------------------------------------------------------------------------------------------
# configuration and read window
# ---------------------------------------------------------------------------------------------
def test_config_defaults_and_overrides(job_config):
    cfg = ws.SessionizationConfig.from_config(job_config, {"timeout_minutes": "45", "include_bot_sessions": "yes",
                                                           "placeholder_ids": "anon-x, anon-y", "unrelated": "1"})
    assert cfg.timeout_minutes == 45
    assert cfg.include_bot_sessions is True
    assert cfg.placeholder_ids == ("anon-x", "anon-y")
    assert ws.SessionizationConfig.from_config(job_config).timeout_minutes == 30
    assert "timeout_minutes" in repr(cfg)
    with pytest.raises(ConfigError):
        ws.SessionizationConfig(timeout_minutes=0)
    with pytest.raises(ConfigError):
        ws.SessionizationConfig(carry_over_hours=30)
    with pytest.raises(ConfigError):
        ws.SessionizationConfig(session_gap=10)


def test_event_read_bounds_cover_carry_over():
    lower, upper, partitions = ws.event_read_bounds("2024-01-15", "2024-01-15")
    assert lower == dt(2024, 1, 14, 23, 30)
    assert upper == dt(2024, 1, 16, 3, 0)
    assert partitions == ["2024-01-14", "2024-01-15", "2024-01-16"]
    lower, upper, partitions = ws.event_read_bounds("2024-01-14", "2024-01-15",
                                                    ws.SessionizationConfig(carry_over_hours=0, timeout_minutes=10))
    assert (lower, upper) == (dt(2024, 1, 13, 23, 50), dt(2024, 1, 16, 0, 0))
    assert partitions == ["2024-01-13", "2024-01-14", "2024-01-15"]


# ---------------------------------------------------------------------------------------------
# bots
# ---------------------------------------------------------------------------------------------
def test_filter_bot_traffic_removes_flagged_placeholder_and_fast_visitors(spark, sample_events):
    burst = [_event("anon-a1a1a1a1a1a1", dt(2024, 1, 15, 9, 0, 0) + datetime.timedelta(milliseconds=500 * i),
                    event_id="burst-%03d" % i) for i in range(70)]
    extra = create_df(spark, burst + [_event("anon-000000000000", dt(2024, 1, 15, 9, 5)),
                                      _event(None, dt(2024, 1, 15, 9, 6), event_id="no-id")], EVENT_SCHEMA)
    events = sample_events.select(*extra.columns).unionByName(extra)
    reasons = dict((r["anonymous_id"], r["bot_reason"]) for r in rows_as_dicts(ws.bot_visitors(events)))
    assert reasons == {"anon-deadbeef0042": "FLAGGED", "anon-000000000000": "PLACEHOLDER_ID",
                       "anon-a1a1a1a1a1a1": "EVENT_RATE"}
    humans = ws.filter_bot_traffic(events)
    visitors = sorted(r["anonymous_id"] for r in rows_as_dicts(humans.select("anonymous_id").distinct()))
    assert visitors == ["anon-1b3d5f7a9c0e", "anon-3f9a1c7e5b20", "anon-5e7f9a0b2c4d", "anon-8c2d4e6f1a3b"]
    assert ws.bot_events(events).select("anonymous_id").distinct().count() == 3


# ---------------------------------------------------------------------------------------------
# sessions
# ---------------------------------------------------------------------------------------------
def test_assign_sessions_splits_on_gap_and_keeps_midnight_session(spark, sample_events):
    sessions = ws.assign_sessions(ws.filter_bot_traffic(sample_events), timeout_minutes=30)
    per_session = rows_as_dicts(sessions.groupBy("anonymous_id", "session_id", "session_dt", "session_start_ts")
                                .agg(F.count("*").alias("events")), order_by=["anonymous_id", "session_start_ts"])
    assert [(r["anonymous_id"], r["session_dt"], r["events"]) for r in per_session] == [
        ("anon-1b3d5f7a9c0e", "2024-01-15", 5),
        ("anon-3f9a1c7e5b20", "2024-01-14", 8),
        ("anon-5e7f9a0b2c4d", "2024-01-15", 7),
        ("anon-5e7f9a0b2c4d", "2024-01-15", 2),
        ("anon-8c2d4e6f1a3b", "2024-01-14", 4),
    ]
    for row in per_session:
        assert row["session_id"] == _md5_session(row["anonymous_id"], row["session_start_ts"])
    exits = rows_as_dicts(sessions.where("is_session_exit AND anonymous_id = 'anon-8c2d4e6f1a3b'"))
    assert exits[0]["event_ts"] == dt(2024, 1, 15, 0, 9, 47)
    assert exits[0]["event_seq"] == 4


def test_assign_sessions_longer_timeout_merges_visits(spark, sample_events):
    sessions = ws.assign_sessions(ws.filter_bot_traffic(sample_events), timeout_minutes=60)
    assert sessions.where("anonymous_id = 'anon-5e7f9a0b2c4d'").select("session_id").distinct().count() == 1


def test_assign_sessions_cuts_marathon_sessions(spark):
    rows = [_event("anon-kiosk0000001", dt(2024, 1, 15, 0, 0) + datetime.timedelta(minutes=20 * i))
            for i in range(40)]  # one event every 20 minutes for 13+ hours
    events = create_df(spark, rows, EVENT_SCHEMA)
    assert ws.assign_sessions(events, 30).select("session_id").distinct().count() == 1
    sliced = ws.assign_sessions(events, 30, max_session_hours=6)
    starts = sorted(r["session_start_ts"] for r in rows_as_dicts(sliced.select("session_start_ts").distinct()))
    assert starts == [dt(2024, 1, 15, 0, 0), dt(2024, 1, 15, 6, 0), dt(2024, 1, 15, 12, 0)]


def test_stitch_identities_first_login_wins(spark):
    rows = [
        _event("anon-shared000001", dt(2024, 1, 15, 10, 0)),
        _event("anon-shared000001", dt(2024, 1, 15, 10, 2), "login", loyalty_id="L000100200"),
        _event("anon-shared000001", dt(2024, 1, 15, 10, 4), "login", loyalty_id="L000100217"),
        _event("anon-shared000001", dt(2024, 1, 15, 12, 0)),  # next session, no carry-over of the id
    ]
    stitched = ws.stitch_identities(ws.assign_sessions(create_df(spark, rows, EVENT_SCHEMA), 30))
    result = rows_as_dicts(stitched, order_by="event_ts")
    assert [r["session_loyalty_id"] for r in result] == ["L000100200"] * 3 + [None]
    assert [r["ids_in_session"] for r in result] == [2, 2, 2, 0]


# ---------------------------------------------------------------------------------------------
# aggregation, traffic source, orders
# ---------------------------------------------------------------------------------------------
@pytest.fixture(scope="module")
def sample_sessions(spark, sample_events):
    sessionized = ws.sessionize_events(sample_events)
    return ws.classify_traffic_source(ws.aggregate_sessions(sessionized)).cache()


def test_aggregate_sessions_funnel_and_entry_exit(sample_sessions):
    app = rows_as_dicts(sample_sessions.where("anonymous_id = 'anon-5e7f9a0b2c4d'"), order_by="session_start_ts")
    first, second = app
    assert first["loyalty_id"] == "L000100251"
    assert (first["event_count"], first["page_views"], first["product_views"], first["searches"],
            first["add_to_cart_cnt"]) == (7, 0, 2, 0, 2)
    assert first["checkout_start_flag"] and first["purchase_flag"]
    assert first["order_id"] == "W5100040002"
    assert first["duration_sec"] == 370
    assert (first["entry_page_type"], first["exit_page_type"]) == ("ACCOUNT", "CONFIRMATION")
    assert first["viewed_skus"] == ["SKU0000112", "SKU0000141"]
    assert first["event_type_counts"] == {"login": 1, "product_view": 2, "add_to_cart": 2, "checkout_start": 1,
                                          "purchase": 1}
    assert first["traffic_source"] == "APP"
    assert (second["event_count"], second["page_views"], second["searches"], second["duration_sec"]) == (2, 1, 1, 52)
    assert second["purchase_flag"] is False and second["order_id"] is None
    assert second["traffic_source"] == "APP"
    assert second["is_bot"] is False


def test_traffic_sources_of_sample_visits(sample_sessions):
    sources = dict((r["anonymous_id"], r["traffic_source"]) for r in
                   rows_as_dicts(sample_sessions.where("event_count > 2").select("anonymous_id", "traffic_source")))
    assert sources == {"anon-3f9a1c7e5b20": "ORGANIC_SEARCH", "anon-8c2d4e6f1a3b": "SOCIAL",
                       "anon-5e7f9a0b2c4d": "APP", "anon-1b3d5f7a9c0e": "EMAIL"}


@pytest.mark.parametrize("referrer,utm_source,utm_medium,browser,app_build,expected", [
    ("search.example", "search", "cpc", "Chrome", None, "PAID_SEARCH"),
    ("deals.example", "affiliate", None, "Chrome", None, "AFFILIATE"),
    ("webmail.example", None, None, "Safari", None, "EMAIL"),
    ("m.social.example", None, None, "Safari", None, "SOCIAL"),
    ("www.find.example", None, None, "Chrome", None, "ORGANIC_SEARCH"),
    (None, None, None, "SynthMartApp", None, "APP"),
    ("www.synthmart.example", None, None, "Chrome", None, "INTERNAL"),
    ("blog.example", None, None, "Firefox", None, "REFERRAL"),
    (None, None, None, "Chrome", None, "DIRECT"),
    ("www.synthmart.example", None, None, "Chrome", "5121", "APP"),
])
def test_classify_traffic_source_rules(spark, referrer, utm_source, utm_medium, browser, app_build, expected):
    schema = "referrer_domain STRING, utm_source STRING, utm_medium STRING, entry_browser STRING, app_build STRING"
    frame = create_df(spark, [{"referrer_domain": referrer, "utm_source": utm_source, "utm_medium": utm_medium,
                               "entry_browser": browser, "app_build": app_build}], schema)
    assert rows_as_dicts(ws.classify_traffic_source(frame))[0]["traffic_source"] == expected


def test_order_values_and_attribution(spark, sample_sessions):
    orders = builders.stg_ecom_orders_df(spark)
    values = dict((r["order_id"], (r["order_status"], r["order_merch_amt"]))
                  for r in rows_as_dicts(ws.order_values(orders)))
    assert values == {"W5100040001": ("SHIPPED", Decimal("86.98")), "W5100040002": ("SHIPPED", Decimal("23.47")),
                      "W5100040003": ("CANCELLED", Decimal("35.99"))}
    attributed = rows_as_dicts(ws.attribute_orders(sample_sessions, orders).where("purchase_flag"),
                               order_by="session_start_ts")
    assert [(r["order_id"], r["order_net_amt"], r["order_recovered"]) for r in attributed] == [
        ("W5100040001", Decimal("86.98"), False),
        ("W5100040002", Decimal("23.47"), False),
        ("W5100040003", None, False),
    ]


def test_attribute_orders_recovers_missing_order_id(spark, sample_sessions):
    orders = builders.stg_ecom_orders_df(spark)
    broken = sample_sessions.withColumn(
        "order_id", F.when(F.col("anonymous_id") == "anon-5e7f9a0b2c4d", F.lit(None)).otherwise(F.col("order_id")))
    attributed = rows_as_dicts(ws.attribute_orders(broken, orders).where(
        "anonymous_id = 'anon-5e7f9a0b2c4d' AND purchase_flag"))
    assert len(attributed) == 1
    assert attributed[0]["order_id"] == "W5100040002"
    assert attributed[0]["order_recovered"] is True
    assert attributed[0]["order_net_amt"] == Decimal("23.47")


def test_session_kpis(sample_sessions):
    kpis = ws.session_kpis(sample_sessions)
    assert kpis["sessions"] == 5
    assert kpis["session_events"] == 26
    assert kpis["conversion_rate_pct"] == 60.0
    assert kpis["identified_pct"] == 60.0


# ---------------------------------------------------------------------------------------------
# job
# ---------------------------------------------------------------------------------------------
def _frames(spark):
    return builders.frames_for(spark, ws.WebSessionizationJob.input_tables)


def test_job_daily_run_writes_sessions_starting_on_run_date(spark, job_config, run_date):
    job = ws.WebSessionizationJob(spark, job_config, run_date)
    captured = stub_job_io(job, _frames(spark))
    result = job.run(raise_on_failure=True)
    assert result.status == "SUCCESS"
    written = captured[Tables.FACT_WEB_SESSIONS]
    from store_analytics.common.schema_registry import column_names
    assert written.columns == column_names(Tables.FACT_WEB_SESSIONS, include_partitions=True)
    assert_rows_equal(written, [
        {"anonymous_id": "anon-5e7f9a0b2c4d", "session_start_ts": dt(2024, 1, 15, 7, 40, 2), "customer_sk": 4,
         "loyalty_id": "L000100251", "order_net_amt": Decimal("23.47"), "traffic_source": "APP",
         "device_type": "mobile", "session_dt": "2024-01-15"},
        {"anonymous_id": "anon-5e7f9a0b2c4d", "session_start_ts": dt(2024, 1, 15, 8, 35, 10), "customer_sk": 4,
         "loyalty_id": "L000100251", "order_net_amt": None, "traffic_source": "APP", "device_type": "mobile",
         "session_dt": "2024-01-15"},
        {"anonymous_id": "anon-1b3d5f7a9c0e", "session_start_ts": dt(2024, 1, 15, 20, 58, 0), "customer_sk": -1,
         "loyalty_id": None, "order_net_amt": None, "traffic_source": "EMAIL", "device_type": "tablet",
         "session_dt": "2024-01-15"},
    ], order_by="session_start_ts")
    assert result.metrics["sessions_written"] == 3
    assert result.metrics["chunks_processed"] == 1
    # the session started before midnight is not written again with 2024-01-15
    assert written.where("anonymous_id = 'anon-8c2d4e6f1a3b'").count() == 0


def test_job_previous_day_includes_events_after_midnight(spark, job_config):
    job = ws.WebSessionizationJob(spark, job_config, datetime.date(2024, 1, 14))
    captured = stub_job_io(job, _frames(spark))
    job.run(raise_on_failure=True)
    rows = rows_as_dicts(captured[Tables.FACT_WEB_SESSIONS], order_by="session_start_ts")
    assert [(r["anonymous_id"], r["event_count"], r["session_end_ts"]) for r in rows] == [
        ("anon-3f9a1c7e5b20", 8, dt(2024, 1, 14, 20, 15, 7)),
        ("anon-8c2d4e6f1a3b", 4, dt(2024, 1, 15, 0, 9, 47)),
    ]
    assert rows[0]["order_net_amt"] == Decimal("86.98") and rows[0]["customer_sk"] == 2


def test_job_deduplicates_redelivered_events(spark, job_config, run_date):
    frames = _frames(spark)
    events = frames[Tables.STG_CLICKSTREAM_EVENTS]
    frames[Tables.STG_CLICKSTREAM_EVENTS] = events.unionByName(
        events.withColumn("load_ts", F.col("load_ts") + F.expr("INTERVAL 1 HOURS")))
    job = ws.WebSessionizationJob(spark, job_config, run_date)
    captured = stub_job_io(job, frames)
    job.run(raise_on_failure=True)
    counts = sorted(r["event_count"] for r in rows_as_dicts(captured[Tables.FACT_WEB_SESSIONS]))
    assert counts == [2, 5, 7]


def test_job_backfill_records_and_resumes_chunks(spark, job_config, run_date):
    params = {"mode": "backfill", "start_date": "2024-01-14", "end_date": "2024-01-15", "chunk_days": "1"}
    job = ws.WebSessionizationJob(spark, job_config, run_date, params=params)
    job.hdfs = MemoryHdfs()
    captured = stub_job_io(job, _frames(spark))
    result = job.run(raise_on_failure=True)
    assert result.metrics["chunks_processed"] == 2
    assert result.metrics["sessions_written"] == 5
    assert [c[0] for c in captured.calls] == [Tables.FACT_WEB_SESSIONS, Tables.FACT_WEB_SESSIONS]
    (path, state), = job.hdfs.files.items()
    assert path.endswith("/build_web_sessions/backfill_20240114_20240115.json")
    assert sorted(state["done"]) == ["2024-01-14", "2024-01-15"]
    assert state["done"]["2024-01-14"]["sessions"] == 2

    resumed = ws.WebSessionizationJob(spark, job_config, run_date, params=dict(params, resume="true"))
    resumed.hdfs = job.hdfs
    captured = stub_job_io(resumed, _frames(spark))
    result = resumed.run()
    assert result.status == "SKIPPED"
    assert result.metrics["chunks_skipped"] == 2
    assert not captured.calls


def test_chunk_progress_rejects_other_chunk_size():
    hdfs = MemoryHdfs()
    progress = ws.ChunkProgress(hdfs, "/cp", datetime.date(2024, 1, 1), datetime.date(2024, 1, 31), 1)
    progress.mark_done(datetime.date(2024, 1, 1), 10)
    assert ws.ChunkProgress(hdfs, "/cp", datetime.date(2024, 1, 1), datetime.date(2024, 1, 31), 1).load().is_done(
        "2024-01-01")
    with pytest.raises(ConfigError):
        ws.ChunkProgress(hdfs, "/cp", datetime.date(2024, 1, 1), datetime.date(2024, 1, 31), 7).load()


def test_job_parameter_validation(spark, job_config, run_date):
    with pytest.raises(ConfigError):
        ws.WebSessionizationJob(spark, job_config, run_date, params={"mode": "hourly"}).mode
    with pytest.raises(ConfigError):
        ws.WebSessionizationJob(spark, job_config, run_date, params={"mode": "backfill"}).chunk_plan()
    job = ws.WebSessionizationJob(spark, job_config, run_date,
                                  params={"mode": "backfill", "start_date": "2024-01-01", "chunk_days": "40"})
    with pytest.raises(ConfigError):
        job.chunk_plan()
    job = ws.WebSessionizationJob(spark, job_config, run_date,
                                  params={"mode": "backfill", "start_date": "2024-01-01", "chunk_days": "7"})
    assert len(job.chunk_plan()) == 3


def test_hour_coverage_gap_warns_or_fails(spark, job_config, run_date):
    from store_analytics.common.exceptions import DataQualityError

    job = ws.WebSessionizationJob(spark, job_config, run_date)
    stub_job_io(job, _frames(spark))
    missing = job.check_hour_coverage()
    assert "07" not in missing and "12" in missing  # the sample day only has a few active hours
    assert job.metrics["missing_ingest_hours"] == len(missing)
    strict = ws.WebSessionizationJob(spark, job_config, run_date, params={"require_complete_day": "true"})
    stub_job_io(strict, _frames(spark))
    with pytest.raises(DataQualityError):
        strict.check_hour_coverage()
