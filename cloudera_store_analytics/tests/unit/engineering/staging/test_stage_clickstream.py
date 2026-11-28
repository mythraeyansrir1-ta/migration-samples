"""Unit tests for engineering.staging.stage_clickstream (Python UDFs run in local Spark)."""
import copy

import pytest

from store_analytics.common.table_registry import Tables
from store_analytics.engineering.staging.stage_clickstream import (
    StageClickstreamJob,
    dedupe_events,
    enrich_clickstream,
    normalize_click_events,
    parse_url_parts,
    scrub_properties,
)

from sa_testkit import sample_rows
from sa_testkit.builders import raw_df
from sa_testkit.spark_helpers import assert_matches_table_schema, stub_job_io, table_df

pytestmark = pytest.mark.spark


def _raw(spark, rows=None):
    return raw_df(spark, "clickstream", rows if rows is not None else sample_rows.raw_clickstream_events_rows())


def _job(spark, job_config, run_date, raw=None, existing=None, **params):
    params.setdefault("write_rejects", "false")
    job = StageClickstreamJob(spark, job_config, run_date, params=params)
    captured = stub_job_io(job, {
        Tables.RAW_CLICKSTREAM_EVENTS: raw if raw is not None else _raw(spark),
        Tables.STG_CLICKSTREAM_EVENTS: existing if existing is not None
        else table_df(spark, Tables.STG_CLICKSTREAM_EVENTS),
    })
    return job, captured


def test_parse_url_and_scrub_properties(spark):
    df = spark.createDataFrame([("https://www.synthmart.example/search?q=vitamin+d3&page=2",
                                 {"utm_source": "email", "Email": "ava.testerson@example.com"})],
                               "page_url STRING, properties MAP<STRING,STRING>")
    out = parse_url_parts(df, "page_url", "page").withColumn("props", scrub_properties("properties")).collect()[0]
    assert out["page_host"] == "www.synthmart.example"
    assert out["page_path"] == "/search"
    assert out["props"] == {"utm_source": "email"}


def test_normalize_derives_sku_and_search_term(spark):
    raw = sample_rows.raw_clickstream_events_rows()
    view = dict(raw[2], sku_id=None, event_type="productView")
    search = dict(raw[1], search_term=None, event_type="search")
    out = normalize_click_events(_raw(spark, [view, search])).collect()
    assert out[0]["sku_id"] == "SKU0000124" and out[0]["event_type"] == "product_view"
    assert out[1]["search_term"] == "wireless earbuds"
    assert out[0]["event_dt"] == "2024-01-14"


def test_enrich_overrides_first_party_app_and_flags_bots(spark):
    events = normalize_click_events(_raw(spark))
    out = dict((r["event_id"], r) for r in enrich_clickstream(events).collect())
    expected = dict((e["event_id"], e) for e in sample_rows.stg_clickstream_events_rows())
    for event_id, exp in expected.items():
        row = out[event_id]
        assert row["page_type"] == exp["page_type"]
        assert row["device_type"] == exp["device_type"]
        assert row["is_bot"] == exp["is_bot"], event_id
    app = [r for r in out.values() if r["anonymous_id"] == "anon-5e7f9a0b2c4d"][0]
    assert app["browser"] == "SynthMartApp"


def test_rate_based_bot_detection(spark):
    events = normalize_click_events(_raw(spark))
    flagged = enrich_clickstream(events, bot_events_per_minute=1).filter("bot_reason = 'EVENT_RATE'")
    assert flagged.select("anonymous_id").distinct().count() >= 1


def test_dedupe_events_removes_repeats_and_retries(spark):
    raw = sample_rows.raw_clickstream_events_rows()[:3]
    repeat = dict(raw[0], ingest_hour="21")
    retry = dict(raw[1], event_id="f" * 32)
    events = normalize_click_events(_raw(spark, raw + [repeat, retry]))
    deduped = dedupe_events(events)
    assert deduped.count() == 3
    assert "f" * 32 not in [r["event_id"] for r in deduped.collect()]


def test_hourly_run_merges_with_earlier_hours(spark, job_config, run_date):
    staged = [e for e in sample_rows.stg_clickstream_events_rows()
              if e["event_dt"] == "2024-01-15" and e["ingest_hour"] < "07"]
    job, captured = _job(spark, job_config, run_date, existing=table_df(spark, Tables.STG_CLICKSTREAM_EVENTS, staged),
                         hour="7")
    result = job.run(raise_on_failure=True)
    out = captured[Tables.STG_CLICKSTREAM_EVENTS]
    assert_matches_table_schema(out, Tables.STG_CLICKSTREAM_EVENTS)
    assert result.metrics["source_rows"] == 7
    assert result.metrics["written_rows"] == 7
    assert result.metrics["merged_existing_rows"] == len(staged)
    assert out.count() == 7 + len(staged)
    assert out.filter("is_bot").select("anonymous_id").distinct().collect()[0][0] == "anon-deadbeef0042"
    assert job.reject_path().endswith("/stage/stage_clickstream/ingest_hour=07")


def test_hourly_rerun_replaces_rows_of_the_same_hour(spark, job_config, run_date):
    staged = [e for e in sample_rows.stg_clickstream_events_rows() if e["ingest_hour"] == "07"]
    stale = copy.deepcopy(staged[0])
    stale["event_id"] = "0" * 32       # dropped from the re-delivered file
    job, captured = _job(spark, job_config, run_date,
                         existing=table_df(spark, Tables.STG_CLICKSTREAM_EVENTS, staged + [stale]), hour="07")
    result = job.run(raise_on_failure=True)
    assert result.metrics.get("merged_existing_rows", 0) == 0
    assert "0" * 32 not in [r["event_id"] for r in captured[Tables.STG_CLICKSTREAM_EVENTS].collect()]


def test_daily_catch_up_and_rejects(spark, job_config, run_date):
    raw = [e for e in sample_rows.raw_clickstream_events_rows() if e["ingest_dt"] == "2024-01-15"]
    bad = dict(raw[0], event_id="not-an-id")
    purchase = dict(raw[0], event_id="a" * 32, event_type="purchase", order_id=None, event_ts=raw[0]["event_ts"])
    job, captured = _job(spark, job_config, run_date, raw=_raw(spark, raw + [bad, purchase]),
                         ignore_reject_threshold="true")
    metrics = job.run(raise_on_failure=True).metrics
    assert metrics["rejects.BAD_EVENT_ID"] == 1
    assert metrics["rejects.PURCHASE_WITHOUT_ORDER"] == 1
    assert metrics["written_rows"] == len(raw)
    assert metrics["bot_events.USER_AGENT"] == 3
