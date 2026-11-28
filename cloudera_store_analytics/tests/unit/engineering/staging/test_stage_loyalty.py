"""Unit tests for engineering.staging.stage_loyalty."""
import pytest

from store_analytics.common.table_registry import Tables
from store_analytics.engineering.staging.stage_loyalty import (
    StageLoyaltyEventsJob,
    cleanse_loyalty_events,
    normalize_points_sign,
)

from sa_testkit import sample_rows
from sa_testkit.builders import raw_df
from sa_testkit.spark_helpers import assert_matches_table_schema, stub_job_io, table_df

pytestmark = pytest.mark.spark


def _raw(spark, rows=None):
    return raw_df(spark, "loyalty_events", rows if rows is not None else sample_rows.raw_loyalty_events_rows())


def _job(spark, job_config, run_date, raw=None, existing=None, **params):
    params.setdefault("write_rejects", "false")
    job = StageLoyaltyEventsJob(spark, job_config, run_date, params=params)
    captured = stub_job_io(job, {
        Tables.RAW_LOYALTY_EVENTS: raw if raw is not None else _raw(spark),
        Tables.STG_LOYALTY_EVENTS: existing if existing is not None else table_df(spark, Tables.STG_LOYALTY_EVENTS),
    })
    return job, captured


def test_cleanse_maps_codes_and_defaults_channel(spark):
    raw = dict(sample_rows.raw_loyalty_events_rows()[0])
    rows = [dict(raw, event_type="redeemed", channel=None, store_id="S0101", tier_before="gld"),
            dict(raw, event_type="ACCRUAL", channel=None, store_id="S0900")]
    out = cleanse_loyalty_events(_raw(spark, rows)).collect()
    assert out[0]["event_type"] == "REDEEM" and out[0]["channel"] == "STORE" and out[0]["tier_before"] == "GOLD"
    assert out[1]["event_type"] == "EARN" and out[1]["channel"] == "WEB"
    assert out[0]["event_dt"] == raw["ingest_dt"]


def test_points_sign_normalisation(spark):
    df = spark.createDataFrame([("REDEEM", 500), ("EXPIRE", -150), ("EARN", 20), ("ADJUST", -30)],
                               "event_type STRING, points BIGINT")
    out = normalize_points_sign(df).collect()
    assert [(r["points"], r["sign_corrected"]) for r in out] == [(-500, True), (-150, False), (20, False),
                                                                (-30, False)]


def test_job_stages_events_of_the_day(spark, job_config, run_date):
    job, captured = _job(spark, job_config, run_date)
    result = job.run(raise_on_failure=True)
    out = captured[Tables.STG_LOYALTY_EVENTS]
    assert_matches_table_schema(out, Tables.STG_LOYALTY_EVENTS)
    expected = dict((r["event_id"], r) for r in sample_rows.stg_loyalty_events_rows() if r["ingest_dt"] == "2024-01-15")
    got = dict((r["event_id"], r) for r in out.collect())
    assert sorted(got) == sorted(expected)
    for event_id, exp in expected.items():
        assert got[event_id]["points"] == exp["points"]
        assert got[event_id]["event_ts"] == exp["event_ts"]
        assert got[event_id]["event_dt"] == exp["event_dt"]
    assert result.metrics["points.EXPIRE"] == -150
    assert result.metrics["sign_corrected_events"] == 0


def test_rejects_and_sign_correction(spark, job_config, run_date):
    rows = [r for r in sample_rows.raw_loyalty_events_rows() if r["ingest_dt"] == "2024-01-15"]
    expire = [r for r in rows if r["event_type"] == "EXPIRE"][0]
    rows = [r for r in rows if r is not expire] + [dict(expire, points=150)]
    tier = dict(rows[0], event_id="b" * 32, event_type="TIER_CHANGE", points=0, tier_before="GOLD", tier_after="GOLD")
    huge = dict(rows[0], event_id="c" * 32, event_type="ADJUST", points=-2500000)
    job, captured = _job(spark, job_config, run_date, raw=_raw(spark, rows + [tier, huge]),
                         ignore_reject_threshold="true")
    metrics = job.run(raise_on_failure=True).metrics
    assert metrics["sign_corrected_events"] == 1
    assert metrics["points.EXPIRE"] == -150
    assert metrics["rejects.BAD_TIER_CHANGE"] == 1
    assert metrics["rejects.POINTS_OUT_OF_RANGE"] == 1
    assert captured[Tables.STG_LOYALTY_EVENTS].filter("event_id IN ('%s', '%s')" % ("b" * 32, "c" * 32)).count() == 0
