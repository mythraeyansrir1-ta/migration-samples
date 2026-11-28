"""Unit tests for engineering.core.fact_loyalty_ledger_builder."""
import datetime

import pytest

from store_analytics.common.exceptions import ConfigError, DataQualityError
from store_analytics.common.table_registry import Tables

from sa_testkit import builders, sample_rows
from sa_testkit.spark_helpers import assert_rows_equal, create_df, rows_as_dicts, stub_job_io, table_df

F = pytest.importorskip("pyspark.sql.functions")
fll = pytest.importorskip("store_analytics.engineering.core.fact_loyalty_ledger_builder")

pytestmark = pytest.mark.spark

dt = datetime.datetime
MEMBERS = ("L000100200", "L000100217", "L000100234", "L000100251", "L000100336", "L000100404", "L000100540",
           "L000100608", "L000100710")


def _opening_rows():
    """Ledger state before 2024-01-14: one row per member carrying the opening balance."""
    return [{"event_id": "OPEN%s" % m, "loyalty_id": m, "event_type": "ADJUST", "points": 0,
             "running_points_balance": sample_rows.opening_points_balance(m), "event_ts": dt(2024, 1, 13, 12, 0, 0),
             "event_dt": "2024-01-13", "customer_sk": 1} for m in MEMBERS]


def _frames(spark, ledger_rows=None, stage_rows=None):
    frames = builders.frames_for(spark, (Tables.STG_LOYALTY_EVENTS, Tables.DIM_CUSTOMER, Tables.DIM_STORE),
                                 stg_loyalty_events=stage_rows)
    frames[Tables.FACT_LOYALTY_LEDGER] = table_df(spark, Tables.FACT_LOYALTY_LEDGER,
                                                  _opening_rows() if ledger_rows is None else ledger_rows)
    return frames


EVENT_SCHEMA = "event_id STRING, loyalty_id STRING, event_type STRING, points BIGINT, event_ts TIMESTAMP"


def test_prepare_events_dedupes_and_normalises(spark):
    first = sample_rows.stg_loyalty_events_rows()[0]
    resent = dict(first, event_type=" earn ", tier_after=None, load_ts=first["load_ts"] + datetime.timedelta(hours=1))
    prepared = rows_as_dicts(fll.prepare_events(builders.stg_loyalty_events_df(spark, [first, resent])))
    assert len(prepared) == 1
    assert prepared[0]["event_type"] == "EARN"
    assert prepared[0]["tier_after"] == prepared[0]["tier_before"]


def test_sign_violations(spark):
    rows = [{"event_id": str(i), "loyalty_id": "L1", "event_type": t, "points": p, "event_ts": dt(2024, 1, 15, 8, i)}
            for i, (t, p) in enumerate([("EARN", 10), ("EARN", -5), ("REDEEM", 300), ("EXPIRE", -10),
                                        ("TIER_CHANGE", 50), ("ADJUST", -40), ("BONUS", 5)])]
    violations = rows_as_dicts(fll.sign_violations(create_df(spark, rows, EVENT_SCHEMA)), order_by="event_id")
    assert [(v["event_id"], v["violation_cd"]) for v in violations] == [
        ("1", "NEGATIVE_EARN"), ("2", "POSITIVE_REDEEM"), ("4", "POINTS_ON_TIER_CHANGE"), ("6", "UNKNOWN_EVENT_TYPE")]


def test_prior_balances_take_last_row_before_range(spark):
    schema = "event_id STRING, loyalty_id STRING, running_points_balance BIGINT, event_ts TIMESTAMP, event_dt STRING"
    rows = [
        {"event_id": "a", "loyalty_id": "L1", "running_points_balance": 100, "event_ts": dt(2024, 1, 10, 9), "event_dt": "2024-01-10"},
        {"event_id": "b", "loyalty_id": "L1", "running_points_balance": 140, "event_ts": dt(2024, 1, 12, 9), "event_dt": "2024-01-12"},
        {"event_id": "c", "loyalty_id": "L1", "running_points_balance": 999, "event_ts": dt(2024, 1, 14, 9), "event_dt": "2024-01-14"},
        {"event_id": "d", "loyalty_id": "L2", "running_points_balance": 50, "event_ts": dt(2021, 1, 1, 9), "event_dt": "2021-01-01"},
    ]
    prior = rows_as_dicts(fll.prior_balances(create_df(spark, rows, schema), "2024-01-14"), order_by="loyalty_id")
    assert [(r["loyalty_id"], r["opening_balance"]) for r in prior] == [("L1", 140)]


def test_compute_running_balance(spark):
    events = create_df(spark, [
        {"event_id": "e2", "loyalty_id": "L1", "event_type": "REDEEM", "points": -500, "event_ts": dt(2024, 1, 15, 9)},
        {"event_id": "e1", "loyalty_id": "L1", "event_type": "EARN", "points": 30, "event_ts": dt(2024, 1, 15, 9)},
        {"event_id": "e3", "loyalty_id": "L9", "event_type": "EARN", "points": 12, "event_ts": dt(2024, 1, 15, 10)},
    ], EVENT_SCHEMA)
    prior = create_df(spark, [{"loyalty_id": "L1", "opening_balance": 1000}], "loyalty_id STRING, opening_balance BIGINT")
    result = rows_as_dicts(fll.compute_running_balance(events, prior), order_by="event_id")
    assert [(r["event_id"], r["running_points_balance"]) for r in result] == [("e1", 1030), ("e2", 530), ("e3", 12)]
    no_prior = rows_as_dicts(fll.compute_running_balance(events), order_by="event_id")
    assert [r["running_points_balance"] for r in no_prior] == [30, -470, 12]
    assert fll.negative_balances(fll.compute_running_balance(events)).count() == 1


def test_tier_movements(spark):
    frame = create_df(spark, [{"tier_before": "SILVER", "tier_after": "GOLD"}, {"tier_before": "GOLD",
                                                                                 "tier_after": "BASIC"},
                              {"tier_before": "GOLD", "tier_after": "GOLD"}], "tier_before STRING, tier_after STRING")
    assert sorted(r["direction"] for r in rows_as_dicts(fll.tier_movements(frame))) == ["DOWNGRADE", "UPGRADE"]


def test_job_full_range_matches_canonical_ledger(spark, job_config, run_date):
    job = fll.FactLoyaltyLedgerBuildJob(spark, job_config, run_date, params={"start_date": "2024-01-14"})
    captured = stub_job_io(job, _frames(spark))
    result = job.run(raise_on_failure=True)
    assert result.status == "SUCCESS"
    written = captured[Tables.FACT_LOYALTY_LEDGER]
    from store_analytics.common.schema_registry import column_names
    assert written.columns == column_names(Tables.FACT_LOYALTY_LEDGER, include_partitions=True)
    assert_rows_equal(written, sample_rows.fact_loyalty_ledger_rows(), order_by="event_id",
                      ignore_columns=("load_ts",))
    assert result.metrics["ledger_dates"] == "2024-01-14..2024-01-15"
    assert result.metrics["negative_balance_rows"] == 0
    assert result.metrics["sign_violations"] == 0


def test_job_daily_run_continues_from_previous_partition(spark, job_config, run_date):
    canonical = sample_rows.fact_loyalty_ledger_rows()
    history = _opening_rows() + [r for r in canonical if r["event_dt"] == "2024-01-14"]
    job = fll.FactLoyaltyLedgerBuildJob(spark, job_config, run_date)
    captured = stub_job_io(job, _frames(spark, ledger_rows=history))
    result = job.run(raise_on_failure=True)
    assert result.metrics["ledger_dates"] == "2024-01-15..2024-01-15"
    assert_rows_equal(captured[Tables.FACT_LOYALTY_LEDGER], [r for r in canonical if r["event_dt"] == "2024-01-15"],
                      order_by="event_id", ignore_columns=("load_ts",))


def test_job_rebuilds_from_late_event_date(spark, job_config, run_date):
    stage = sample_rows.stg_loyalty_events_rows()
    late = dict(stage[0], event_id="f" * 32, ingest_dt="2024-01-15", points=5)
    job = fll.FactLoyaltyLedgerBuildJob(spark, job_config, run_date)
    captured = stub_job_io(job, _frames(spark, stage_rows=stage + [late]))
    result = job.run(raise_on_failure=True)
    assert result.metrics["ledger_dates"] == "2024-01-14..2024-01-15"
    days = sorted(r["event_dt"] for r in rows_as_dicts(captured[Tables.FACT_LOYALTY_LEDGER].select("event_dt").distinct()))
    assert days == ["2024-01-14", "2024-01-15"]


def test_job_negative_balance_handling(spark, job_config, run_date):
    empty_history = []
    job = fll.FactLoyaltyLedgerBuildJob(spark, job_config, run_date, params={"start_date": "2024-01-14"})
    captured = stub_job_io(job, _frames(spark, ledger_rows=empty_history))
    result = job.run(raise_on_failure=True)
    assert result.metrics["negative_balance_rows"] > 0  # REDEEM/EXPIRE without the opening balances
    assert Tables.FACT_LOYALTY_LEDGER in captured

    strict = fll.FactLoyaltyLedgerBuildJob(spark, job_config, run_date,
                                           params={"start_date": "2024-01-14", "strict_balance": "true"})
    captured = stub_job_io(strict, _frames(spark, ledger_rows=empty_history))
    with pytest.raises(DataQualityError) as err:
        strict.run(raise_on_failure=True)
    assert err.value.rule_id == "FLL_NEGATIVE_BALANCE"
    assert Tables.FACT_LOYALTY_LEDGER not in captured


def test_job_parameters(spark, job_config, run_date):
    with pytest.raises(ConfigError):
        fll.FactLoyaltyLedgerBuildJob(spark, job_config, run_date, params={"balance_lookback_days": "0"})
    job = fll.FactLoyaltyLedgerBuildJob(spark, job_config, run_date, params={"start_date": "2024-02-01"})
    with pytest.raises(ConfigError):
        job.start_date()
    assert fll.FactLoyaltyLedgerBuildJob.describe()["pipeline"] == "customer_360"
