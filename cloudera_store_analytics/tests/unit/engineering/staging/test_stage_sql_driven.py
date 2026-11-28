"""Unit tests for engineering.staging.stage_sql_driven (SQL execution recorded, not run)."""
import datetime
import decimal

import pytest

from store_analytics.common.table_registry import Tables
from store_analytics.engineering.staging.stage_sql_driven import (
    StageInventorySnapshotJob,
    StagePriceHistoryJob,
    StageShipmentsJob,
    find_overlapping_ranges,
    store_completeness,
    store_price_deviations,
)

from sa_testkit import sample_rows
from sa_testkit.builders import dim_store_df, stg_inventory_snapshot_df, stg_price_history_df, stg_shipments_df
from sa_testkit.fakes import RecordingSqlRunner
from sa_testkit.spark_helpers import stub_job_io, table_df

pytestmark = pytest.mark.spark

PRICE_SQL = "staging/stg_price_history_load.hql"
INVENTORY_SQL = "staging/stg_inventory_snapshot_load.hql"
SHIPMENTS_SQL = "staging/stg_shipments_load.hql"


def _profile(spark, rows, schema):
    return spark.createDataFrame(rows, schema)


def _with_runner(job, spark, results):
    job.sql = RecordingSqlRunner(spark, job.config, results=results, render=True)
    return job.sql


# -- price history -------------------------------------------------------------------------
def test_price_history_runs_sql_with_hivevars_and_validates(spark, job_config, run_date):
    job = StagePriceHistoryJob(spark, job_config, run_date)
    profile = _profile(spark, [("LOADED", 2, "SKU0000118"), ("BAD_PRICE", 0, None)],
                       "reject_reason STRING, row_cnt BIGINT, sample_sku STRING")
    runner = _with_runner(job, spark, {PRICE_SQL: profile})
    captured = stub_job_io(job, {Tables.STG_PRICE_HISTORY: stg_price_history_df(spark)})
    result = job.run(raise_on_failure=True)
    runner.assert_ran(PRICE_SQL, business_dt="2024-01-15", ingest_dt="2024-01-15")
    metrics = result.metrics
    assert metrics["loaded_rows"] == 2 and metrics["rejected_rows"] == 0
    assert metrics["partition_rows"] == 2
    assert metrics["future_dated_rows"] == 2
    assert metrics["overlapping_ranges"] == 0
    assert captured.refreshed == [Tables.STG_PRICE_HISTORY]


def test_price_history_reject_threshold_and_overlaps(spark, job_config, run_date):
    job = StagePriceHistoryJob(spark, job_config, run_date)
    profile = _profile(spark, [("LOADED", 10, "SKU0000101"), ("BAD_STORE", 5, "SKU0000104")],
                       "reject_reason STRING, row_cnt BIGINT, sample_sku STRING")
    _with_runner(job, spark, {PRICE_SQL: profile})
    stub_job_io(job, {Tables.STG_PRICE_HISTORY: stg_price_history_df(spark)})
    failed = job.run()
    assert failed.status == "FAILED" and "BAD_STORE" in failed.error

    rows = [r for r in sample_rows.stg_price_history_rows() if r["ingest_dt"] == "2024-01-15"]
    rows.append(dict(rows[0], effective_start_date=datetime.date(2024, 1, 20), price=decimal.Decimal("55.00")))
    overlapping = StagePriceHistoryJob(spark, job_config, run_date)
    _with_runner(overlapping, spark, {PRICE_SQL: _profile(spark, [("LOADED", 3, "SKU0000118")],
                                                          "reject_reason STRING, row_cnt BIGINT, sample_sku STRING")})
    stub_job_io(overlapping, {Tables.STG_PRICE_HISTORY: table_df(spark, Tables.STG_PRICE_HISTORY, rows)})
    result = overlapping.run()
    assert result.status == "FAILED" and "overlapping" in result.error


def test_overlap_and_deviation_helpers(spark):
    prices = stg_price_history_df(spark)
    assert find_overlapping_ranges(prices).count() == 0
    deviations = store_price_deviations(prices, datetime.date(2024, 1, 15), max_deviation_pct=10)
    assert deviations.count() > 0
    assert set(r["store_id"] for r in deviations.collect()) == {"S0109"}
    assert store_price_deviations(prices, datetime.date(2024, 1, 15)).count() == 0


# -- inventory snapshot ----------------------------------------------------------------------
INVENTORY_PROFILE_SCHEMA = "reject_reason STRING, row_cnt BIGINT, location_cnt BIGINT, sample_location STRING"


def test_inventory_snapshot_complete(spark, job_config, run_date):
    job = StageInventorySnapshotJob(spark, job_config, run_date)
    profile = _profile(spark, [("LOADED", 840, 7, "S0101"), ("STALE_SNAPSHOT", 1, 1, "S0104")],
                       INVENTORY_PROFILE_SCHEMA)
    runner = _with_runner(job, spark, {INVENTORY_SQL: profile})
    stub_job_io(job, {Tables.STG_INVENTORY_SNAPSHOT: stg_inventory_snapshot_df(spark),
                      Tables.DIM_STORE: dim_store_df(spark)})
    result = job.run(raise_on_failure=True)
    runner.assert_ran(INVENTORY_SQL, snapshot_dt="2024-01-15")
    assert result.status == "SUCCESS"
    assert result.metrics["expected_stores"] == 7 and result.metrics["missing_stores"] == 0
    assert result.metrics["stale_snapshot_locations"] == 1
    assert result.metrics["rejects.STALE_SNAPSHOT"] == 1


def test_inventory_snapshot_missing_store_partial_or_failed(spark, job_config, run_date):
    rows = [r for r in sample_rows.stg_inventory_snapshot_rows() if r["store_id"] != "S0104"]
    profile = _profile(spark, [("LOADED", 72, 6, "S0101")], INVENTORY_PROFILE_SCHEMA)
    tables = {Tables.STG_INVENTORY_SNAPSHOT: table_df(spark, Tables.STG_INVENTORY_SNAPSHOT, rows),
              Tables.DIM_STORE: dim_store_df(spark)}
    job = StageInventorySnapshotJob(spark, job_config, run_date)
    _with_runner(job, spark, {INVENTORY_SQL: profile})
    stub_job_io(job, tables)
    result = job.run()
    assert result.status == "PARTIAL"
    assert result.metrics["missing_store_ids"] == "S0104"

    strict = StageInventorySnapshotJob(
        spark, job_config.with_overrides({"staging.inventory_snapshot.fail_on_missing_stores": True}), run_date)
    _with_runner(strict, spark, {INVENTORY_SQL: profile})
    stub_job_io(strict, tables)
    assert strict.run().status == "FAILED"


def test_store_completeness_helper(spark):
    snapshot = stg_inventory_snapshot_df(spark).filter("snapshot_dt = '2024-01-15' AND store_id <> 'S0112'")
    expected, reporting, missing, unknown = store_completeness(snapshot, dim_store_df(spark), "2023-09-01")
    assert (expected, reporting, missing, unknown) == (6, 6, [], [])


# -- shipments -------------------------------------------------------------------------------
SHIPMENT_PROFILE_SCHEMA = ("carrier_cd STRING, line_cnt BIGINT, received_cnt BIGINT, partial_cnt BIGINT, "
                           "in_transit_cnt BIGINT, delayed_cnt BIGINT, cancelled_cnt BIGINT, "
                           "avg_transit_days_received DOUBLE, oldest_open_transit_days INT, late_rate DOUBLE, "
                           "fill_rate DOUBLE")


def test_shipments_carrier_metrics_and_validation(spark, job_config, run_date):
    profile = _profile(spark, [
        ("CRR01", 2, 1, 0, 0, 0, 1, 2.0, None, 0.0, 0.4444),
        ("CRR02", 1, 0, 1, 0, 0, 0, 2.0, None, 0.0, 0.8),
        ("CRR03", 1, 0, 0, 0, 1, 0, None, 6, 1.0, None),
    ], SHIPMENT_PROFILE_SCHEMA)
    job = StageShipmentsJob(spark, job_config, run_date)
    runner = _with_runner(job, spark, {SHIPMENTS_SQL: profile})
    stub_job_io(job, {Tables.STG_SHIPMENTS: stg_shipments_df(spark)})
    result = job.run(raise_on_failure=True)
    runner.assert_ran(SHIPMENTS_SQL, business_dt="2024-01-15", ingest_dt="2024-01-15")
    metrics = result.metrics
    assert metrics["late_rate.CRR03"] == 1.0
    assert metrics["late_rate_breach_carriers"] == "CRR03"
    assert metrics["late_rate"] == round(1.0 / 3, 4)
    assert metrics["window_rows"] == 6
    assert metrics["open_late_lines"] == 1
    assert metrics["over_receipt_lines"] == 0


def test_shipments_negative_transit_fails(spark, job_config, run_date):
    rows = sample_rows.stg_shipments_rows()
    rows[0] = dict(rows[0], transit_days=-2)
    job = StageShipmentsJob(spark, job_config, run_date)
    _with_runner(job, spark, {SHIPMENTS_SQL: _profile(spark, [], SHIPMENT_PROFILE_SCHEMA)})
    stub_job_io(job, {Tables.STG_SHIPMENTS: table_df(spark, Tables.STG_SHIPMENTS, rows)})
    result = job.run()
    assert result.status == "FAILED" and "received before" in result.error
