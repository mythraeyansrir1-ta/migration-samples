"""Unit tests for engineering.core.fact_inventory_builder."""
import datetime
from decimal import Decimal

import pytest

from store_analytics.common.exceptions import DataQualityError
from store_analytics.common.table_registry import Tables

from sa_testkit import builders, sample_rows
from sa_testkit.spark_helpers import assert_rows_equal, create_df, rows_as_dicts, stub_job_io

F = pytest.importorskip("pyspark.sql.functions")
fib = pytest.importorskip("store_analytics.engineering.core.fact_inventory_builder")

pytestmark = pytest.mark.spark

D = Decimal
SNAP_SCHEMA = ("store_id STRING, sku_id STRING, on_hand_qty INT, on_order_qty INT, in_transit_qty INT, "
               "reserved_qty INT, safety_stock_qty INT, snapshot_ts TIMESTAMP, location_type STRING, "
               "load_ts TIMESTAMP, snapshot_dt STRING")
SALES_SCHEMA = "store_id STRING, sku_id STRING, qty INT, sale_dt STRING"


def _snap(store, sku, on_hand, reserved=0, safety=5, location="STORE", load_hour=2, snapshot_dt="2024-01-15"):
    return {"store_id": store, "sku_id": sku, "on_hand_qty": on_hand, "on_order_qty": 0, "in_transit_qty": 0,
            "reserved_qty": reserved, "safety_stock_qty": safety,
            "snapshot_ts": datetime.datetime(2024, 1, 15, 4, 0), "location_type": location,
            "load_ts": datetime.datetime(2024, 1, 16, load_hour, 10), "snapshot_dt": snapshot_dt}


def test_clean_snapshot_drops_dc_rows_and_clamps_negatives(spark):
    rows = [_snap("S0101", "SKU0000101", 10), _snap("S0101", "SKU0000101", 12, load_hour=5),
            _snap("DC01", "SKU0000101", 9000, location="DC"), _snap("S0102", "SKU0000104", -3, reserved=None)]
    cleaned = rows_as_dicts(fib.clean_snapshot(create_df(spark, rows, SNAP_SCHEMA)), order_by="store_id")
    assert [(r["store_id"], r["on_hand_qty"], r["reserved_qty"], r["negative_qty_flag"]) for r in cleaned] == \
        [("S0101", 12, 0, False), ("S0102", 0, 0, True)]


def test_compute_available_on_stage_rows(spark):
    available = rows_as_dicts(fib.compute_available(builders.stg_inventory_snapshot_df(spark)).where(
        "snapshot_dt = '2024-01-15' AND store_id = 'S0900' AND sku_id = 'SKU0000112'"))[0]
    assert available["available_qty"] == available["on_hand_qty"] - 6
    frame = create_df(spark, [_snap("S0101", "SKU1", 2, reserved=5)], SNAP_SCHEMA)
    assert rows_as_dicts(fib.compute_available(frame))[0]["available_qty"] == 0


def test_trailing_daily_units_window_and_returns(spark):
    sales = create_df(spark, [
        {"store_id": "S0101", "sku_id": "SKU1", "qty": 20, "sale_dt": "2023-12-18"},   # first day of the window
        {"store_id": "S0101", "sku_id": "SKU1", "qty": 8, "sale_dt": "2024-01-14"},
        {"store_id": "S0101", "sku_id": "SKU1", "qty": -3, "sale_dt": "2024-01-14"},   # return: not demand
        {"store_id": "S0101", "sku_id": "SKU1", "qty": 50, "sale_dt": "2024-01-15"},   # snapshot day: excluded
        {"store_id": "S0101", "sku_id": "SKU1", "qty": 50, "sale_dt": "2023-12-17"},   # before the window
    ], SALES_SCHEMA)
    row = rows_as_dicts(fib.trailing_daily_units(sales, "2024-01-15"))[0]
    assert row["units_in_window"] == 28
    assert row["avg_daily_units_28d"] == D("1.0000")
    assert row["last_sale_dt"] == "2024-01-14"
    assert rows_as_dicts(fib.trailing_daily_units(sales, "2024-01-15", days=7))[0]["avg_daily_units_28d"] == \
        D("1.1429")


def test_days_of_supply_and_flags(spark):
    schema = "available_qty INT, avg_daily_units_28d DECIMAL(12,4), safety_stock_qty INT"
    rows = [{"available_qty": 30, "avg_daily_units_28d": D("2.2500"), "safety_stock_qty": 10},
            {"available_qty": 5000, "avg_daily_units_28d": D("0.0357"), "safety_stock_qty": 1},
            {"available_qty": 0, "avg_daily_units_28d": D("1.0000"), "safety_stock_qty": 2},
            {"available_qty": 4, "avg_daily_units_28d": D("0.0000"), "safety_stock_qty": None}]
    result = rows_as_dicts(fib.flag_stock_status(fib.compute_days_of_supply(create_df(spark, rows, schema))))
    assert [r["days_of_supply"] for r in result] == [D("13.33"), D("999.99"), D("0.00"), None]
    assert [(r["is_stockout"], r["is_below_safety"]) for r in result] == \
        [(False, False), (False, False), (True, True), (False, False)]


def test_inventory_valuation_uses_current_cost(spark):
    frame = create_df(spark, [{"sku_id": "SKU0000124", "on_hand_qty": 3}, {"sku_id": "SKU0009999", "on_hand_qty": 1}],
                      "sku_id STRING, on_hand_qty INT")
    valued = rows_as_dicts(fib.inventory_valuation(frame, builders.dim_product_df(spark)), order_by="sku_id")
    assert [r["inventory_value_cost"] for r in valued] == [D("102.00"), None]


def test_build_inventory_fact_on_sample_snapshot(spark):
    fact = fib.build_inventory_fact(builders.stg_inventory_snapshot_df(spark), builders.fact_sales_line_df(spark),
                                    builders.dim_store_df(spark), builders.dim_product_df(spark), "2024-01-15")
    assert fact.count() == 7 * 12
    stockout = rows_as_dicts(fact.where("store_id = 'S0103' AND sku_id = 'SKU0000132'"))[0]
    assert (stockout["available_qty"], stockout["is_stockout"], stockout["store_sk"], stockout["product_sk"]) == \
        (0, True, 3, 10)
    # 2 units sold at S0103 on 2024-01-14 -> 2 / 28 per day
    assert stockout["avg_daily_units_28d"] == D("0.0714")
    apples = rows_as_dicts(fact.where("store_id = 'S0101' AND sku_id = 'SKU0000101'"))[0]
    assert apples["avg_daily_units_28d"] == D("0.0714")
    assert apples["days_of_supply"] == min((D(apples["available_qty"]) / D("0.0714")).quantize(D("0.01")),
                                           D("999.99"))
    assert apples["inventory_value_cost"] == (D("2.65") * apples["on_hand_qty"]).quantize(D("0.01"))
    no_demand = rows_as_dicts(fact.where("store_id = 'S0104' AND sku_id = 'SKU0000116'"))[0]
    assert no_demand["avg_daily_units_28d"] == D("0.0000") and no_demand["days_of_supply"] is None


def test_missing_stores_and_swings(spark):
    snapshot = builders.stg_inventory_snapshot_df(spark).where("store_id <> 'S0104'")
    missing = rows_as_dicts(fib.missing_stores(snapshot, builders.dim_store_df(spark), "2024-01-15"))
    assert missing == [{"store_id": "S0104"}]
    current = create_df(spark, [{"store_id": "S0101", "sku_id": "A", "on_hand_qty": 400},
                                {"store_id": "S0101", "sku_id": "B", "on_hand_qty": 30}],
                        "store_id STRING, sku_id STRING, on_hand_qty INT")
    previous = create_df(spark, [{"store_id": "S0101", "sku_id": "A", "on_hand_qty": 100},
                                 {"store_id": "S0101", "sku_id": "B", "on_hand_qty": 5}],
                         "store_id STRING, sku_id STRING, on_hand_qty INT")
    swings = rows_as_dicts(fib.day_over_day_swings(current, previous))
    assert [(s["sku_id"], s["delta_units"]) for s in swings] == [("A", 300)]


def _frames(spark, snapshot_rows=None):
    frames = builders.frames_for(spark, fib.FactInventoryBuildJob.input_tables,
                                 stg_inventory_snapshot=snapshot_rows)
    return frames


def test_job_writes_partition_and_kpis(spark, job_config, run_date):
    job = fib.FactInventoryBuildJob(spark, job_config, run_date)
    captured = stub_job_io(job, _frames(spark))
    result = job.run(raise_on_failure=True)
    assert result.status == "SUCCESS"
    written = captured[Tables.FACT_INVENTORY_DAILY]
    from store_analytics.common.schema_registry import column_names
    assert written.columns == column_names(Tables.FACT_INVENTORY_DAILY, include_partitions=True)
    assert rows_as_dicts(written.select("snapshot_dt").distinct()) == [{"snapshot_dt": "2024-01-15"}]
    assert result.metrics["positions"] == 84
    assert result.metrics["stockouts"] == 1
    assert result.metrics["missing_stores"] == 0
    # on hand only moved by the units sold on 2024-01-14
    assert result.metrics["large_swings"] == 0
    assert captured.calls == [(Tables.FACT_INVENTORY_DAILY, "overwrite", ("snapshot_dt",))]


def test_job_fails_when_too_many_stores_are_missing(spark, job_config, run_date):
    rows = [r for r in sample_rows.stg_inventory_snapshot_rows() if r["store_id"] in ("S0101", "S0102")]
    job = fib.FactInventoryBuildJob(spark, job_config, run_date)
    captured = stub_job_io(job, _frames(spark, rows))
    with pytest.raises(DataQualityError) as err:
        job.run(raise_on_failure=True)
    assert err.value.rule_id == "FID_STORE_COMPLETENESS"
    assert Tables.FACT_INVENTORY_DAILY not in captured
    lenient = fib.FactInventoryBuildJob(spark, job_config, run_date, params={"max_missing_store_pct": "100"})
    captured = stub_job_io(lenient, _frames(spark, rows))
    assert lenient.run(raise_on_failure=True).metrics["positions"] == 24


def test_job_without_snapshot_fails_precheck(spark, job_config, run_date):
    rows = [r for r in sample_rows.stg_inventory_snapshot_rows() if r["snapshot_dt"] == "2024-01-14"]
    job = fib.FactInventoryBuildJob(spark, job_config, run_date)
    stub_job_io(job, _frames(spark, rows))
    result = job.run()
    assert result.status == "FAILED"
    assert "no rows" in result.error
