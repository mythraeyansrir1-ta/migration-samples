"""Tests for store_analytics.analytics.replenishment_analysis."""
import datetime
import json
import math
from decimal import Decimal

import pytest

from store_analytics.analytics import replenishment_analysis as ra
from store_analytics.common.constants import STATUS_SKIPPED, STATUS_SUCCESS
from store_analytics.common.table_registry import Tables

from sa_testkit.builders import dim_supplier_df, fact_sales_line_df, stg_shipments_df, v_product_current_df
from sa_testkit.spark_helpers import create_df, rows_as_dicts, stub_job_io, table_df

RUN_DATE = datetime.date(2024, 1, 15)


# -- formulas -------------------------------------------------------------------------------
def test_z_for_service_level_table_and_interpolation():
    assert ra.z_for_service_level(0.95) == 1.6449
    assert ra.z_for_service_level(0.96) == pytest.approx(1.6449 + (1.96 - 1.6449) * 0.4)
    assert 0 < ra.z_for_service_level(0.7) < 0.8416
    with pytest.raises(ValueError):
        ra.z_for_service_level(1.0)
    with pytest.raises(ValueError):
        ra.z_for_service_level(None)


def test_safety_stock():
    assert ra.safety_stock(2.0, 9, 0.95) == pytest.approx(1.6449 * math.sqrt(9 * 4.0))
    with_lt_var = ra.safety_stock(2.0, 9, 0.95, avg_daily_demand=10, lead_time_std_days=1.5)
    assert with_lt_var == pytest.approx(1.6449 * math.sqrt(9 * 4.0 + 100 * 2.25))
    assert ra.safety_stock(None, 9) == 0.0
    # missing lead time falls back to 7 days
    assert ra.safety_stock(1.0, None) == pytest.approx(1.6449 * math.sqrt(7))


def test_reorder_point_and_order_up_to():
    assert ra.reorder_point(2.5, 4, 3.2) == 14
    assert ra.reorder_point(2.0, 5, 0) == 10          # exact values are not rounded up
    assert ra.reorder_point(None, 5) is None
    assert ra.reorder_point(1.0, 0) == 7
    assert ra.order_up_to_level(2.0, 5, 7, 4) == 28
    assert ra.order_up_to_level(-1, 5) is None


def test_economic_order_qty():
    assert ra.economic_order_qty(1200, 45.0, 0.22, 10.0) == int(round(math.sqrt(2 * 1200 * 45 / 2.2)))
    assert ra.economic_order_qty(0, 45, 0.22, 10) is None
    assert ra.economic_order_qty(1200, 45, 0.22, None) is None


def test_recommended_order_qty():
    assert ra.recommended_order_qty(10, 12, 30) == 20
    assert ra.recommended_order_qty(13, 12, 30) == 0
    assert ra.recommended_order_qty(10, 12, 30, min_order_qty=24) == 24
    assert ra.recommended_order_qty(5, 12, 30, min_order_qty=24) == 25
    assert ra.recommended_order_qty(5, None, 30) == 0


def test_column_versions_match_python(spark):
    rows = [{"d": 2.5, "lt": 4, "ss": 3.2, "pos": 10.0, "moq": 24},
            {"d": 2.0, "lt": None, "ss": None, "pos": 100.0, "moq": None},
            {"d": None, "lt": 5, "ss": 1.0, "pos": 0.0, "moq": 6}]
    df = create_df(spark, rows, "d DOUBLE, lt INT, ss DOUBLE, pos DOUBLE, moq INT")
    out = (df.withColumn("rop", ra.reorder_point_col("d", "lt", "ss"))
             .withColumn("out", ra.order_up_to_col("d", "lt", "ss", 7))
             .withColumn("qty", ra.recommended_order_qty_col("pos", "rop", "out", "moq")))
    got = rows_as_dicts(out)
    for row, src in zip(got, rows):
        assert row["rop"] == ra.reorder_point(src["d"], src["lt"], src["ss"])
        assert row["out"] == ra.order_up_to_level(src["d"], src["lt"], 7, src["ss"])
        assert row["qty"] == ra.recommended_order_qty(src["pos"], row["rop"], row["out"], src["moq"])


# -- supplier performance -------------------------------------------------------------------
def test_supplier_performance_on_sample_shipments(spark):
    perf = dict((r["supplier_id"], r) for r in rows_as_dicts(ra.supplier_performance(stg_shipments_df(spark),
                                                                                       RUN_DATE, days=90)))
    assert perf["SUP10010"]["avg_fill_rate_90d"] == pytest.approx(0.8)   # 96 of 120 received (PARTIAL)
    assert perf["SUP10010"]["late_shipment_rate_90d"] == 0.0
    assert perf["SUP10016"]["late_shipment_rate_90d"] == 1.0             # DELAYED, still open
    assert perf["SUP10016"]["avg_fill_rate_90d"] is None
    assert perf["SUP10016"]["open_shipment_count"] == 1
    # cancelled shipments count neither for fill nor for lateness
    assert perf["SUP10018"]["cancelled_count_90d"] == 1
    assert perf["SUP10018"]["late_shipment_rate_90d"] is None
    assert perf["SUP10014"]["avg_transit_days_90d"] == 2.0
    assert perf["SUP10014"]["window_days"] == 90


def test_supplier_performance_window_and_late_recompute(spark):
    rows = [{"shipment_id": "SHP000000001", "supplier_id": "SUP20001", "shipped_qty": 10, "received_qty": 10,
             "ship_ts": datetime.datetime(2024, 1, 2, 8, 0), "expected_arrival_date": datetime.date(2024, 1, 4),
             "received_ts": datetime.datetime(2024, 1, 6, 9, 0), "shipment_status": "RECEIVED", "is_late": None,
             "ship_dt": "2024-01-02"},
            {"shipment_id": "SHP000000002", "supplier_id": "SUP20001", "shipped_qty": 10, "received_qty": 10,
             "ship_ts": datetime.datetime(2023, 9, 1, 8, 0), "expected_arrival_date": datetime.date(2023, 9, 3),
             "received_ts": datetime.datetime(2023, 9, 3, 9, 0), "shipment_status": "RECEIVED", "is_late": False,
             "ship_dt": "2023-09-01"}]
    perf = rows_as_dicts(ra.supplier_performance(table_df(spark, Tables.STG_SHIPMENTS, rows), RUN_DATE, days=30))
    assert len(perf) == 1
    assert perf[0]["shipment_count_90d"] == 1
    assert perf[0]["late_shipment_rate_90d"] == 1.0
    assert perf[0]["avg_transit_days_90d"] == 4.0


# -- ABC / XYZ ------------------------------------------------------------------------------
def test_classify_abc_xyz(spark):
    rows = [{"store_id": "S0101", "sku_id": "SKU%07d" % i, "value": v, "cv": cv}
            for i, (v, cv) in enumerate([(700.0, 0.2), (100.0, 0.6), (100.0, 1.4), (60.0, None), (40.0, 0.5),
                                         (0.0, 0.1), (None, 0.1)], start=1)]
    df = create_df(spark, rows, "store_id STRING, sku_id STRING, value DOUBLE, cv DOUBLE")
    out = dict((r["sku_id"], r) for r in rows_as_dicts(ra.classify_abc_xyz(df, "value", "cv")))
    assert out["SKU0000001"]["abc_class"] == "A"            # nothing ranked above
    assert out["SKU0000002"]["abc_class"] == "A"            # 70 % above it
    assert out["SKU0000002"]["cumulative_value_share"] == pytest.approx(0.8)
    assert out["SKU0000003"]["abc_class"] == "A"            # exactly 80 % above it
    assert out["SKU0000004"]["abc_class"] == "B"            # 90 %
    assert out["SKU0000005"]["abc_class"] == "C"            # 96 %
    assert out["SKU0000006"]["abc_class"] == "C"
    assert out["SKU0000007"]["abc_class"] == "C"
    assert [out["SKU000000%d" % i]["xyz_class"] for i in range(1, 6)] == ["X", "Y", "Z", "Z", "X"]
    assert out["SKU0000001"]["abc_xyz"] == "AX"


def test_classify_abc_xyz_partitioned(spark):
    rows = [{"store_id": s, "sku_id": k, "value": v, "cv": 0.1}
            for s, k, v in (("S0101", "A", 90.0), ("S0101", "B", 10.0), ("S0102", "A", 1.0), ("S0102", "B", 99.0))]
    df = create_df(spark, rows, "store_id STRING, sku_id STRING, value DOUBLE, cv DOUBLE")
    out = rows_as_dicts(ra.classify_abc_xyz(df, "value", "cv", partition_cols=["store_id"]),
                        order_by=["store_id", "sku_id"])
    # a dominant SKU is always A, whatever its share
    assert [r["abc_class"] for r in out] == ["A", "B", "C", "A"]
    matrix = rows_as_dicts(ra.abc_xyz_matrix(ra.classify_abc_xyz(df, "value", "cv"), value_col="value"))
    assert sum(r["positions"] for r in matrix) == 4


# -- scorecard and job ----------------------------------------------------------------------
def _health_rows():
    base = {"snapshot_dt": "2024-01-15", "xyz_class": "X", "days_of_supply": Decimal("2.00"),
            "projected_stockout_date": datetime.date(2024, 1, 17), "reorder_point": 30}
    rows = [
        dict(base, store_id="S0101", sku_id="SKU0000124", category_cd="C4010", abc_class="A", on_hand_qty=3,
             available_qty=3, forecast_units_next_4w=56.0, stockout_risk_band="CRITICAL", recommended_order_qty=40,
             supplier_id="SUP10014", supplier_lead_time_days=11),
        dict(base, store_id="S0102", sku_id="SKU0000112", category_cd="C1050", abc_class="B", on_hand_qty=60,
             available_qty=60, forecast_units_next_4w=500.0, stockout_risk_band="HIGH", recommended_order_qty=0,
             supplier_id="SUP10010", supplier_lead_time_days=3),
        dict(base, store_id="S0103", sku_id="SKU0000132", category_cd="C6010", abc_class="C", on_hand_qty=0,
             available_qty=0, forecast_units_next_4w=None, stockout_risk_band="CRITICAL", recommended_order_qty=96,
             supplier_id="SUP10016", supplier_lead_time_days=3),
    ]
    return rows


def test_supplier_scorecard_status(spark):
    perf = ra.supplier_performance(stg_shipments_df(spark), RUN_DATE)
    health = table_df(spark, Tables.MART_INVENTORY_HEALTH, _health_rows())
    card = dict((r["supplier_id"], r) for r in rows_as_dicts(
        ra.supplier_scorecard(perf, dim_supplier_df(spark), health, {"min_shipments": 1})))
    assert card["SUP10010"]["scorecard_status"] == "RED"      # fill 0.80
    assert card["SUP10014"]["scorecard_status"] == "GREEN"
    assert card["SUP10016"]["scorecard_status"] == "RED"      # late
    assert card["SUP10014"]["critical_positions"] == 1
    assert card["SUP10014"]["lead_time_gap_days"] == pytest.approx(2.0 - 11)
    default = rows_as_dicts(ra.supplier_scorecard(perf, dim_supplier_df(spark)))
    assert set(r["scorecard_status"] for r in default) == {"INSUFFICIENT_DATA"}


def _forecast_rows():
    rows = []
    for store_id, sku_id, units in (("S0101", "SKU0000124", 3.0), ("S0102", "SKU0000112", 40.0),
                                    ("S0101", "SKU0000101", 30.0), ("S0102", "SKU0000104", 25.0)):
        rows.append({"store_id": store_id, "sku_id": sku_id, "forecast_week_start_dt": "2024-01-14",
                     "horizon_week": 1, "forecast_units": units, "forecast_lower": units * 0.8,
                     "forecast_upper": units * 1.2, "model_name": "demand_gbt", "model_version": "3.1.0",
                     "forecast_run_dt": "2024-01-07"})
    return rows


@pytest.fixture
def job_and_capture(spark, job_config):
    job = ra.ReplenishmentAnalysisJob(spark, job_config, RUN_DATE)
    captured = stub_job_io(job, {
        Tables.MART_INVENTORY_HEALTH: table_df(spark, Tables.MART_INVENTORY_HEALTH, _health_rows()),
        Tables.MART_DEMAND_FORECAST: table_df(spark, Tables.MART_DEMAND_FORECAST, _forecast_rows()),
        Tables.FACT_SALES_LINE: fact_sales_line_df(spark),
        Tables.STG_SHIPMENTS: stg_shipments_df(spark),
        Tables.DIM_SUPPLIER: dim_supplier_df(spark),
        Tables.V_PRODUCT_CURRENT: v_product_current_df(spark),
    })
    exports, summaries = {}, []
    job.write_export = lambda name, frame: exports.__setitem__(name, rows_as_dicts(frame))
    job.write_summary = lambda summary: summaries.append(json.loads(json.dumps(summary, default=str)))
    return job, captured, exports, summaries


def test_replenishment_job_exports(job_and_capture):
    job, captured, exports, summaries = job_and_capture
    result = job.run()
    assert result.status == STATUS_SUCCESS, result.error
    assert list(exports) == ["supplier_scorecard", "abc_xyz_matrix", "order_proposals",
                             "forecast_accuracy_by_category"]
    proposals = exports["order_proposals"]
    assert [p["sku_id"] for p in proposals] == ["SKU0000124", "SKU0000132"]
    first = proposals[0]
    assert first["urgency"] == 1
    assert first["order_value_cost"] == pytest.approx(40 * 34.0)
    assert first["eoq_units"] == int(round(math.sqrt(2 * 45.0 * 56.0 * 13 / (0.22 * 34.0))))
    assert proposals[1]["eoq_units"] is None                 # no forecast
    accuracy = dict((r["category_cd"], r) for r in exports["forecast_accuracy_by_category"])
    assert accuracy["C4010"]["eval_window_days"] == 28
    assert summaries[0]["proposal_lines"] == 2
    assert summaries[0]["proposal_value_usd"] == pytest.approx(40 * 34.0 + 96 * 9.8)
    assert result.metrics["rows.order_proposals"] == 2
    assert captured.tables_written() == []                   # export only, no table writes
    assert job.output_tables == ()


def test_replenishment_job_skips_without_health(spark, job_config):
    job = ra.ReplenishmentAnalysisJob(spark, job_config, RUN_DATE)
    stub_job_io(job, {Tables.MART_INVENTORY_HEALTH: table_df(spark, Tables.MART_INVENTORY_HEALTH, [])})
    result = job.run()
    assert result.status == STATUS_SKIPPED
