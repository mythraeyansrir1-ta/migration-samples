"""Tests for store_analytics.analytics.inventory_health (InventoryHealthJob and its column rules)."""
import datetime
from decimal import Decimal

import pytest

from store_analytics.analytics import inventory_health as ih
from store_analytics.common import business_rules
from store_analytics.common.constants import STATUS_FAILED, STATUS_SUCCESS
from store_analytics.common.exceptions import DataQualityError
from store_analytics.common.table_registry import Tables

from sa_testkit.builders import dim_supplier_df, fact_inventory_daily_df, stg_shipments_df, v_product_current_df
from sa_testkit.spark_helpers import create_df, rows_as_dicts, stub_job_io, table_df

RUN_DATE = datetime.date(2024, 1, 15)
LAST_WEEK = datetime.date(2024, 1, 14)


def demand_rows(positions, weeks=26, units=None, zero_recent=()):
    """Weekly demand features for (store_id, sku_id, base_units) ending with the week of 2024-01-14."""
    rows = []
    for store_id, sku_id, base in positions:
        for i in range(weeks):
            week = LAST_WEEK - datetime.timedelta(days=7 * i)
            qty = int(units(store_id, sku_id, i) if units else base + (i % 3) - 1)
            if (store_id, sku_id) in zero_recent and i < 8:
                qty = 0
            rows.append({"store_id": store_id, "sku_id": sku_id, "units_sold_wk": max(qty, 0),
                         "net_amt_wk": Decimal(max(qty, 0) * 5), "week_start_dt": str(week)})
    return rows


def forecast_rows(positions, run_dt="2024-01-14", horizons=8):
    rows = []
    for store_id, sku_id, weekly in positions:
        for h in range(1, horizons + 1):
            rows.append({"store_id": store_id, "sku_id": sku_id, "horizon_week": h, "forecast_units": float(weekly),
                         "forecast_lower": weekly * 0.7, "forecast_upper": weekly * 1.3,
                         "forecast_week_start_dt": str(LAST_WEEK + datetime.timedelta(days=7 * h)),
                         "model_name": "demand_gbt", "model_version": "3.1.0", "forecast_run_dt": run_dt})
    return rows


# -- column rules ---------------------------------------------------------------------------
def test_stockout_band_column_matches_business_rule(spark):
    cases = [(None, 7), (0.0, 7), (3.0, 7), (3.5, 7), (6.9, 7), (7.0, 7), (13.9, 7), (14.0, 7), (2.0, None),
             (5.0, 0), (20.0, 11)]
    df = create_df(spark, [{"dos": d, "lead": l} for d, l in cases], "dos DOUBLE, lead INT")
    got = [r["band"] for r in rows_as_dicts(df.withColumn("band", ih.stockout_risk_band_col("dos", "lead")))]
    assert got == [business_rules.stockout_risk_band(d, l) for d, l in cases]


def test_days_of_supply_column_matches_business_rule(spark):
    cases = [(10, 2.5), (0, 2.0), (-4, 2.0), (5, None), (5, 0.0), (100000, 0.01), (7, 3.0)]
    df = create_df(spark, [{"a": a, "d": d} for a, d in cases], "a INT, d DOUBLE")
    got = [r["dos"] for r in rows_as_dicts(df.withColumn("dos", ih.days_of_supply_col("a", "d")))]
    assert got == [business_rules.days_of_supply(a, d) for a, d in cases]


def test_choose_daily_demand_basis(spark):
    rows = [{"k": 1, "avg_daily_units_28d": 2.0, "forecast_units_next_4w": 56.0},   # ratio 1.0 -> trailing
            {"k": 2, "avg_daily_units_28d": 4.0, "forecast_units_next_4w": 56.0},   # ratio 2.0 -> forecast
            {"k": 3, "avg_daily_units_28d": 0.0, "forecast_units_next_4w": 28.0},   # no sales -> forecast
            {"k": 4, "avg_daily_units_28d": 1.0, "forecast_units_next_4w": None},
            {"k": 5, "avg_daily_units_28d": None, "forecast_units_next_4w": 0.0}]
    df = create_df(spark, rows, "k INT, avg_daily_units_28d DOUBLE, forecast_units_next_4w DOUBLE")
    out = rows_as_dicts(ih.choose_daily_demand(df, 1.5), order_by="k")
    assert [r["demand_basis"] for r in out] == ["TRAILING_28D", "FORECAST", "FORECAST", "TRAILING_28D", "NONE"]
    assert [r["daily_demand"] for r in out] == [2.0, 2.0, 1.0, 1.0, None]
    disabled = rows_as_dicts(ih.choose_daily_demand(df, 0), order_by="k")
    assert disabled[1]["demand_basis"] == "TRAILING_28D"


def test_projected_stockout_date(spark):
    df = create_df(spark, [{"dos": 0.0}, {"dos": 3.7}, {"dos": 120.0}, {"dos": None}], "dos DOUBLE")
    got = [r["d"] for r in rows_as_dicts(df.withColumn("d", ih.projected_stockout_date_col(RUN_DATE, "dos", 90)))]
    assert got == [RUN_DATE, datetime.date(2024, 1, 18), None, None]


def test_supplier_terms_use_observed_transit(spark):
    perf = create_df(spark, [{"supplier_id": "SUP10010", "shipment_count_90d": 5, "avg_transit_days_90d": 4.2,
                              "avg_fill_rate_90d": 0.9, "late_shipment_rate_90d": 0.2},
                             {"supplier_id": "SUP10011", "shipment_count_90d": 1, "avg_transit_days_90d": 12.0,
                              "avg_fill_rate_90d": 1.0, "late_shipment_rate_90d": 0.0}],
                     "supplier_id STRING, shipment_count_90d BIGINT, avg_transit_days_90d DOUBLE, "
                     "avg_fill_rate_90d DOUBLE, late_shipment_rate_90d DOUBLE")
    terms = dict((r["supplier_id"], r) for r in rows_as_dicts(ih.supplier_terms(dim_supplier_df(spark), perf, 3)))
    assert terms["SUP10010"]["supplier_lead_time_days"] == 5    # ERP says 3, observed 4.2 -> 5
    assert terms["SUP10011"]["supplier_lead_time_days"] == 5    # too few shipments -> ERP 5
    assert terms["SUP10012"]["supplier_lead_time_days"] == 7    # no shipments at all
    assert terms["SUP10012"]["avg_fill_rate_90d"] is None
    assert terms["SUP10013"]["min_order_qty"] == 144


def test_latest_forecast_run_and_next_weeks(spark):
    rows = forecast_rows([("S0101", "SKU0000101", 10)], run_dt="2024-01-07") + \
        forecast_rows([("S0101", "SKU0000101", 12)], run_dt="2024-01-14") + \
        forecast_rows([("S0101", "SKU0000101", 99)], run_dt="2024-01-21")
    df = table_df(spark, Tables.MART_DEMAND_FORECAST, rows)
    assert ih.latest_forecast_run(df, RUN_DATE, 8) == "2024-01-14"
    assert ih.latest_forecast_run(df, datetime.date(2024, 1, 30), 5) is None
    nxt = rows_as_dicts(ih.forecast_next_weeks(df, "2024-01-14", 4))
    assert nxt[0]["forecast_units_next_4w"] == 48.0
    assert nxt[0]["forecast_weeks"] == 4


def test_demand_variability(spark):
    rows = demand_rows([("S0101", "SKU0000101", 10)], weeks=30, units=lambda s, k, i: 10 if i % 2 else 20,
                       zero_recent=())
    stats = rows_as_dicts(ih.demand_variability(table_df(spark, Tables.FEAT_PRODUCT_DEMAND, rows), RUN_DATE, 26, 8))
    assert stats[0]["weeks_observed"] == 26
    assert stats[0]["units_mean_wk"] == 15.0
    assert stats[0]["units_cv"] == pytest.approx(stats[0]["units_std_wk"] / 15.0)
    assert stats[0]["units_recent"] == 8 * 15.0
    single = demand_rows([("S0102", "SKU0000104", 3)], weeks=1)
    one = rows_as_dicts(ih.demand_variability(table_df(spark, Tables.FEAT_PRODUCT_DEMAND, single), RUN_DATE))
    assert one[0]["units_std_wk"] is None and one[0]["units_cv"] is None


def test_inventory_flags(spark):
    rows = [{"k": 1, "on_hand_qty": 50, "days_of_supply": 150.0, "daily_demand": 0.3, "weeks_observed": 26,
             "units_recent": 5.0},
            {"k": 2, "on_hand_qty": 5, "days_of_supply": None, "daily_demand": None, "weeks_observed": 26,
             "units_recent": 0.0},
            {"k": 3, "on_hand_qty": 5, "days_of_supply": None, "daily_demand": None, "weeks_observed": 3,
             "units_recent": 0.0},
            {"k": 4, "on_hand_qty": 0, "days_of_supply": 0.0, "daily_demand": 2.0, "weeks_observed": 26,
             "units_recent": 0.0}]
    df = create_df(spark, rows, "k INT, on_hand_qty INT, days_of_supply DOUBLE, daily_demand DOUBLE, "
                                "weeks_observed BIGINT, units_recent DOUBLE")
    out = rows_as_dicts(ih.add_inventory_flags(df, 120, 8), order_by="k")
    assert [r["overstock_flag"] for r in out] == [True, True, True, False]
    assert [r["aged_inventory_flag"] for r in out] == [False, True, False, False]


# -- the job ----------------------------------------------------------------------------------
SAMPLE_POSITIONS = [(s, k) for s in ("S0101", "S0102", "S0103", "S0104", "S0109", "S0112", "S0900")
                    for k in ("SKU0000101", "SKU0000104", "SKU0000107", "SKU0000112", "SKU0000114", "SKU0000116",
                              "SKU0000118", "SKU0000124", "SKU0000128", "SKU0000132", "SKU0000137", "SKU0000141")]


def job_tables(spark, extra_inventory=None):
    demand = demand_rows([(s, k, 12) for s, k in SAMPLE_POSITIONS], zero_recent={("S0112", "SKU0000137")})
    # S0101 earbuds: trailing 28 days (2.24/day) still carry the peak, the forecast says 7/week
    forecasts = forecast_rows([("S0101", "SKU0000124", 7.0), ("S0103", "SKU0000132", 14.0),
                               ("S0102", "SKU0000112", 120.0)])
    inventory = fact_inventory_daily_df(spark)
    if extra_inventory:
        inventory = inventory.unionByName(table_df(spark, Tables.FACT_INVENTORY_DAILY, extra_inventory))
    return {
        Tables.FACT_INVENTORY_DAILY: inventory,
        Tables.MART_DEMAND_FORECAST: table_df(spark, Tables.MART_DEMAND_FORECAST, forecasts),
        Tables.FEAT_PRODUCT_DEMAND: table_df(spark, Tables.FEAT_PRODUCT_DEMAND, demand),
        Tables.V_PRODUCT_CURRENT: v_product_current_df(spark),
        Tables.DIM_SUPPLIER: dim_supplier_df(spark),
        Tables.STG_SHIPMENTS: stg_shipments_df(spark),
    }


def _run(spark, job_config, tables, **params):
    job = ih.InventoryHealthJob(spark, job_config, RUN_DATE, params=params)
    captured = stub_job_io(job, tables, validate_writes=True)
    return job, job.run(), captured


def test_job_writes_mart_rows(spark, job_config):
    job, result, captured = _run(spark, job_config, job_tables(spark))
    assert result.status == STATUS_SUCCESS, result.error
    assert captured.tables_written() == [Tables.MART_INVENTORY_HEALTH]
    frame = captured[Tables.MART_INVENTORY_HEALTH]
    assert "demand_basis" not in frame.columns
    rows = dict(((r["store_id"], r["sku_id"]), r) for r in rows_as_dicts(frame))
    assert len(rows) == 84
    assert set(r["snapshot_dt"] for r in rows.values()) == {"2024-01-15"}

    out_of_stock = rows[("S0103", "SKU0000132")]
    assert out_of_stock["available_qty"] == 0
    assert out_of_stock["stockout_risk_band"] == "CRITICAL"
    assert out_of_stock["projected_stockout_date"] == RUN_DATE
    assert out_of_stock["forecast_units_next_4w"] == 56.0
    # 1.8 units/day x 3 days lead time + 6 safety stock; 24 on order + 12 in transit already cover it
    assert out_of_stock["reorder_point"] == 12
    assert out_of_stock["recommended_order_qty"] == 0
    assert out_of_stock["late_shipment_rate_90d"] == Decimal("1.0000")

    earbuds = rows[("S0101", "SKU0000124")]
    # forecast basis: 3 units / (28 / 28) per day
    assert earbuds["days_of_supply"] == Decimal("3.00")
    assert earbuds["supplier_lead_time_days"] == 11
    assert earbuds["stockout_risk_band"] == "CRITICAL"
    assert earbuds["avg_fill_rate_90d"] == Decimal("1.0000")

    assert rows[("S0112", "SKU0000137")]["aged_inventory_flag"] is True
    assert set(r["abc_class"] for r in rows.values()) <= {"A", "B", "C"}
    # steady weekly demand everywhere except the aged lantern, which stopped selling 8 weeks ago
    assert rows[("S0112", "SKU0000137")]["xyz_class"] == "Y"
    assert sum(1 for r in rows.values() if r["xyz_class"] == "X") == 83
    assert all(r["reorder_point"] is not None for r in rows.values())

    metrics = result.metrics
    assert metrics["positions"] == 84
    assert metrics["forecast_run_dt"] == "2024-01-14"
    assert metrics["forecast_basis_positions"] >= 1
    assert metrics["stockout_positions"] == 1
    assert metrics["stockout_rate_pct"] == round(100.0 / 84, 4)
    assert metrics["critical_positions"] >= 2
    # trailing-basis days of supply agree with the snapshot fact (same BR-15)
    assert metrics["dos_reconciled_positions"] > 70
    assert metrics["dos_mismatched_positions"] == 0
    worst = metrics["exceptions_by_category"][0]
    assert worst["critical"] >= 1 and set(worst) >= {"category_cd", "positions", "high", "overstock", "aged"}


def test_job_without_forecast_uses_trailing_demand(spark, job_config):
    tables = job_tables(spark)
    tables[Tables.MART_DEMAND_FORECAST] = table_df(spark, Tables.MART_DEMAND_FORECAST, [])
    _, result, captured = _run(spark, job_config, tables)
    assert result.status == STATUS_SUCCESS, result.error
    assert result.metrics["forecast_run_dt"] is None
    assert result.metrics["forecast_coverage_pct"] == 0.0
    earbuds = [r for r in rows_as_dicts(captured[Tables.MART_INVENTORY_HEALTH])
               if (r["store_id"], r["sku_id"]) == ("S0101", "SKU0000124")][0]
    assert earbuds["days_of_supply"] == Decimal("1.34")


def test_job_settings_from_params(spark, job_config):
    job = ih.InventoryHealthJob(spark, job_config, RUN_DATE, params={"overstock_days": "60", "service_level": "0.99"})
    cfg = job.settings()
    assert cfg["overstock_days"] == 60
    assert cfg["service_level"] == 0.99
    assert cfg["max_forecast_age_days"] == 8


def test_job_rejects_duplicate_positions(spark, job_config):
    duplicate = [r for r in rows_as_dicts(fact_inventory_daily_df(spark))
                 if r["snapshot_dt"] == "2024-01-15" and (r["store_id"], r["sku_id"]) == ("S0101", "SKU0000101")]
    job = ih.InventoryHealthJob(spark, job_config, RUN_DATE)
    stub_job_io(job, job_tables(spark, extra_inventory=duplicate))
    with pytest.raises(DataQualityError):
        job.run(raise_on_failure=True)


def test_job_fails_without_snapshot(spark, job_config):
    tables = job_tables(spark)
    tables[Tables.FACT_INVENTORY_DAILY] = table_df(spark, Tables.FACT_INVENTORY_DAILY, [])
    _, result, captured = _run(spark, job_config, tables)
    assert result.status == STATUS_FAILED
    assert "PartitionNotFoundError" in result.error
    assert captured.tables_written() == []
