"""Inventory replenishment chain: fact_inventory_daily + forecast + demand features -> inventory_health
-> replenishment analysis export, over the canonical sample rows."""
import datetime
import json
from decimal import Decimal

import pytest

from store_analytics.analytics.inventory_health import InventoryHealthJob
from store_analytics.analytics.replenishment_analysis import ReplenishmentAnalysisJob
from store_analytics.common import business_rules
from store_analytics.common.constants import STATUS_SUCCESS
from store_analytics.common.table_registry import Tables

from sa_testkit import sample_rows
from sa_testkit.builders import dim_supplier_df, fact_sales_line_df, stg_shipments_df, v_product_current_df
from sa_testkit.spark_helpers import rows_as_dicts, stub_job_io, table_df

pytestmark = pytest.mark.integration

RUN_DATE = datetime.date(2024, 1, 15)
LAST_WEEK = datetime.date(2024, 1, 14)


def inventory_rows():
    rows = sample_rows.fact_inventory_daily_rows()
    for row in rows:
        # the earbuds at S0101 have nothing on order yet -> a purchase recommendation
        if (row["store_id"], row["sku_id"], row["snapshot_dt"]) == ("S0101", "SKU0000124", "2024-01-15"):
            row["on_order_qty"] = 0
            row["in_transit_qty"] = 0
    return rows


def demand_rows():
    rows = []
    for row in sample_rows.fact_inventory_daily_rows():
        if row["snapshot_dt"] != "2024-01-15":
            continue
        weekly = float(row["avg_daily_units_28d"]) * 7
        for i in range(26):
            # alternate weeks so the XYZ class is not trivially X everywhere
            units = int(round(weekly * (1.6 if i % 2 else 0.4))) if row["sku_id"] == "SKU0000132" \
                else int(round(weekly))
            rows.append({"store_id": row["store_id"], "sku_id": row["sku_id"], "units_sold_wk": units,
                         "net_amt_wk": Decimal(units * 10), "category_cd": None,
                         "week_start_dt": str(LAST_WEEK - datetime.timedelta(days=7 * i))})
    return rows


def forecast_rows():
    rows = []
    for store_id, sku_id, weekly in (("S0101", "SKU0000124", 7.0), ("S0103", "SKU0000132", 12.6),
                                     ("S0102", "SKU0000112", 126.0), ("S0101", "SKU0000101", 252.0)):
        for run_dt, horizon_start in (("2024-01-07", LAST_WEEK), ("2024-01-14", LAST_WEEK)):
            for h in range(1, 9):
                week = horizon_start + datetime.timedelta(days=7 * (h - 1 if run_dt == "2024-01-07" else h))
                rows.append({"store_id": store_id, "sku_id": sku_id, "horizon_week": h,
                             "forecast_units": weekly, "forecast_lower": weekly * 0.8, "forecast_upper": weekly * 1.2,
                             "forecast_week_start_dt": str(week), "model_name": "demand_gbt",
                             "model_version": "3.1.0", "forecast_run_dt": run_dt})
    return rows


@pytest.fixture(scope="module")
def chain(spark, tmp_path_factory):
    from store_analytics.common.config_loader import load_config
    config = load_config("dev", overrides={"audit": {"enabled": False}, "impala": {"refresh_after_write": False},
                                           "alerting": {"enabled": False}, "metrics": {"enabled": False}})
    shared = {
        Tables.FACT_INVENTORY_DAILY: table_df(spark, Tables.FACT_INVENTORY_DAILY, inventory_rows()),
        Tables.MART_DEMAND_FORECAST: table_df(spark, Tables.MART_DEMAND_FORECAST, forecast_rows()),
        Tables.FEAT_PRODUCT_DEMAND: table_df(spark, Tables.FEAT_PRODUCT_DEMAND, demand_rows()),
        Tables.V_PRODUCT_CURRENT: v_product_current_df(spark),
        Tables.DIM_SUPPLIER: dim_supplier_df(spark),
        Tables.STG_SHIPMENTS: stg_shipments_df(spark),
        Tables.FACT_SALES_LINE: fact_sales_line_df(spark),
    }
    health_job = InventoryHealthJob(spark, config, RUN_DATE)
    health_capture = stub_job_io(health_job, shared, validate_writes=True)
    health_result = health_job.run()
    assert health_result.status == STATUS_SUCCESS, health_result.error
    health = health_capture[Tables.MART_INVENTORY_HEALTH]

    repl_job = ReplenishmentAnalysisJob(spark, config, RUN_DATE)
    stub_job_io(repl_job, dict(shared, **{Tables.MART_INVENTORY_HEALTH: health}))
    exports, summaries = {}, []
    repl_job.write_export = lambda name, frame: exports.__setitem__(name, rows_as_dicts(frame))
    repl_job.write_summary = lambda summary: summaries.append(json.loads(json.dumps(summary, default=str)))
    repl_result = repl_job.run()
    assert repl_result.status == STATUS_SUCCESS, repl_result.error
    return {"health_result": health_result, "health": rows_as_dicts(health), "repl_result": repl_result,
            "exports": exports, "summary": summaries[0]}


def test_mart_covers_every_snapshot_position(chain):
    positions = set((r["store_id"], r["sku_id"]) for r in sample_rows.fact_inventory_daily_rows()
                    if r["snapshot_dt"] == "2024-01-15")
    assert set((r["store_id"], r["sku_id"]) for r in chain["health"]) == positions
    assert chain["health_result"].metrics["positions"] == len(positions)


def test_mart_bands_follow_the_business_rules(chain):
    for row in chain["health"]:
        assert row["stockout_risk_band"] == business_rules.stockout_risk_band(row["days_of_supply"],
                                                                             row["supplier_lead_time_days"])
        if row["days_of_supply"] is not None and row["days_of_supply"] < 90:
            offset = int(row["days_of_supply"])
            assert row["projected_stockout_date"] == RUN_DATE + datetime.timedelta(days=offset)


def test_abc_xyz_classes_per_store(chain):
    by_store = {}
    for row in chain["health"]:
        by_store.setdefault(row["store_id"], []).append(row)
    for store_id, rows in by_store.items():
        assert any(r["abc_class"] == "A" for r in rows), store_id
    games = [r for r in chain["health"] if r["sku_id"] == "SKU0000132"]
    assert set(r["xyz_class"] for r in games) == {"Y"}


def test_purchase_recommendation_flows_into_proposals(chain):
    earbuds = [r for r in chain["health"] if (r["store_id"], r["sku_id"]) == ("S0101", "SKU0000124")][0]
    # forecast basis 1 unit/day, 11 days lead time, WMS safety stock 7 -> ROP 18; MOQ 24 for SUP10014
    assert earbuds["reorder_point"] == 18
    assert earbuds["recommended_order_qty"] == 24
    proposals = chain["exports"]["order_proposals"]
    assert ("S0101", "SKU0000124") in set((p["store_id"], p["sku_id"]) for p in proposals)
    total = sum(r["recommended_order_qty"] for r in chain["health"])
    assert sum(p["recommended_order_qty"] for p in proposals) == total
    assert chain["summary"]["proposal_units"] == total


def test_supplier_scorecard_and_accuracy_exports(chain):
    card = dict((r["supplier_id"], r) for r in chain["exports"]["supplier_scorecard"])
    assert set(card) == set(r[2] for r in sample_rows._SHIPMENTS)
    assert card["SUP10014"]["critical_positions"] >= 1
    matrix = chain["exports"]["abc_xyz_matrix"]
    assert sum(m["positions"] for m in matrix) == len(chain["health"])
    accuracy = chain["exports"]["forecast_accuracy_by_category"]
    assert all(a["eval_window_days"] == 28 for a in accuracy)
    assert chain["repl_result"].metrics["rows.order_proposals"] == len(chain["exports"]["order_proposals"])
