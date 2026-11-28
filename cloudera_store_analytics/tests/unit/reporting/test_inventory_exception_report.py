"""Unit tests for reporting.inventory_exception_report (Spark rules and Impala path)."""
import datetime

import pytest

from sa_testkit.fakes import CommandRecorder, FakeAlertManager
from sa_testkit.spark_helpers import create_df, stub_job_io, table_df
from store_analytics.common import impala_utils
from store_analytics.common.table_registry import Tables
from store_analytics.reporting.inventory_exception_report import InventoryExceptionReportJob
from store_analytics.reporting.report_distribution import ReportDistributor

pytestmark = pytest.mark.spark

RUN_DATE = datetime.date(2024, 1, 15)
POSITION_DDL = ("store_id STRING, sku_id STRING, store_name STRING, region_cd STRING, district_cd STRING, "
                "product_name STRING, dept_name STRING, on_order_qty INT, in_transit_qty INT, safety_stock_qty INT, "
                "avg_daily_units_28d DECIMAL(12,4), inventory_value_cost DECIMAL(18,2), is_active BOOLEAN, "
                "snapshot_dt STRING")
STORES = {"S0101": ("Harbor Point Hyper", "R01", "DS101", True), "S0102": ("Harbor Express", "R01", "DS102", True),
          "S0103": ("Prairie Center", "R02", "DS201", True), "S0104": ("Summit Closed", "R03", "DS301", False)}

# sku -> (store, health overrides, position overrides, expected exception)
CASES = {
    "SKU0000101": ("S0101", {"on_hand_qty": -3, "available_qty": 0}, {}, "NEGATIVE_STOCK"),
    "SKU0000102": ("S0101", {"stockout_risk_band": "CRITICAL", "on_hand_qty": 2, "available_qty": 2},
                   {"avg_daily_units_28d": 5}, "STOCKOUT_IMMINENT"),
    "SKU0000103": ("S0101", {"stockout_risk_band": "CRITICAL", "on_hand_qty": 10, "available_qty": 10},
                   {"avg_daily_units_28d": 5, "in_transit_qty": 40}, "STOCKOUT_RISK"),
    "SKU0000104": ("S0102", {"late_shipment_rate_90d": 0.4, "on_hand_qty": 1, "available_qty": 1},
                   {"safety_stock_qty": 5}, "SUPPLIER_LATE"),
    "SKU0000105": ("S0102", {"overstock_flag": True, "aged_inventory_flag": True, "on_hand_qty": 200,
                             "available_qty": 200}, {"inventory_value_cost": 800}, "OVERSTOCK_AGED"),
    "SKU0000106": ("S0102", {"abc_class": "A", "on_hand_qty": 10, "available_qty": 10},
                   {"avg_daily_units_28d": 0}, "PHANTOM_STOCK"),
    "SKU0000107": ("S0103", {}, {}, None),
    "SKU0000108": ("S0104", {"on_hand_qty": -1}, {}, None),
}


def _frames(spark, snapshot="2024-01-15"):
    health, positions = [], []
    for sku, (store, health_over, position_over, _) in sorted(CASES.items()):
        row = {"store_id": store, "sku_id": sku, "category_cd": "C1010", "abc_class": "B", "xyz_class": "Y",
               "on_hand_qty": 50, "available_qty": 45, "days_of_supply": 9.0, "forecast_units_next_4w": 40.0,
               "stockout_risk_band": "LOW", "overstock_flag": False, "aged_inventory_flag": False,
               "reorder_point": 20, "recommended_order_qty": 0, "supplier_id": "SUP00001",
               "supplier_lead_time_days": 7, "avg_fill_rate_90d": 0.97, "late_shipment_rate_90d": 0.05,
               "snapshot_dt": snapshot}
        row.update(health_over)
        health.append(row)
        name, region, district, active = STORES[store]
        position = {"store_id": store, "sku_id": sku, "store_name": name, "region_cd": region,
                    "district_cd": district, "product_name": "Item %s" % sku[-3:], "dept_name": "GROCERY",
                    "on_order_qty": 0, "in_transit_qty": 0, "safety_stock_qty": 10, "avg_daily_units_28d": 2,
                    "inventory_value_cost": 120, "is_active": active, "snapshot_dt": snapshot}
        position.update(position_over)
        positions.append(position)
    old = [dict(r, snapshot_dt="2024-01-10", on_hand_qty=-50) for r in health]
    return (table_df(spark, Tables.MART_INVENTORY_HEALTH, health + old),
            create_df(spark, positions, POSITION_DDL))


def _job(spark, job_config, tmp_path, frames, run_date=RUN_DATE, **params):
    base = {"local_output_dir": str(tmp_path), "export_to_hdfs": "false", "distribute": "false", "engine": "spark"}
    base.update(params)
    job = InventoryExceptionReportJob(spark, job_config, run_date, params=base)
    stub_job_io(job, {Tables.MART_INVENTORY_HEALTH: frames[0], Tables.V_INVENTORY_POSITION_LATEST: frames[1]})
    return job


def test_spark_rules_match_sql_priorities(spark, job_config, tmp_path):
    rows = _job(spark, job_config, tmp_path, _frames(spark)).exception_rows_spark()
    found = dict((r["sku_id"], (r["priority"], r["exception_type"])) for r in rows)
    expected = dict((sku, case[3]) for sku, case in CASES.items() if case[3])
    assert dict((sku, kind) for sku, (_, kind) in found.items()) == expected
    assert found["SKU0000101"][0] == "P1" and found["SKU0000104"][0] == "P2" and found["SKU0000106"][0] == "P3"
    s0101 = sorted((r["rank_in_store"], r["sku_id"]) for r in rows if r["store_id"] == "S0101")
    assert [sku for _, sku in s0101][:2] in (["SKU0000101", "SKU0000102"], ["SKU0000102", "SKU0000101"])
    assert all(r["snapshot_dt"] == "2024-01-15" for r in rows)
    assert {r["region_p1_cnt"] for r in rows if r["region_cd"] == "R01"} == {2}
    overstock = [r for r in rows if r["sku_id"] == "SKU0000105"][0]
    assert overstock["exposure_amt"] == pytest.approx(800.0)


def test_build_report_sections(spark, job_config, tmp_path):
    document = _job(spark, job_config, tmp_path, _frames(spark)).build_report()
    assert document.metadata["engine_used"] == "spark"
    kpis = dict((k["label"], k) for k in document.kpis)
    assert kpis["P1 exceptions"]["value"] == 2
    assert kpis["Stores affected"]["value"] == 2
    regions = document.table("by_region").rows
    assert regions == [{"region_cd": "R01", "P1": 2, "P2": 2, "P3": 2, "stores": 2}]
    assert len(document.table("all_exceptions")) == 6
    assert len(document.table("p1_exceptions")) == 2


def test_stale_snapshot_skips(spark, job_config, tmp_path):
    frames = _frames(spark, snapshot="2024-01-10")
    job = _job(spark, job_config, tmp_path, (frames[0].where("snapshot_dt = '2024-01-10'"), frames[1]))
    assert job.run().status == "SKIPPED"


def test_p1_alert_above_threshold(spark, job_config, tmp_path, monkeypatch):
    CommandRecorder().install(monkeypatch)
    job = _job(spark, job_config, tmp_path, _frames(spark), distribute="true", p1_alert_threshold="1")
    fake = FakeAlertManager()
    job._distributor = ReportDistributor(job_config, alert_manager=fake)
    result = job.run()
    assert result.status == "SUCCESS", result.error
    assert result.metrics["p1_exceptions"] == 2
    assert fake.notifications[0]["severity"] == "WARN"
    assert "2 P1" in fake.notifications[0]["subject"]
    assert fake.emails[-1]["subject"].startswith("[DEV] Inventory exceptions")


def test_impala_engine(spark, job_config, tmp_path, monkeypatch):
    seen = []

    def fake_query(query, config=None, dry_run=False, delimited=False):
        seen.append(query)
        header = ["snapshot_dt", "priority", "exception_type", "region_cd", "district_cd", "store_id", "store_name",
                  "sku_id", "product_name", "dept_name", "category_cd", "abc_class", "xyz_class", "on_hand_qty",
                  "available_qty", "in_transit_qty", "on_order_qty", "days_of_supply", "forecast_units_next_4w",
                  "projected_stockout_date", "reorder_point", "recommended_order_qty", "supplier_id",
                  "supplier_lead_time_days", "late_shipment_rate_pct", "exposure_amt", "rank_in_store",
                  "store_exception_cnt", "region_p1_cnt"]
        row = ["2024-01-15", "P1", "NEGATIVE_STOCK", "R01", "DS101", "S0101", "Harbor Point Hyper", "SKU0000101",
               "Item 101", "GROCERY", "C1010", "B", "Y", "-3", "0", "0", "0", "0.00", "40.0", "NULL", "20", "0",
               "SUP00001", "7", "5.0", "96.00", "1", "1", "1"]
        return "\n".join(["\t".join(header), "\t".join(row)])

    monkeypatch.setattr(impala_utils, "run_impala_query", fake_query)
    document = _job(spark, job_config, tmp_path, _frames(spark), engine="impala").build_report()
    assert "synth_mart.inventory_health" in seen[0] and "${hivevar" not in seen[0]
    row = document.table("p1_exceptions").rows[0]
    assert row["on_hand_qty"] == -3 and row["exposure_amt"] == pytest.approx(96.0)
    assert row["projected_stockout_date"] is None
    assert "all_exceptions" not in [t.name for t in document.tables]
