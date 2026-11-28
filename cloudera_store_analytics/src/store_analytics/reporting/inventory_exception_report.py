"""
Inventory exception report for the store replenishment desk (``report_inventory_exceptions``).

One row per exception, prioritised P1-P3 and ranked within the store:

    P1  NEGATIVE_STOCK      on hand below zero
    P1  STOCKOUT_IMMINENT   risk band CRITICAL and available + pipeline cover < lead-time demand
    P2  STOCKOUT_RISK       risk band HIGH (or CRITICAL with enough cover)
    P2  SUPPLIER_LATE       late shipment rate >= 30 % and available below safety stock
    P3  OVERSTOCK_AGED      overstocked and aged, value at cost above 500
    P3  PHANTOM_STOCK       class A item with stock on hand and no sales for 28 days

``engine: impala`` runs ``sql/marts/impala_inventory_exceptions.sql`` (top 25 per store);
``engine: spark`` applies the same rules to ``synth_mart.inventory_health`` and
``synth_core.v_inventory_position_latest`` and keeps the full list for the CSV attachment.
The two must stay in step -- change the thresholds below together with the SQL file.

When the number of P1 exceptions exceeds ``p1_alert_threshold`` the replenishment on-call gets
a WARN alert in addition to the report.
"""
from collections import Counter, OrderedDict

from store_analytics.common.date_utils import format_date
from store_analytics.common.exceptions import ExternalCommandError
from store_analytics.common.table_registry import Tables
from store_analytics.reporting.report_base import ReportJob
from store_analytics.reporting.report_formatter import table_from_records

EXCEPTIONS_SQL = "marts/impala_inventory_exceptions.sql"
MAX_SNAPSHOT_AGE_DAYS = 3
LATE_SHIPMENT_RATE = 0.30
OVERSTOCK_VALUE_MIN = 500.0
DEFAULT_LEAD_TIME_DAYS = 7
TOP_PER_STORE = 25
PRIORITIES = OrderedDict([("NEGATIVE_STOCK", 1), ("STOCKOUT_IMMINENT", 1), ("STOCKOUT_RISK", 2),
                          ("SUPPLIER_LATE", 2), ("OVERSTOCK_AGED", 3), ("PHANTOM_STOCK", 3)])
OUTPUT_COLUMNS = ("snapshot_dt", "priority", "exception_type", "region_cd", "district_cd", "store_id", "store_name",
                  "sku_id", "product_name", "dept_name", "category_cd", "abc_class", "xyz_class", "on_hand_qty",
                  "available_qty", "in_transit_qty", "on_order_qty", "days_of_supply", "forecast_units_next_4w",
                  "projected_stockout_date", "reorder_point", "recommended_order_qty", "supplier_id",
                  "supplier_lead_time_days", "late_shipment_rate_pct", "exposure_amt", "rank_in_store",
                  "store_exception_cnt", "region_p1_cnt")
INT_COLUMNS = ("on_hand_qty", "available_qty", "in_transit_qty", "on_order_qty", "reorder_point",
               "recommended_order_qty", "supplier_lead_time_days", "rank_in_store", "store_exception_cnt",
               "region_p1_cnt")
FLOAT_COLUMNS = ("days_of_supply", "forecast_units_next_4w", "late_shipment_rate_pct", "exposure_amt")
LIST_FORMATS = {"on_hand_qty": "int", "available_qty": "int", "in_transit_qty": "int", "on_order_qty": "int",
                "days_of_supply": "decimal", "forecast_units_next_4w": "decimal", "recommended_order_qty": "int",
                "late_shipment_rate_pct": "pct", "exposure_amt": "money", "rank_in_store": "int"}


def _typed(row):
    typed = OrderedDict()
    for column in OUTPUT_COLUMNS:
        value = row.get(column)
        if value in ("", "NULL"):
            value = None
        if value is not None and column in INT_COLUMNS:
            value = int(float(value))
        elif value is not None and column in FLOAT_COLUMNS:
            value = float(value)
        typed[column] = value
    return typed


class InventoryExceptionReportJob(ReportJob):
    """Prioritised inventory exceptions per store for the replenishment desk."""

    job_name = "report_inventory_exceptions"
    pipeline = "inventory_replenishment"
    report_name = "inventory_exceptions"
    input_tables = (Tables.MART_INVENTORY_HEALTH, Tables.V_INVENTORY_POSITION_LATEST)
    output_tables = ()
    output_paths = ("hdfs:/data/synthmart/exports/inventory_exceptions",)

    # ------------------------------------------------------------------------------------
    def exception_rows(self):
        if self.engine == "impala":
            try:
                rows = self.query_impala_file(EXCEPTIONS_SQL, {"run_dt": self.run_date_str})
                return [_typed(r) for r in rows], "impala"
            except (ExternalCommandError, OSError) as exc:
                if not self.option("fallback_to_spark", True):
                    raise
                self.logger.warning("Impala exception query failed (%s); using Spark", exc)
                self.increment_metric("impala_fallbacks")
        return self.exception_rows_spark(), "spark"

    def exception_frame(self):
        """Spark version of the exception rules over the latest health snapshot (<= 3 days old)."""
        from pyspark.sql import Window
        from pyspark.sql import functions as F
        snapshot = self.latest_partition_value(Tables.MART_INVENTORY_HEALTH, "snapshot_dt",
                                               max_lag_days=MAX_SNAPSHOT_AGE_DAYS)
        if snapshot is None:
            return None, None
        health = self.read_table(Tables.MART_INVENTORY_HEALTH, self.partition_filter("snapshot_dt", snapshot))
        positions = self.read_table(Tables.V_INVENTORY_POSITION_LATEST).select(
            "store_id", "sku_id", "store_name", "region_cd", "district_cd", "product_name", "dept_name",
            "in_transit_qty", "on_order_qty", "safety_stock_qty", "avg_daily_units_28d", "inventory_value_cost",
            "is_active")
        zero = F.lit(0)
        frame = (health.join(positions, ["store_id", "sku_id"], "inner")
                 .where(F.col("is_active"))
                 .withColumn("pipeline_cover_qty", F.coalesce(F.col("in_transit_qty"), zero)
                             + F.coalesce(F.col("on_order_qty"), zero) / 2)
                 .withColumn("lead_time_demand_qty", F.coalesce(F.col("avg_daily_units_28d").cast("double"), zero)
                             * F.coalesce(F.col("supplier_lead_time_days"), F.lit(DEFAULT_LEAD_TIME_DAYS))))
        available = F.coalesce(F.col("available_qty"), zero)
        exception_type = (
            F.when(F.col("on_hand_qty") < 0, "NEGATIVE_STOCK")
             .when((F.col("stockout_risk_band") == "CRITICAL")
                   & (available + F.col("pipeline_cover_qty") < F.col("lead_time_demand_qty")), "STOCKOUT_IMMINENT")
             .when(F.col("stockout_risk_band").isin("CRITICAL", "HIGH"), "STOCKOUT_RISK")
             .when((F.col("late_shipment_rate_90d") >= LATE_SHIPMENT_RATE)
                   & (available < F.coalesce(F.col("safety_stock_qty"), zero)), "SUPPLIER_LATE")
             .when(F.col("overstock_flag") & F.col("aged_inventory_flag")
                   & (F.col("inventory_value_cost") > OVERSTOCK_VALUE_MIN), "OVERSTOCK_AGED")
             .when((F.col("abc_class") == "A") & (F.col("on_hand_qty") > 0)
                   & (F.coalesce(F.col("avg_daily_units_28d").cast("double"), zero) == 0), "PHANTOM_STOCK"))
        priority = F.lit(9)
        for name, value in reversed(list(PRIORITIES.items())):
            priority = F.when(F.col("exception_type") == name, F.lit(value)).otherwise(priority)
        unit_cost = F.col("inventory_value_cost").cast("double") / F.when(F.col("on_hand_qty") != 0,
                                                                          F.col("on_hand_qty"))
        exposure = F.when(F.col("exception_type").isin("STOCKOUT_IMMINENT", "STOCKOUT_RISK", "SUPPLIER_LATE",
                                                       "NEGATIVE_STOCK"),
                          F.coalesce(F.col("forecast_units_next_4w"), zero) * F.coalesce(unit_cost, zero)) \
            .otherwise(F.coalesce(F.col("inventory_value_cost").cast("double"), zero))
        by_store = Window.partitionBy("store_id")
        flagged = (frame.withColumn("exception_type", exception_type)
                   .where(F.col("exception_type").isNotNull())
                   .withColumn("priority_nbr", priority)
                   .withColumn("exposure_amt", F.round(exposure, 2))
                   .withColumn("rank_in_store", F.row_number().over(
                       by_store.orderBy("priority_nbr", F.col("exposure_amt").desc(), "sku_id")))
                   .withColumn("store_exception_cnt", F.count(F.lit(1)).over(by_store))
                   .withColumn("region_p1_cnt", F.sum(F.when(F.col("priority_nbr") == 1, 1).otherwise(0))
                               .over(Window.partitionBy("region_cd")))
                   .withColumn("priority", F.concat(F.lit("P"), F.col("priority_nbr").cast("string")))
                   .withColumn("late_shipment_rate_pct", F.round(F.col("late_shipment_rate_90d") * 100, 1))
                   .withColumn("forecast_units_next_4w", F.round("forecast_units_next_4w", 1))
                   .withColumn("snapshot_dt", F.lit(snapshot)))
        return flagged, snapshot

    def exception_rows_spark(self):
        frame, _ = self.exception_frame()
        if frame is None:
            return []
        limit = int(self.option("full_list_max_rows", 200000))
        ordered = frame.orderBy("priority_nbr", "region_cd", "store_id", "rank_in_store").limit(limit)
        rows = []
        for row in ordered.select(*OUTPUT_COLUMNS).collect():
            record = row.asDict()
            for column in ("days_of_supply",):
                if record.get(column) is not None:
                    record[column] = float(record[column])
            if record.get("projected_stockout_date") is not None:
                record["projected_stockout_date"] = format_date(record["projected_stockout_date"])
            rows.append(_typed(record))
        return rows

    # ------------------------------------------------------------------------------------
    def build_report(self):
        rows, engine_used = self.exception_rows()
        if not rows:
            self.logger.warning("No inventory exceptions (or no fresh inventory_health snapshot) for %s",
                                self.run_date_str)
            return None
        snapshot = rows[0].get("snapshot_dt")
        document = self.new_document(subtitle="Snapshot %s, engine %s" % (snapshot, engine_used))
        document.metadata.update({"snapshot_dt": snapshot, "engine_used": engine_used})
        by_priority = Counter(r["priority"] for r in rows)
        by_type = Counter((r["priority"], r["exception_type"]) for r in rows)
        p1 = by_priority.get("P1", 0)
        threshold = int(self.option("p1_alert_threshold", 250))
        document.add_kpi("P1 exceptions", p1, "int", status="RED" if p1 > threshold else "AMBER" if p1 else "GREEN")
        document.add_kpi("P2 exceptions", by_priority.get("P2", 0), "int")
        document.add_kpi("P3 exceptions", by_priority.get("P3", 0), "int")
        document.add_kpi("Stores affected", len(set(r["store_id"] for r in rows)), "int")
        exposure = sum(r["exposure_amt"] or 0 for r in rows if r["priority"] in ("P1", "P2"))
        document.add_kpi("P1/P2 exposure", exposure, "money0")

        summary = [OrderedDict([("priority", prio), ("exception_type", kind), ("exceptions", count),
                                ("exposure_amt", round(sum(r["exposure_amt"] or 0 for r in rows
                                                           if r["exception_type"] == kind), 2))])
                   for (prio, kind), count in sorted(by_type.items())]
        document.add_table(table_from_records("summary", "Exceptions by type", summary,
                                              column_formats={"exceptions": "int", "exposure_amt": "money0"}))
        document.add_table(self.region_table(rows))
        p1_rows = [r for r in rows if r["priority"] == "P1"]
        document.add_table(table_from_records("p1_exceptions", "P1 - act today", p1_rows, columns=OUTPUT_COLUMNS,
                                              column_formats=LIST_FORMATS))
        top = [r for r in rows if (r.get("rank_in_store") or 0) <= TOP_PER_STORE]
        document.add_table(table_from_records("store_worklist", "Top %d per store" % TOP_PER_STORE,
                                              top[:self.spec.max_rows], columns=OUTPUT_COLUMNS,
                                              column_formats=LIST_FORMATS,
                                              note="Full list in the CSV attachment." if len(top) > self.spec.max_rows
                                              else None))
        if engine_used == "spark":
            document.add_table(table_from_records("all_exceptions", "All exceptions", rows, columns=OUTPUT_COLUMNS,
                                                  column_formats=LIST_FORMATS))
        if p1 > threshold:
            self.raise_p1_alert(p1, threshold, snapshot)
        return document

    def region_table(self, rows):
        regions = OrderedDict()
        for row in sorted(rows, key=lambda r: r.get("region_cd") or ""):
            record = regions.setdefault(row.get("region_cd"), OrderedDict(
                [("region_cd", row.get("region_cd")), ("P1", 0), ("P2", 0), ("P3", 0), ("stores", set())]))
            record[row["priority"]] = record.get(row["priority"], 0) + 1
            record["stores"].add(row["store_id"])
        records = []
        for record in regions.values():
            record["stores"] = len(record["stores"])
            records.append(record)
        return table_from_records("by_region", "Exceptions by region", records,
                                  columns=("region_cd", "P1", "P2", "P3", "stores"),
                                  column_formats={"P1": "int", "P2": "int", "P3": "int", "stores": "int"})

    def raise_p1_alert(self, p1, threshold, snapshot):
        if self.dry_run or not self.param("distribute", True, cast=bool):
            return
        try:
            self.distributor.alert_manager.notify(
                "WARN", "Inventory: %d P1 exceptions (threshold %d)" % (p1, threshold),
                "Snapshot %s has %d P1 inventory exceptions (negative stock / imminent stock-outs). "
                "See the inventory exception report of %s." % (snapshot, p1, self.run_date_str))
        except Exception:  # pylint: disable=broad-except
            self.logger.exception("P1 alert could not be sent")

    def extra_metrics(self, document):
        p1 = len(document.table("p1_exceptions"))
        return {"snapshot_dt": document.metadata.get("snapshot_dt"), "p1_exceptions": p1,
                "engine_used": document.metadata.get("engine_used")}


if __name__ == "__main__":
    import sys
    sys.exit(InventoryExceptionReportJob.main())
