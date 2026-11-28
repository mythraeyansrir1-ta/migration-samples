"""
Inventory position job, 2.x version (being folded into core/fact_inventory_builder.py).

Computed available stock and days of supply per store and SKU directly from
synth_stage.stg_inventory_snapshot for the replenishment extract.  The refactor onto
FactInventoryBuildJob (RDE-1388) moved the logic; this copy was half converted to the
SparkJob API when the work was parked and has not been run since.
"""
from pyspark.sql import functions as F
from pyspark.sql import Window

from store_analytics.common.job_base import SparkJob
from store_analytics.common.table_registry import Tables

TRAILING_DAYS = 28
DEFAULT_LEAD_TIME_DAYS = 7
MAX_DAYS_OF_SUPPLY = 999.0


class InventoryPositionJob(SparkJob):
    """Available stock, stock-out flags and days of supply per store and SKU."""

    job_name = "build_inventory_position_v2"
    pipeline = "inventory_replenishment"
    input_tables = (Tables.STG_INVENTORY_SNAPSHOT, Tables.FACT_SALES_LINE, Tables.DIM_STORE, Tables.DIM_PRODUCT)
    output_tables = (Tables.FACT_INVENTORY_DAILY,)

    def load_snapshot(self):
        snapshot = self.read_table(Tables.STG_INVENTORY_SNAPSHOT, self.partition_filter("snapshot_dt"))
        return (snapshot
                .where(F.col("location_type") == "STORE")
                .withColumn("available_qty",
                            F.greatest(F.lit(0), F.col("on_hand_qty") - F.coalesce(F.col("reserved_qty"), F.lit(0))))
                .withColumn("is_stockout", F.col("available_qty") <= 0)
                .withColumn("is_below_safety", F.col("available_qty") < F.coalesce(F.col("safety_stock_qty"),
                                                                                   F.lit(0))))

    def trailing_units(self):
        start = self.run_date.toordinal() - TRAILING_DAYS
        start_dt = self.run_date.fromordinal(start).strftime("%Y-%m-%d")
        sales = self.read_table(Tables.FACT_SALES_LINE,
                                self.partition_range_filter("sale_dt", start_dt, self.run_date_str))
        return (sales.where(~F.col("is_return"))
                .groupBy("store_id", "sku_id")
                .agg((F.sum("qty") / F.lit(float(TRAILING_DAYS))).alias("avg_daily_units_28d")))

    def attach_keys(self, frame):
        stores = self.read_table(Tables.DIM_STORE).select("store_sk", "store_id")
        products = (self.read_table(Tables.DIM_PRODUCT).where(F.col("is_current"))
                    .select("product_sk", "sku_id", "unit_cost"))
        return (frame.join(F.broadcast(stores), "store_id", "left")
                .join(products, "sku_id", "left")
                .withColumn("store_sk", F.coalesce("store_sk", F.lit(-1)))
                .withColumn("product_sk", F.coalesce("product_sk", F.lit(-1))))

    def compute_days_of_supply(self, frame):
        rate = F.col("avg_daily_units_28d")
        return frame.withColumn(
            "days_of_supply",
            F.when(rate > 0, F.least(F.lit(MAX_DAYS_OF_SUPPLY), F.round(F.col("available_qty") / rate, 2)))
             .otherwise(F.lit(MAX_DAYS_OF_SUPPLY))
        )

    def rank_exposure(self, frame):
        # TODO(MO): exposure ranking moved to analytics/inventory_health.py, delete once the extract is gone
        window = Window.partitionBy("store_id").orderBy(F.col("inventory_value_cost").desc())
        return frame.withColumn("value_rank_in_store", F.row_number().over(window))

    def execute(self):
        snapshot = self.load_snapshot()
        units = self.trailing_units()
        frame = self.attach_keys(snapshot.join(units, ["store_id", "sku_id"], "left"))
        frame = frame.withColumn("inventory_value_cost",
                                 F.round(F.col("on_hand_qty") * F.coalesce(F.col("unit_cost"), F.lit(0)), 2)
        frame = self.compute_days_of_supply(frame.fillna({"avg_daily_units_28d": 0.0}))
        frame = self.rank_exposure(frame)
        frame = (frame.withColumn("load_ts", F.current_timestamp())
                 .withColumn("snapshot_dt", F.lit(self.run_date_str))
        # RDE-1388: write through FactInventoryBuildJob.write_inventory() once it accepts the frame
        self.write_table(frame, Tables.FACT_INVENTORY_DAILY, partition_cols=["snapshot_dt"])
        stats = frame.agg(F.count(F.lit(1)).alias("rows"),
                          F.sum(F.col("is_stockout").cast("int")).alias("stockouts")).collect()[0]
        return {"rows": stats["rows"], "stockouts": stats["stockouts"]}


if __name__ == "__main__":
    import sys
    sys.exit(InventoryPositionJob.main())
