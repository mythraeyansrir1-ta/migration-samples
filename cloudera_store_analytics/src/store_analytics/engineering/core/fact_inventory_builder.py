"""
Inventory fact build: ``synth_core.fact_inventory_daily`` (partition ``snapshot_dt``).

Step ``core.fact_inventory`` of the inventory_replenishment pipeline.  The WMS pushes one
fixed-width snapshot per day, taken 04:00 UTC, i.e. the closing stock of the previous
business day (staged by sql/staging/stg_inventory_snapshot_load.hql).  For every store x SKU
position the build adds

* ``available_qty``      on hand minus units reserved for web orders (``compute_available``)
* ``avg_daily_units_28d`` trailing demand from fact_sales_line (``trailing_daily_units``)
* ``days_of_supply``     available / average daily units, capped at 999.99
                          (``compute_days_of_supply``, same rule as business_rules.days_of_supply)
* stock-out and safety-stock flags
* ``inventory_value_cost`` on hand valued at the current standard cost in USD
                          (``inventory_valuation``; finance values CAD stores in USD too)

Checks before writing: snapshot completeness against the active stores in dim_store,
negative stock (WMS sends negative on hand after mis-scans; clamped to 0 and counted) and
day-over-day swings against the previous fact partition.

The demand window ends the day before the snapshot date: the snapshot of D is the stock at
the end of D-1, so sales of D-1 are the last ones reflected in it.
"""
import collections
from decimal import Decimal

from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType

from store_analytics.common.business_rules import DAYS_OF_SUPPLY_CAP
from store_analytics.common.dataframe_utils import add_audit_columns, deduplicate, to_decimal
from store_analytics.common.date_utils import add_days, format_date, parse_date
from store_analytics.common.exceptions import DataQualityError, PartitionNotFoundError
from store_analytics.common.job_base import SparkJob
from store_analytics.common.table_registry import Tables
from store_analytics.engineering.core.surrogate_keys import UNKNOWN_SK, lookup_surrogate_key

MONEY = DecimalType(18, 2)
UNITS = DecimalType(12, 4)
DOS = DecimalType(10, 2)

DEFAULT_DEMAND_DAYS = 28
#: day-over-day change of on hand units above this share (and at least SWING_MIN_UNITS) is reported
SWING_PCT = 0.75
SWING_MIN_UNITS = 50
#: share of active stores that may be missing in a snapshot before the build fails
DEFAULT_MAX_MISSING_STORE_PCT = 2.0
STORE_LOCATION = "STORE"

FACT_INVENTORY_COLUMNS = (
    "store_sk", "store_id", "product_sk", "sku_id", "on_hand_qty", "on_order_qty", "in_transit_qty", "reserved_qty",
    "available_qty", "safety_stock_qty", "is_stockout", "is_below_safety", "inventory_value_cost",
    "avg_daily_units_28d", "days_of_supply", "load_ts", "snapshot_dt",
)
QTY_COLUMNS = ("on_hand_qty", "on_order_qty", "in_transit_qty", "reserved_qty", "safety_stock_qty")


def clean_snapshot(snapshot_df):
    """Store positions of one or more snapshots, one row per store x SKU x snapshot date.

    DC rows (``location_type`` DC) are dropped - the fact covers selling locations; DC stock
    is reported from the WMS directly.  Re-delivered snapshots keep the latest load.  NULL
    quantities become 0, negative quantities are clamped to 0 and flagged in
    ``negative_qty_flag`` so the metrics can count them.
    """
    stores_only = snapshot_df.where(
        F.upper(F.coalesce(F.trim(F.col("location_type")), F.lit(STORE_LOCATION))) == STORE_LOCATION)
    latest = deduplicate(stores_only, ["store_id", "sku_id", "snapshot_dt"], ["snapshot_ts", "load_ts"], keep="last")
    negative = None
    for name in QTY_COLUMNS:
        clause = F.coalesce(F.col(name).cast("int"), F.lit(0)) < 0
        negative = clause if negative is None else (negative | clause)
    cleaned = latest.withColumn("negative_qty_flag", negative)
    for name in QTY_COLUMNS:
        value = F.coalesce(F.col(name).cast("int"), F.lit(0))
        cleaned = cleaned.withColumn(name, F.when(value < 0, F.lit(0)).otherwise(value))
    return cleaned


def compute_available(snapshot_df):
    """``available_qty`` = on hand - reserved (web orders picked but not shipped), floored at 0.

    In transit and on order units are not available: they may arrive after the stock-out.
    Works on stage snapshots (used by the inventory EDA notebook) and on cleaned frames.
    """
    on_hand = F.coalesce(F.col("on_hand_qty").cast("int"), F.lit(0))
    reserved = F.coalesce(F.col("reserved_qty").cast("int"), F.lit(0))
    return snapshot_df.withColumn("available_qty", F.greatest(on_hand - reserved, F.lit(0)).cast("int"))


def trailing_daily_units(sales_df, as_of, days=DEFAULT_DEMAND_DAYS):
    """Average daily units sold per store x SKU in the ``days`` before ``as_of``.

    Window: ``[as_of - days, as_of - 1]`` on ``sale_dt``.  Only positive sale lines count -
    returns are not negative demand (they go back to stock and show up in on hand).  The sum
    is divided by the full window length, not by days with sales: a SKU sold on three days
    of 28 is a slow seller, not a fast one.  Result: store_id, sku_id, avg_daily_units_28d
    DECIMAL(12,4), units_in_window, last_sale_dt.
    """
    end = add_days(parse_date(as_of), -1)
    start = add_days(parse_date(as_of), -int(days))
    window = sales_df.where(F.col("sale_dt").between(format_date(start), format_date(end)) & (F.col("qty") > 0))
    totals = window.groupBy("store_id", "sku_id").agg(
        F.sum("qty").cast("bigint").alias("units_in_window"),
        F.max("sale_dt").alias("last_sale_dt"))
    average = F.round(F.col("units_in_window").cast("decimal(18,4)") / F.lit(int(days)), 4)
    return totals.withColumn("avg_daily_units_28d", average.cast(UNITS))


def compute_days_of_supply(df, cap=DAYS_OF_SUPPLY_CAP):
    """``days_of_supply`` = available / average daily units, 2 decimals, capped; NULL without demand."""
    ratio = F.round(F.col("available_qty").cast("decimal(18,4)") / F.col("avg_daily_units_28d"), 2)
    capped = F.least(ratio, F.lit(str(cap)).cast(DOS))
    return df.withColumn("days_of_supply",
                         F.when(F.col("avg_daily_units_28d") > 0, capped).otherwise(F.lit(None)).cast(DOS))


def flag_stock_status(df):
    """``is_stockout`` (nothing available) and ``is_below_safety`` (available below safety stock)."""
    return (df
            .withColumn("is_stockout", F.col("available_qty") <= 0)
            .withColumn("is_below_safety", F.col("available_qty") < F.coalesce(F.col("safety_stock_qty"), F.lit(0))))


def inventory_valuation(df, products_df):
    """``inventory_value_cost`` = on hand x current standard unit cost (USD), in cents.

    Uses the current dim_product version, not the version valid at the snapshot: finance
    revalues the whole stock at the new standard cost when a cost change is loaded.
    """
    costs = products_df.where(F.coalesce(F.col("is_current"), F.lit(True))).select(
        F.col("sku_id").alias("_v_sku_id"), F.col("unit_cost").alias("_v_unit_cost")).dropDuplicates(["_v_sku_id"])
    valued = df.join(F.broadcast(costs), F.col("sku_id") == F.col("_v_sku_id"), "left")
    value = to_decimal(F.col("_v_unit_cost") * F.col("on_hand_qty"), 18, 2)
    return valued.withColumn("inventory_value_cost", value).drop("_v_sku_id", "_v_unit_cost")


def attach_inventory_keys(df, stores_df, products_df):
    keyed = lookup_surrogate_key(df, stores_df, ["store_id"], ["store_id"], "store_sk", broadcast=True)
    return lookup_surrogate_key(keyed, products_df, ["sku_id"], ["sku_id"], "product_sk")


def missing_stores(snapshot_df, stores_df, snapshot_dt):
    """Active selling stores without a single position in the snapshot of ``snapshot_dt``."""
    active = stores_df.where(F.coalesce(F.col("is_active"), F.lit(True)) &
                             (F.col("open_date") <= F.lit(snapshot_dt).cast("date")) &
                             (F.col("close_date").isNull() | (F.col("close_date") > F.lit(snapshot_dt).cast("date"))))
    present = snapshot_df.where(F.col("snapshot_dt") == snapshot_dt).select("store_id").distinct()
    return active.select("store_id").join(present, "store_id", "left_anti")


def day_over_day_swings(current_df, previous_df, swing_pct=SWING_PCT, min_units=SWING_MIN_UNITS):
    """Positions whose on hand moved by more than ``swing_pct`` and ``min_units`` since the previous fact.

    Big swings are usually a WMS cycle count or a store transfer booked against the wrong
    store; the replenishment team checks the list before the order run.
    """
    previous = previous_df.select(F.col("store_id"), F.col("sku_id"),
                                  F.col("on_hand_qty").alias("prev_on_hand_qty"))
    joined = current_df.select("store_id", "sku_id", "on_hand_qty").join(previous, ["store_id", "sku_id"], "inner")
    delta = F.abs(F.col("on_hand_qty") - F.col("prev_on_hand_qty"))
    base = F.greatest(F.col("prev_on_hand_qty"), F.lit(1))
    return (joined.withColumn("delta_units", delta)
            .where((F.col("delta_units") >= int(min_units)) & (F.col("delta_units") / base > float(swing_pct))))


def build_inventory_fact(snapshot_df, sales_df, stores_df, products_df, snapshot_dt, demand_days=DEFAULT_DEMAND_DAYS):
    """Full transformation for one snapshot date (pure, used by the job and the tests)."""
    cleaned = clean_snapshot(snapshot_df.where(F.col("snapshot_dt") == snapshot_dt))
    positions = compute_available(cleaned)
    demand = trailing_daily_units(sales_df, snapshot_dt, days=demand_days)
    positions = positions.join(demand.select("store_id", "sku_id", "avg_daily_units_28d"), ["store_id", "sku_id"],
                               "left")
    positions = positions.withColumn("avg_daily_units_28d",
                                     F.coalesce(F.col("avg_daily_units_28d"), F.lit(0).cast(UNITS)))
    positions = compute_days_of_supply(positions)
    positions = flag_stock_status(positions)
    positions = inventory_valuation(positions, products_df)
    return attach_inventory_keys(positions, stores_df, products_df)


def finalize_inventory(df):
    return add_audit_columns(df).select(*FACT_INVENTORY_COLUMNS)


def uncovered_below_safety(fact_df):
    """Positions below safety stock whose inbound units (on order + in transit) do not close the gap.

    These are the ones the replenishment run must order today; positions already covered by
    an open PO are left alone to avoid double orders.
    """
    inbound = F.coalesce(F.col("on_order_qty"), F.lit(0)) + F.coalesce(F.col("in_transit_qty"), F.lit(0))
    gap = F.coalesce(F.col("safety_stock_qty"), F.lit(0)) - F.col("available_qty")
    return (fact_df.where(F.col("is_below_safety"))
            .withColumn("uncovered_units", gap - inbound)
            .where(F.col("uncovered_units") > 0))


def stock_kpis(fact_df):
    """Chain level stock KPIs of the built partition (for the run log and Graphite)."""
    row = fact_df.agg(
        F.count(F.lit(1)).alias("positions"),
        F.sum(F.col("is_stockout").cast("int")).alias("stockouts"),
        F.sum(F.col("is_below_safety").cast("int")).alias("below_safety"),
        F.sum("inventory_value_cost").alias("value_usd"),
        F.sum(F.when(F.col("days_of_supply") >= Decimal("999.99"), 1).otherwise(0)).alias("capped_dos"),
        F.sum(F.when(F.col("avg_daily_units_28d") == 0, 1).otherwise(0)).alias("no_demand"),
    ).collect()[0]
    positions = int(row["positions"] or 0)
    stockouts = int(row["stockouts"] or 0)
    return collections.OrderedDict([
        ("positions", positions),
        ("stockouts", stockouts),
        ("stockout_rate_pct", round(100.0 * stockouts / positions, 4) if positions else 0.0),
        ("below_safety", int(row["below_safety"] or 0)),
        ("inventory_value_usd", float(row["value_usd"] or 0)),
        ("capped_days_of_supply", int(row["capped_dos"] or 0)),
        ("positions_without_demand", int(row["no_demand"] or 0)),
    ])


class FactInventoryBuildJob(SparkJob):
    """Build the fact_inventory_daily partition of the run date's snapshot."""

    job_name = "build_fact_inventory"
    pipeline = "inventory_replenishment"
    input_tables = (
        Tables.STG_INVENTORY_SNAPSHOT,
        Tables.FACT_SALES_LINE,
        Tables.FACT_INVENTORY_DAILY,
        Tables.DIM_STORE,
        Tables.DIM_PRODUCT,
    )
    output_tables = (Tables.FACT_INVENTORY_DAILY,)
    spark_profile = "medium"

    def __init__(self, spark, config, run_date, dry_run=False, params=None):
        super(FactInventoryBuildJob, self).__init__(spark, config, run_date, dry_run=dry_run, params=params)
        self.snapshot_dt = format_date(self.param("snapshot_dt", self.run_date, cast="date"))
        self.demand_days = self.param("demand_days", DEFAULT_DEMAND_DAYS, cast=int)
        self.max_missing_store_pct = self.param("max_missing_store_pct", DEFAULT_MAX_MISSING_STORE_PCT, cast=float)

    def pre_checks(self):
        super(FactInventoryBuildJob, self).pre_checks()
        try:
            self.assert_partition_has_data(Tables.STG_INVENTORY_SNAPSHOT, "snapshot_dt", self.snapshot_dt)
        except PartitionNotFoundError:
            self.logger.error("No WMS snapshot staged for %s - is WMS_INV_SNAP late? (feed SLA 03:30 UTC)",
                              self.snapshot_dt)
            raise

    def check_completeness(self, snapshot, stores):
        missing = [r["store_id"] for r in missing_stores(snapshot, stores, self.snapshot_dt).collect()]
        active = stores.where(F.coalesce(F.col("is_active"), F.lit(True))).count()
        missing_pct = round(100.0 * len(missing) / active, 4) if active else 0.0
        self.add_metric("missing_stores", len(missing))
        self.add_metric("missing_store_pct", missing_pct)
        if missing:
            self.logger.warning("No positions for %d active store(s): %s", len(missing), ", ".join(sorted(missing)[:20]))
        if missing_pct > self.max_missing_store_pct:
            raise DataQualityError("%.2f%% of the active stores are missing in the %s snapshot (limit %.2f%%)"
                                   % (missing_pct, self.snapshot_dt, self.max_missing_store_pct),
                                   rule_id="FID_STORE_COMPLETENESS", details={"missing": sorted(missing)[:50]})
        return missing

    def check_swings(self, fact):
        previous_dt = format_date(add_days(parse_date(self.snapshot_dt), -1))
        previous = self.read_table(Tables.FACT_INVENTORY_DAILY, {"snapshot_dt": previous_dt},
                                   columns=["store_id", "sku_id", "on_hand_qty"])
        swings = day_over_day_swings(fact, previous)
        count = swings.count()
        self.add_metric("large_swings", count)
        if count:
            sample = swings.orderBy(F.col("delta_units").desc()).limit(5).collect()
            self.logger.warning("%d position(s) moved more than %d%% since %s, largest: %s", count,
                                int(SWING_PCT * 100), previous_dt,
                                ", ".join("%s/%s %+d" % (r["store_id"], r["sku_id"],
                                                         r["on_hand_qty"] - r["prev_on_hand_qty"]) for r in sample))
        return count

    def execute(self):
        snapshot = self.read_table(Tables.STG_INVENTORY_SNAPSHOT, {"snapshot_dt": self.snapshot_dt})
        demand_start = format_date(add_days(parse_date(self.snapshot_dt), -self.demand_days))
        demand_end = format_date(add_days(parse_date(self.snapshot_dt), -1))
        sales = self.read_table(Tables.FACT_SALES_LINE, "sale_dt BETWEEN '%s' AND '%s'" % (demand_start, demand_end),
                                columns=["store_id", "sku_id", "qty", "sale_dt"])
        stores = self.read_table(Tables.DIM_STORE)
        products = self.read_table(Tables.DIM_PRODUCT)

        self.check_completeness(snapshot, stores)
        fact = self.persist(build_inventory_fact(snapshot, sales, stores, products, self.snapshot_dt,
                                                 demand_days=self.demand_days))
        quality = fact.agg(
            F.sum(F.col("negative_qty_flag").cast("int")).alias("negative"),
            F.sum(F.when(F.col("store_sk") == UNKNOWN_SK, 1).otherwise(0)).alias("unknown_store"),
            F.sum(F.when(F.col("product_sk") == UNKNOWN_SK, 1).otherwise(0)).alias("unknown_product"),
            F.sum(F.when(F.col("inventory_value_cost").isNull(), 1).otherwise(0)).alias("unvalued"),
        ).collect()[0]
        for key in ("negative", "unknown_store", "unknown_product", "unvalued"):
            self.add_metric("positions_%s" % key, int(quality[key] or 0))
        if quality["unknown_store"]:
            raise DataQualityError("%d position(s) for store ids unknown to dim_store" % quality["unknown_store"],
                                   rule_id="FID_STORE_SK")
        if quality["negative"]:
            self.logger.warning("%d position(s) had negative quantities in the WMS snapshot (clamped to 0)",
                                quality["negative"])
        self.check_swings(fact)
        uncovered = uncovered_below_safety(fact)
        self.add_metric("uncovered_below_safety", uncovered.count())
        kpis = stock_kpis(fact)
        for key, value in kpis.items():
            self.add_metric(key, value)
        if kpis["positions"] == 0:
            return self.skip("snapshot %s has no store positions" % self.snapshot_dt)
        self.logger.info("Snapshot %s: %d positions, stock-out rate %.2f%%, %d below safety stock, %.0f USD on hand",
                         self.snapshot_dt, kpis["positions"], kpis["stockout_rate_pct"], kpis["below_safety"],
                         kpis["inventory_value_usd"])
        self.write_table(finalize_inventory(fact), Tables.FACT_INVENTORY_DAILY, partition_cols=["snapshot_dt"])
        return collections.OrderedDict([("snapshot_dt", self.snapshot_dt)])


if __name__ == "__main__":  # pragma: no cover
    import sys
    sys.exit(FactInventoryBuildJob.main())
