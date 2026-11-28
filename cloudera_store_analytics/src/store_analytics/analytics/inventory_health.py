"""
InventoryHealthJob - daily SKU x store inventory health mart (synth_mart.inventory_health).

One row per position of the day's inventory snapshot with:

* ABC class (26 weeks of net sales, ranked per store) and XYZ class (coefficient of
  variation of weekly units) - BR-19 / BR-20 via ``replenishment_analysis.classify_abc_xyz``
* days of supply, stock-out risk band (BR-15 / BR-16) and the projected stock-out date
* the next four weeks of forecast demand from the latest demand forecast run
* reorder point and recommended order quantity (safety stock at the configured cycle
  service level, order-up-to policy with a weekly review period, supplier MOQ)
* overstock and aged inventory flags
* supplier terms and 90-day supplier performance (fill rate, late shipment rate) read
  straight from synth_stage.stg_shipments (known layer skip - there is no core fact)

Demand basis for days of supply (RDE-2433, Jan 2024): the snapshot fact carries trailing
28-day average daily units.  Right after the holiday peak that window still contains peak
weeks and overstates demand; when trailing demand exceeds the forecast by more than
``forecast_dos_ratio_threshold`` (default 1.5x) the forecast daily rate is used instead.
Positions without trailing sales but with a forecast use the forecast as well.

Settings: ``analytics.inventory_health.*`` in the config, ``--param`` overrides (see
:data:`DEFAULTS`).  Consumers: reporting/inventory_exception_report.py,
sql/marts/impala_inventory_exceptions.sql, mart_exec_kpi_dashboard.hql.
"""
import collections
import datetime
import logging

from store_analytics.analytics import replenishment_analysis as repl
from store_analytics.common import business_rules
from store_analytics.common.date_utils import add_days, format_date
from store_analytics.common.exceptions import DataQualityError
from store_analytics.common.job_base import SparkJob
from store_analytics.common.table_registry import Tables

LOG = logging.getLogger(__name__)

DEFAULTS = collections.OrderedDict([
    ("max_forecast_age_days", 8),
    ("forecast_weeks", 4),
    ("variability_weeks", 26),
    ("service_level", repl.DEFAULT_SERVICE_LEVEL),
    ("review_period_days", repl.DEFAULT_REVIEW_PERIOD_DAYS),
    ("overstock_days", 120),
    ("aged_weeks", 8),
    ("forecast_dos_ratio_threshold", 1.5),
    ("projection_horizon_days", 90),
    ("supplier_window_days", 90),
    ("min_shipments_for_lead_time", 3),
])

DEMAND_BASIS_TRAILING = "TRAILING_28D"
DEMAND_BASIS_FORECAST = "FORECAST"
DEMAND_BASIS_NONE = "NONE"

MART_COLUMNS = ("store_id", "sku_id", "category_cd", "abc_class", "xyz_class", "on_hand_qty", "available_qty",
                "days_of_supply", "forecast_units_next_4w", "projected_stockout_date", "stockout_risk_band",
                "overstock_flag", "aged_inventory_flag", "reorder_point", "recommended_order_qty", "supplier_id",
                "supplier_lead_time_days", "avg_fill_rate_90d", "late_shipment_rate_90d", "load_ts", "snapshot_dt")
KEY_COLUMNS = ("store_id", "sku_id")


def _date_lit(value):
    from pyspark.sql import functions as F
    return F.lit(format_date(value)).cast("date")


# ---------------------------------------------------------------------------------------
# demand inputs
# ---------------------------------------------------------------------------------------
def latest_forecast_run(forecast_df, run_date, max_age_days):
    """Newest ``forecast_run_dt`` not after ``run_date`` and at most ``max_age_days`` old."""
    from pyspark.sql import functions as F

    oldest = add_days(run_date, -int(max_age_days))
    row = (forecast_df.where(F.col("forecast_run_dt").between(format_date(oldest), format_date(run_date)))
                      .agg(F.max("forecast_run_dt").alias("run_dt")).collect()[0])
    return row["run_dt"]


def forecast_next_weeks(forecast_df, forecast_run_dt, weeks=4):
    """Summed forecast units (and upper bound) of horizons 1..weeks per position."""
    from pyspark.sql import functions as F

    return (forecast_df.where((F.col("forecast_run_dt") == forecast_run_dt)
                              & F.col("horizon_week").between(1, int(weeks)))
                       .groupBy("store_id", "sku_id")
                       .agg(F.sum(F.greatest(F.col("forecast_units"), F.lit(0.0))).alias("forecast_units_next_4w"),
                            F.sum(F.greatest(F.col("forecast_upper"), F.lit(0.0))).alias("forecast_upper_next_4w"),
                            F.count(F.lit(1)).alias("forecast_weeks")))


def demand_variability(demand_df, run_date, weeks=26, aged_weeks=8):
    """Weekly demand statistics per position over the ``weeks`` before ``run_date``.

    Output: net_amt_window (ABC value), weeks_observed, units_mean_wk, units_std_wk,
    units_cv (XYZ), units_recent (units sold in the last ``aged_weeks`` weeks) and
    first_week_dt (first week the position appears in the window).
    """
    from pyspark.sql import functions as F

    start = add_days(run_date, -7 * int(weeks))
    recent_start = add_days(run_date, -7 * int(aged_weeks))
    window = demand_df.where(F.col("week_start_dt").between(format_date(start), format_date(run_date))
                             & (F.col("week_start_dt") < format_date(run_date)))
    units = F.coalesce(F.col("units_sold_wk").cast("double"), F.lit(0.0))
    stats = window.groupBy("store_id", "sku_id").agg(
        F.sum(F.coalesce(F.col("net_amt_wk").cast("double"), F.lit(0.0))).alias("net_amt_window"),
        F.count(F.lit(1)).alias("weeks_observed"),
        F.avg(units).alias("units_mean_wk"),
        F.when(F.count(F.lit(1)) > 1, F.stddev_samp(units)).alias("units_std_wk"),
        F.sum(F.when(F.col("week_start_dt") >= format_date(recent_start), units)).alias("units_recent"),
        F.min("week_start_dt").alias("first_week_dt"))
    return stats.withColumn("units_cv", F.when(F.col("units_mean_wk") > 0,
                                               F.col("units_std_wk") / F.col("units_mean_wk")))


def supplier_terms(suppliers_df, performance_df, min_shipments=3):
    """Effective lead time, MOQ and 90-day performance per supplier.

    The effective lead time is the ERP lead time, raised to the observed average transit
    time when the supplier had at least ``min_shipments`` shipments in the window (the ERP
    figures are maintained by hand and lag behind reality).
    """
    from pyspark.sql import functions as F

    base = suppliers_df.select("supplier_id", "lead_time_days", "min_order_qty")
    joined = base.join(performance_df, "supplier_id", "left")
    erp_lead = F.when(F.col("lead_time_days").isNull() | (F.col("lead_time_days") <= 0),
                      F.lit(repl.DEFAULT_LEAD_TIME_DAYS)).otherwise(F.col("lead_time_days"))
    observed = F.when(F.col("shipment_count_90d") >= F.lit(int(min_shipments)),
                      F.ceil(F.col("avg_transit_days_90d")))
    return joined.select(
        "supplier_id",
        F.greatest(erp_lead, F.coalesce(observed, erp_lead)).cast("int").alias("supplier_lead_time_days"),
        F.col("min_order_qty").cast("int").alias("min_order_qty"),
        F.col("avg_fill_rate_90d"),
        F.col("late_shipment_rate_90d"),
    )


# ---------------------------------------------------------------------------------------
# column rules
# ---------------------------------------------------------------------------------------
def choose_daily_demand(df, ratio_threshold=1.5):
    """Add ``daily_demand`` and ``demand_basis`` (see module docstring, RDE-2433)."""
    from pyspark.sql import functions as F

    trailing = F.col("avg_daily_units_28d").cast("double")
    forecast = F.col("forecast_units_next_4w").cast("double") / F.lit(28.0)
    has_trailing = trailing.isNotNull() & (trailing > 0)
    has_forecast = forecast.isNotNull() & (forecast > 0)
    if ratio_threshold:
        inflated = has_trailing & has_forecast & (trailing / forecast > F.lit(float(ratio_threshold)))
    else:
        inflated = F.lit(False)
    basis = (F.when(inflated, F.lit(DEMAND_BASIS_FORECAST))
              .when(has_trailing, F.lit(DEMAND_BASIS_TRAILING))
              .when(has_forecast, F.lit(DEMAND_BASIS_FORECAST))
              .otherwise(F.lit(DEMAND_BASIS_NONE)))
    df = df.withColumn("demand_basis", basis)
    return df.withColumn("daily_demand", F.when(F.col("demand_basis") == DEMAND_BASIS_FORECAST, forecast)
                                          .when(F.col("demand_basis") == DEMAND_BASIS_TRAILING, trailing))


def days_of_supply_col(available_col, daily_col):
    """BR-15 as a column: available / daily demand, 2 decimals, capped at 999.99, NULL without demand."""
    from pyspark.sql import functions as F

    available = F.greatest(F.coalesce(F.col(available_col).cast("double"), F.lit(0.0)), F.lit(0.0))
    daily = F.col(daily_col).cast("double")
    raw = F.round(available / daily, 2)
    capped = F.least(raw, F.lit(float(business_rules.DAYS_OF_SUPPLY_CAP)))
    return F.when(daily.isNull() | (daily <= 0), F.lit(None)).otherwise(capped).cast("decimal(10,2)")


def stockout_risk_band_col(dos_col, lead_col):
    """BR-16 as a column (keep in step with business_rules.stockout_risk_band)."""
    from pyspark.sql import functions as F

    lead = F.col(lead_col).cast("double")
    lead = F.when(lead.isNull() | (lead <= 0), F.lit(float(business_rules.DEFAULT_LEAD_TIME_DAYS))).otherwise(lead)
    dos = F.col(dos_col).cast("double")
    return (F.when(dos.isNull(), F.lit("LOW"))
             .when((dos <= 0) | (dos < lead * 0.5), F.lit("CRITICAL"))
             .when(dos < lead, F.lit("HIGH"))
             .when(dos < lead * 2, F.lit("MEDIUM"))
             .otherwise(F.lit("LOW")))


def projected_stockout_date_col(run_date, dos_col, horizon_days=90):
    """``run_date + floor(days_of_supply)`` when that falls inside the horizon, else NULL."""
    from pyspark.sql import functions as F

    dos = F.col(dos_col).cast("double")
    projected = F.expr("date_add(to_date('{d}'), cast(floor(`{c}`) as int))".format(d=format_date(run_date),
                                                                                   c=dos_col))
    return F.when(dos.isNotNull() & (dos < F.lit(float(horizon_days))), projected).cast("date")


def add_replenishment(df, service_level=repl.DEFAULT_SERVICE_LEVEL, review_period_days=repl.DEFAULT_REVIEW_PERIOD_DAYS):
    """Safety stock, reorder point, inventory position and recommended order quantity.

    Statistical safety stock uses the weekly unit standard deviation scaled to days
    (sigma_wk / sqrt(7)); the WMS safety stock on the snapshot is a floor.
    """
    from pyspark.sql import functions as F

    frame = df.withColumn("_daily_std", F.col("units_std_wk").cast("double") / F.sqrt(F.lit(7.0)))
    frame = frame.withColumn("_stat_safety", repl.safety_stock_col("_daily_std", "supplier_lead_time_days",
                                                                   service_level))
    frame = frame.withColumn("_safety", F.greatest(F.coalesce(F.col("safety_stock_qty").cast("double"), F.lit(0.0)),
                                                   F.coalesce(F.col("_stat_safety"), F.lit(0.0))))
    frame = (frame.withColumn("reorder_point",
                              repl.reorder_point_col("daily_demand", "supplier_lead_time_days", "_safety"))
                  .withColumn("_order_up_to",
                              repl.order_up_to_col("daily_demand", "supplier_lead_time_days", "_safety",
                                                   review_period_days))
                  .withColumn("_inventory_position",
                              F.coalesce(F.col("on_hand_qty"), F.lit(0)) + F.coalesce(F.col("on_order_qty"), F.lit(0))
                              + F.coalesce(F.col("in_transit_qty"), F.lit(0))
                              - F.coalesce(F.col("reserved_qty"), F.lit(0))))
    frame = frame.withColumn("recommended_order_qty",
                             repl.recommended_order_qty_col("_inventory_position", "reorder_point", "_order_up_to",
                                                            "min_order_qty"))
    return frame.drop("_daily_std", "_stat_safety")


def add_inventory_flags(df, overstock_days=120, aged_weeks=8):
    """``overstock_flag``: days of supply beyond ``overstock_days``, or stock without any
    demand signal.  ``aged_inventory_flag``: stock on hand, at least ``aged_weeks`` weeks of
    history and no units sold in the last ``aged_weeks`` weeks."""
    from pyspark.sql import functions as F

    on_hand = F.coalesce(F.col("on_hand_qty"), F.lit(0))
    dos = F.col("days_of_supply").cast("double")
    no_signal = F.col("daily_demand").isNull() & (on_hand > 0) & (F.coalesce(F.col("weeks_observed"), F.lit(0)) > 0)
    overstock = (dos > F.lit(float(overstock_days))) | no_signal
    aged = ((on_hand > 0) & (F.coalesce(F.col("weeks_observed"), F.lit(0)) >= F.lit(int(aged_weeks)))
            & (F.coalesce(F.col("units_recent"), F.lit(0.0)) <= 0))
    return (df.withColumn("overstock_flag", F.coalesce(overstock, F.lit(False)))
              .withColumn("aged_inventory_flag", F.coalesce(aged, F.lit(False))))


# ---------------------------------------------------------------------------------------
# checks and summaries
# ---------------------------------------------------------------------------------------
def reconcile_days_of_supply(health_df, inventory_df, tolerance=0.01):
    """Positions on the trailing basis whose days of supply differ from the snapshot fact.

    Both sides implement BR-15 (core/fact_inventory_builder.py and this module); a
    difference means one of them drifted.  Returns ``(checked, mismatched, sample)``.
    """
    from pyspark.sql import functions as F

    fact = inventory_df.select("store_id", "sku_id", F.col("days_of_supply").alias("_fact_dos"))
    joined = (health_df.where(F.col("demand_basis") == DEMAND_BASIS_TRAILING)
                       .select("store_id", "sku_id", "days_of_supply")
                       .join(fact, list(KEY_COLUMNS), "inner"))
    diff = F.abs(F.coalesce(F.col("days_of_supply").cast("double"), F.lit(-1.0))
                 - F.coalesce(F.col("_fact_dos").cast("double"), F.lit(-1.0)))
    flagged = joined.withColumn("_mismatch", diff > F.lit(float(tolerance)))
    totals = flagged.agg(F.count(F.lit(1)).alias("checked"),
                         F.sum(F.col("_mismatch").cast("int")).alias("mismatched")).collect()[0]
    sample = [(r["store_id"], r["sku_id"], r["days_of_supply"], r["_fact_dos"])
              for r in flagged.where(F.col("_mismatch")).limit(5).collect()]
    return int(totals["checked"] or 0), int(totals["mismatched"] or 0), sample


def category_exceptions(health_df, top_n=10):
    """Exception counts per category, worst first (collected; at most ~25 categories).

    Feeds the job log and the ``exceptions_by_category`` audit metric that the supply chain
    stand-up dashboard reads, so the inventory exception report is not needed for a glance.
    """
    from pyspark.sql import functions as F

    band = F.col("stockout_risk_band")
    rows = (health_df.groupBy("category_cd")
                     .agg(F.count(F.lit(1)).alias("positions"),
                          F.sum((band == "CRITICAL").cast("int")).alias("critical"),
                          F.sum((band == "HIGH").cast("int")).alias("high"),
                          F.sum(F.col("overstock_flag").cast("int")).alias("overstock"),
                          F.sum(F.col("aged_inventory_flag").cast("int")).alias("aged"))
                     .withColumn("critical_pct", F.round(F.col("critical") / F.col("positions") * 100, 2))
                     .orderBy(F.col("critical").desc(), F.col("high").desc(), F.col("category_cd"))
                     .limit(int(top_n))
                     .collect())
    return [collections.OrderedDict([("category_cd", r["category_cd"]), ("positions", int(r["positions"])),
                                     ("critical", int(r["critical"] or 0)), ("high", int(r["high"] or 0)),
                                     ("overstock", int(r["overstock"] or 0)), ("aged", int(r["aged"] or 0)),
                                     ("critical_pct", float(r["critical_pct"] or 0.0))])
            for r in rows]


# ---------------------------------------------------------------------------------------
# assembly
# ---------------------------------------------------------------------------------------
def build_inventory_health(inventory_df, forecast_4w_df, variability_df, products_df, terms_df, run_date,
                           settings=None):
    """Assemble the mart frame (``MART_COLUMNS`` minus load_ts) from prepared inputs."""
    from pyspark.sql import functions as F

    cfg = dict(DEFAULTS)
    cfg.update(settings or {})
    positions = inventory_df.select("store_id", "sku_id", "on_hand_qty", "on_order_qty", "in_transit_qty",
                                    "reserved_qty", "available_qty", "safety_stock_qty", "avg_daily_units_28d")
    frame = (positions.join(products_df.select("sku_id", "category_cd", "supplier_id"), "sku_id", "left")
                      .join(forecast_4w_df, ["store_id", "sku_id"], "left")
                      .join(variability_df, ["store_id", "sku_id"], "left")
                      .join(F.broadcast(terms_df), "supplier_id", "left"))
    frame = frame.withColumn("supplier_lead_time_days",
                             F.coalesce(F.col("supplier_lead_time_days"),
                                        F.lit(repl.DEFAULT_LEAD_TIME_DAYS)).cast("int"))
    frame = repl.classify_abc_xyz(frame, "net_amt_window", "units_cv", partition_cols=["store_id"])
    frame = choose_daily_demand(frame, cfg["forecast_dos_ratio_threshold"])
    frame = frame.withColumn("days_of_supply", days_of_supply_col("available_qty", "daily_demand"))
    frame = frame.withColumn("stockout_risk_band", stockout_risk_band_col("days_of_supply", "supplier_lead_time_days"))
    frame = frame.withColumn("projected_stockout_date",
                             projected_stockout_date_col(run_date, "days_of_supply", cfg["projection_horizon_days"]))
    frame = add_replenishment(frame, cfg["service_level"], cfg["review_period_days"])
    frame = add_inventory_flags(frame, cfg["overstock_days"], cfg["aged_weeks"])
    return frame.select(
        "store_id", "sku_id", "category_cd", "abc_class", "xyz_class",
        F.col("on_hand_qty").cast("int").alias("on_hand_qty"),
        F.col("available_qty").cast("int").alias("available_qty"),
        "days_of_supply",
        F.col("forecast_units_next_4w").cast("double").alias("forecast_units_next_4w"),
        "projected_stockout_date", "stockout_risk_band", "overstock_flag", "aged_inventory_flag",
        "reorder_point", "recommended_order_qty", "supplier_id", "supplier_lead_time_days",
        F.round(F.col("avg_fill_rate_90d"), 4).cast("decimal(7,4)").alias("avg_fill_rate_90d"),
        F.round(F.col("late_shipment_rate_90d"), 4).cast("decimal(7,4)").alias("late_shipment_rate_90d"),
        "demand_basis",
        F.lit(format_date(run_date)).alias("snapshot_dt"),
    )


class InventoryHealthJob(SparkJob):
    """Daily SKU x store inventory health, stock-out risk and replenishment recommendation."""

    job_name = "mart_inventory_health"
    pipeline = "inventory_replenishment"
    input_tables = (Tables.FACT_INVENTORY_DAILY, Tables.MART_DEMAND_FORECAST, Tables.FEAT_PRODUCT_DEMAND,
                    Tables.V_PRODUCT_CURRENT, Tables.DIM_SUPPLIER, Tables.STG_SHIPMENTS)
    output_tables = (Tables.MART_INVENTORY_HEALTH,)
    spark_profile = "large"

    def settings(self):
        values = collections.OrderedDict()
        for key, default in DEFAULTS.items():
            configured = self.config.get("analytics.inventory_health.%s" % key, default)
            cast = float if isinstance(default, float) else int
            values[key] = self.param(key, configured, cast=cast)
        return values

    def pre_checks(self):
        super(InventoryHealthJob, self).pre_checks()
        self.assert_partition_has_data(Tables.FACT_INVENTORY_DAILY, "snapshot_dt")

    def load_forecast(self, cfg):
        """Next-4-week forecast of the newest usable run, or an empty frame (with a warning)."""
        start = add_days(self.run_date, -int(cfg["max_forecast_age_days"]))
        forecasts = self.read_table(Tables.MART_DEMAND_FORECAST,
                                    self.partition_range_filter("forecast_run_dt", start, self.run_date),
                                    columns=["store_id", "sku_id", "horizon_week", "forecast_units", "forecast_upper",
                                             "forecast_run_dt"])
        run_dt = latest_forecast_run(forecasts, self.run_date, cfg["max_forecast_age_days"])
        if run_dt is None:
            self.logger.warning("No demand forecast run within %s days of %s; days of supply use trailing demand only",
                                cfg["max_forecast_age_days"], self.run_date_str)
            return forecast_next_weeks(forecasts.limit(0), "", cfg["forecast_weeks"]), None
        age = (self.run_date - datetime.datetime.strptime(run_dt, "%Y-%m-%d").date()).days
        if age > 7:
            self.logger.warning("Using demand forecast run %s (%d days old)", run_dt, age)
        return forecast_next_weeks(forecasts, run_dt, cfg["forecast_weeks"]), run_dt

    def execute(self):
        from pyspark.sql import functions as F

        cfg = self.settings()
        self.logger.info("Inventory health settings: %s", dict(cfg))
        inventory = self.read_table(Tables.FACT_INVENTORY_DAILY, self.partition_filter("snapshot_dt"))
        forecast_4w, forecast_run_dt = self.load_forecast(cfg)

        demand_start = add_days(self.run_date, -7 * int(cfg["variability_weeks"]))
        demand = self.read_table(Tables.FEAT_PRODUCT_DEMAND,
                                 self.partition_range_filter("week_start_dt", demand_start, self.run_date),
                                 columns=["store_id", "sku_id", "units_sold_wk", "net_amt_wk", "week_start_dt"])
        variability = demand_variability(demand, self.run_date, cfg["variability_weeks"], cfg["aged_weeks"])

        products = self.read_table(Tables.V_PRODUCT_CURRENT, columns=["sku_id", "category_cd", "supplier_id"])
        suppliers = self.read_table(Tables.DIM_SUPPLIER)
        ship_start = add_days(self.run_date, -(int(cfg["supplier_window_days"]) + 7))
        shipments = self.read_table(Tables.STG_SHIPMENTS,
                                    self.partition_range_filter("ship_dt", ship_start, self.run_date))
        performance = repl.supplier_performance(shipments, self.run_date, days=cfg["supplier_window_days"])
        terms = supplier_terms(suppliers, performance, cfg["min_shipments_for_lead_time"])

        health = build_inventory_health(inventory, forecast_4w, variability, products, terms, self.run_date, cfg)
        health = self.persist(health.withColumn("load_ts", F.current_timestamp()))
        self.check_unique_positions(health)
        metrics = self.collect_metrics(health)
        metrics["forecast_run_dt"] = forecast_run_dt
        checked, mismatched, sample = reconcile_days_of_supply(health, inventory)
        metrics["dos_reconciled_positions"] = checked
        metrics["dos_mismatched_positions"] = mismatched
        if mismatched:
            self.logger.warning("%d of %d trailing-basis positions differ from fact_inventory_daily.days_of_supply "
                                "(BR-15 drift?), e.g. %s", mismatched, checked, sample)
        exceptions = category_exceptions(health)
        metrics["exceptions_by_category"] = exceptions
        for entry in exceptions[:5]:
            self.logger.info("Category %s: %d CRITICAL, %d HIGH, %d overstock, %d aged of %d positions",
                             entry["category_cd"], entry["critical"], entry["high"], entry["overstock"],
                             entry["aged"], entry["positions"])
        self.write_table(health.drop("demand_basis"), Tables.MART_INVENTORY_HEALTH)
        target = self.config.get_float("business.kpi_targets.stockout_rate_pct", 4.0)
        if metrics["stockout_rate_pct"] is not None and metrics["stockout_rate_pct"] > target:
            self.logger.warning("Stock-out rate %.2f%% above the %.1f%% target", metrics["stockout_rate_pct"], target)
        return metrics

    def check_unique_positions(self, health):
        from pyspark.sql import functions as F

        duplicates = health.groupBy(*KEY_COLUMNS).count().where(F.col("count") > 1)
        sample = duplicates.limit(5).collect()
        if sample:
            raise DataQualityError("duplicate store/sku positions in inventory_health for %s" % self.run_date_str,
                                   rule_id="MART_INVENTORY_HEALTH_PK",
                                   details={"sample": ["%s/%s" % (r["store_id"], r["sku_id"]) for r in sample]})

    def collect_metrics(self, health):
        from pyspark.sql import functions as F

        band = F.col("stockout_risk_band")
        row = health.agg(
            F.count(F.lit(1)).alias("positions"),
            F.sum((F.col("available_qty") <= 0).cast("int")).alias("stockouts"),
            F.sum((band == "CRITICAL").cast("int")).alias("critical"),
            F.sum((band == "HIGH").cast("int")).alias("high"),
            F.sum(F.col("overstock_flag").cast("int")).alias("overstock"),
            F.sum(F.col("aged_inventory_flag").cast("int")).alias("aged"),
            F.sum(F.col("forecast_units_next_4w").isNotNull().cast("int")).alias("with_forecast"),
            F.sum((F.col("demand_basis") == DEMAND_BASIS_FORECAST).cast("int")).alias("forecast_basis"),
            F.sum((F.col("recommended_order_qty") > 0).cast("int")).alias("orders"),
            F.sum(F.coalesce(F.col("recommended_order_qty"), F.lit(0))).alias("order_units"),
        ).collect()[0]
        positions = int(row["positions"] or 0)

        def pct(value):
            return round(100.0 * float(value or 0) / positions, 4) if positions else None

        return collections.OrderedDict([
            ("positions", positions),
            ("stockout_positions", int(row["stockouts"] or 0)),
            ("stockout_rate_pct", pct(row["stockouts"])),
            ("critical_positions", int(row["critical"] or 0)),
            ("high_positions", int(row["high"] or 0)),
            ("overstock_positions", int(row["overstock"] or 0)),
            ("aged_positions", int(row["aged"] or 0)),
            ("forecast_coverage_pct", pct(row["with_forecast"])),
            ("forecast_basis_positions", int(row["forecast_basis"] or 0)),
            ("orders_recommended", int(row["orders"] or 0)),
            ("units_recommended", int(row["order_units"] or 0)),
        ])
