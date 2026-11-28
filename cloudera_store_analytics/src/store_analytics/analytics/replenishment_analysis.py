"""
Replenishment analytics: inventory policy formulas, supplier performance, ABC/XYZ
classification and the weekly replenishment analysis export.

The formulas are the ones the supply chain team signed off in 2021 (RDE-1215):

* safety stock      ``z * sqrt(LT * sigma_d^2 + d^2 * sigma_LT^2)``
* reorder point     ``d * LT + safety stock`` (rounded up to whole units)
* order-up-to level ``d * (LT + review period) + safety stock``
* EOQ               ``sqrt(2 * D * S / (h * c))`` with D annual demand, S cost per order
                    line, h the annual holding cost rate and c the unit cost

where ``d`` is the average daily demand and ``LT`` the supplier lead time in days.  The
pure-Python versions are used by the notebooks and tests; ``inventory_health`` uses the
column versions (``*_col``) so the mart never needs a Python UDF for them.

Shipments are read straight from ``synth_stage.stg_shipments``: there is no core shipments
fact (known layer skip, see docs/known_defects_and_legacy.md).
"""
import collections
import datetime
import json
import logging
import math

from store_analytics.common import business_rules
from store_analytics.common.date_utils import add_days, format_date, parse_date
from store_analytics.common.job_base import SparkJob
from store_analytics.common.table_registry import Tables

LOG = logging.getLogger(__name__)

#: one-sided normal quantiles for the cycle service levels in use
SERVICE_LEVEL_Z = collections.OrderedDict([
    (0.80, 0.8416), (0.85, 1.0364), (0.90, 1.2816), (0.95, 1.6449),
    (0.975, 1.9600), (0.98, 2.0537), (0.99, 2.3263), (0.995, 2.5758),
])
DEFAULT_SERVICE_LEVEL = 0.95
DEFAULT_REVIEW_PERIOD_DAYS = 7
#: cost of raising one PO line (finance estimate FY2021, USD)
DEFAULT_ORDER_COST = 45.0
#: annual holding cost as a fraction of unit cost (capital + space + shrink)
DEFAULT_HOLDING_COST_RATE = 0.22
DEFAULT_LEAD_TIME_DAYS = business_rules.DEFAULT_LEAD_TIME_DAYS
DAYS_PER_YEAR = 364

ABC_A_MAX_SHARE = business_rules.ABC_A_MAX_SHARE
ABC_B_MAX_SHARE = business_rules.ABC_B_MAX_SHARE
XYZ_X_MAX_CV = business_rules.XYZ_X_MAX_CV
XYZ_Y_MAX_CV = business_rules.XYZ_Y_MAX_CV

#: supplier scorecard thresholds (fractions); config analytics.replenishment.* overrides
SCORECARD_DEFAULTS = {"red_late_rate": 0.20, "amber_late_rate": 0.10, "red_fill_rate": 0.90, "amber_fill_rate": 0.95,
                      "min_shipments": 5}


# ---------------------------------------------------------------------------------------
# policy formulas (pure Python)
# ---------------------------------------------------------------------------------------
def _num(value, default=None):
    if value is None:
        return default
    try:
        number = float(value)
    except (TypeError, ValueError):
        return default
    if math.isnan(number) or math.isinf(number):
        return default
    return number


def z_for_service_level(service_level):
    """Normal quantile for a cycle service level, interpolated between the table entries."""
    level = _num(service_level)
    if level is None or not 0.5 <= level < 1.0:
        raise ValueError("service level must be within [0.5, 1), got %r" % (service_level,))
    if level in SERVICE_LEVEL_Z:
        return SERVICE_LEVEL_Z[level]
    points = list(SERVICE_LEVEL_Z.items())
    if level < points[0][0]:
        # linear between 0.5 (z = 0) and the first table entry
        return points[0][1] * (level - 0.5) / (points[0][0] - 0.5)
    for (lo_level, lo_z), (hi_level, hi_z) in zip(points, points[1:]):
        if lo_level <= level <= hi_level:
            return lo_z + (hi_z - lo_z) * (level - lo_level) / (hi_level - lo_level)
    return points[-1][1]


def safety_stock(daily_demand_std, lead_time_days, service_level=DEFAULT_SERVICE_LEVEL, avg_daily_demand=0.0,
                 lead_time_std_days=0.0):
    """Safety stock in units (float); 0 without demand variability information."""
    sigma_d = _num(daily_demand_std, 0.0)
    lead = _num(lead_time_days, 0.0)
    if lead <= 0:
        lead = float(DEFAULT_LEAD_TIME_DAYS)
    demand = _num(avg_daily_demand, 0.0)
    sigma_lt = _num(lead_time_std_days, 0.0)
    variance = lead * sigma_d ** 2 + (demand ** 2) * (sigma_lt ** 2)
    if variance <= 0:
        return 0.0
    return z_for_service_level(service_level) * math.sqrt(variance)


def reorder_point(avg_daily_demand, lead_time_days, safety_stock_qty=0.0):
    """Reorder point in whole units (rounded up); ``None`` without a demand estimate."""
    demand = _num(avg_daily_demand)
    if demand is None or demand < 0:
        return None
    lead = _num(lead_time_days, 0.0)
    if lead <= 0:
        lead = float(DEFAULT_LEAD_TIME_DAYS)
    return int(math.ceil(demand * lead + max(_num(safety_stock_qty, 0.0), 0.0) - 1e-9))


def order_up_to_level(avg_daily_demand, lead_time_days, review_period_days=DEFAULT_REVIEW_PERIOD_DAYS,
                      safety_stock_qty=0.0):
    demand = _num(avg_daily_demand)
    if demand is None or demand < 0:
        return None
    lead = _num(lead_time_days, 0.0)
    if lead <= 0:
        lead = float(DEFAULT_LEAD_TIME_DAYS)
    cover = lead + max(_num(review_period_days, 0.0), 0.0)
    return int(math.ceil(demand * cover + max(_num(safety_stock_qty, 0.0), 0.0) - 1e-9))


def economic_order_qty(annual_demand, order_cost=DEFAULT_ORDER_COST, holding_cost_rate=DEFAULT_HOLDING_COST_RATE,
                       unit_cost=None):
    """Economic order quantity in whole units; ``None`` when any input is missing or not positive."""
    demand = _num(annual_demand)
    cost = _num(order_cost)
    rate = _num(holding_cost_rate)
    price = _num(unit_cost)
    if not demand or not cost or not rate or not price or min(demand, cost, rate, price) <= 0:
        return None
    return int(round(math.sqrt(2.0 * demand * cost / (rate * price))))


def recommended_order_qty(inventory_position, reorder_point_qty, order_up_to_qty, min_order_qty=None):
    """Units to order now: up to the order-up-to level once the position is at/below the ROP.

    The inventory position is on hand + on order + in transit - reserved.  A positive
    quantity is raised to the supplier's minimum order quantity.
    """
    position = _num(inventory_position, 0.0)
    rop = _num(reorder_point_qty)
    target = _num(order_up_to_qty)
    if rop is None or target is None or position > rop:
        return 0
    qty = int(math.ceil(max(target - position, 0.0)))
    moq = int(_num(min_order_qty, 0) or 0)
    if qty > 0 and moq > 0:
        qty = max(qty, moq)
    return qty


# ---------------------------------------------------------------------------------------
# column versions (used by analytics.inventory_health)
# ---------------------------------------------------------------------------------------
def _lead_time_col(lead_col):
    from pyspark.sql import functions as F
    lead = F.col(lead_col).cast("double") if isinstance(lead_col, str) else lead_col.cast("double")
    return F.when(lead.isNull() | (lead <= 0), F.lit(float(DEFAULT_LEAD_TIME_DAYS))).otherwise(lead)


def safety_stock_col(std_col, lead_col, service_level=DEFAULT_SERVICE_LEVEL):
    from pyspark.sql import functions as F
    z = z_for_service_level(service_level)
    sigma = F.coalesce(F.col(std_col).cast("double"), F.lit(0.0))
    return F.lit(z) * F.sqrt(_lead_time_col(lead_col) * sigma * sigma)


def reorder_point_col(daily_col, lead_col, safety_col):
    from pyspark.sql import functions as F
    demand = F.col(daily_col).cast("double")
    safety = F.greatest(F.coalesce(F.col(safety_col).cast("double"), F.lit(0.0)), F.lit(0.0))
    return F.when(demand.isNull() | (demand < 0), F.lit(None)).otherwise(
        F.ceil(demand * _lead_time_col(lead_col) + safety - F.lit(1e-9))).cast("int")


def order_up_to_col(daily_col, lead_col, safety_col, review_period_days=DEFAULT_REVIEW_PERIOD_DAYS):
    from pyspark.sql import functions as F
    demand = F.col(daily_col).cast("double")
    safety = F.greatest(F.coalesce(F.col(safety_col).cast("double"), F.lit(0.0)), F.lit(0.0))
    cover = _lead_time_col(lead_col) + F.lit(float(review_period_days))
    return F.when(demand.isNull() | (demand < 0), F.lit(None)).otherwise(
        F.ceil(demand * cover + safety - F.lit(1e-9))).cast("int")


def recommended_order_qty_col(position_col, rop_col, target_col, moq_col=None):
    from pyspark.sql import functions as F
    position = F.coalesce(F.col(position_col).cast("double"), F.lit(0.0))
    rop = F.col(rop_col)
    raw = F.ceil(F.greatest(F.col(target_col) - position, F.lit(0.0))).cast("int")
    if moq_col is not None:
        moq = F.coalesce(F.col(moq_col).cast("int"), F.lit(0))
        raw = F.when(raw > 0, F.greatest(raw, moq)).otherwise(raw)
    return F.when(rop.isNull() | F.col(target_col).isNull() | (position > rop), F.lit(0)).otherwise(raw).cast("int")


# ---------------------------------------------------------------------------------------
# supplier performance and classification (Spark)
# ---------------------------------------------------------------------------------------
def supplier_performance(shipments_df, as_of_date, days=90):
    """Fill rate, late rate and transit time per supplier over shipments of the last ``days``.

    Window: ``as_of - days < to_date(ship_ts) <= as_of``.  Fill rate = received / shipped
    units over closed (RECEIVED, PARTIAL) shipments; late rate = share of non-cancelled
    shipments that arrived (or are still open) after ``expected_arrival_date``.  Stage rows
    carry ``is_late`` already; it is recomputed only where NULL.  Output columns keep the
    ``_90d`` names of the inventory_health mart whatever ``days`` is (see ``window_days``).
    """
    from pyspark.sql import functions as F

    as_of = parse_date(as_of_date)
    start = as_of - datetime.timedelta(days=int(days) - 1)
    ship_date = F.to_date(F.col("ship_ts"))
    frame = shipments_df.where(ship_date.between(F.lit(format_date(start)).cast("date"),
                                                 F.lit(format_date(as_of)).cast("date")))
    status = F.upper(F.trim(F.col("shipment_status")))
    cancelled = status == F.lit("CANCELLED")
    closed = status.isin("RECEIVED", "PARTIAL")
    received_date = F.to_date(F.col("received_ts"))
    expected = F.col("expected_arrival_date").cast("date")
    late = F.coalesce(F.col("is_late"),
                      F.when(received_date.isNotNull(), received_date > expected)
                       .otherwise(F.lit(format_date(as_of)).cast("date") > expected))
    transit = F.coalesce(F.col("transit_days").cast("double"),
                         F.datediff(received_date, ship_date).cast("double"))
    perf = frame.groupBy("supplier_id").agg(
        F.count(F.lit(1)).alias("shipment_count_90d"),
        F.sum(cancelled.cast("int")).alias("cancelled_count_90d"),
        F.sum((~cancelled & ~closed).cast("int")).alias("open_shipment_count"),
        F.sum(F.when(closed, F.col("shipped_qty"))).alias("_shipped_closed"),
        F.sum(F.when(closed, F.coalesce(F.col("received_qty"), F.lit(0)))).alias("_received_closed"),
        F.avg(F.when(~cancelled, late.cast("double"))).alias("late_shipment_rate_90d"),
        F.avg(F.when(closed, transit)).alias("avg_transit_days_90d"),
        F.when(F.count(F.when(closed, transit)) > 1, F.stddev_samp(F.when(closed, transit)))
         .alias("std_transit_days_90d"),
    )
    return (perf.withColumn("avg_fill_rate_90d",
                            F.when(F.col("_shipped_closed") > 0,
                                   F.col("_received_closed") / F.col("_shipped_closed")))
                .withColumn("window_days", F.lit(int(days)))
                .drop("_shipped_closed", "_received_closed"))


def classify_abc_xyz(df, value_col, cv_col, partition_cols=None, key_cols=None):
    """Add ``cumulative_value_share``, ``abc_class``, ``xyz_class`` and ``abc_xyz``.

    ABC (BR-19) ranks rows by ``value_col`` descending within ``partition_cols`` (the whole
    frame when None; inventory_health ranks per store) and applies the 80 % / 95 % limits to
    the cumulative share of the rows ranked *above* each row, so the row that crosses a
    limit stays in the higher class and a dominant SKU is always A (with the inclusive
    share a store's 99 % seller came out C - RDE-2210).  Non-positive / NULL values are C.
    ``cumulative_value_share`` is the inclusive share.  XYZ (BR-20) classes the coefficient of variation in ``cv_col``: X <= 0.5,
    Y <= 1.0, Z above or unknown.  ``key_cols`` break ties (default store_id, sku_id when
    present) so reruns classify identically.
    """
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    parts = [F.col(c) for c in (partition_cols or [])]
    keys = list(key_cols) if key_cols is not None else [c for c in ("store_id", "sku_id") if c in df.columns]
    value = F.col(value_col).cast("double")
    positive = F.when(value > 0, value).otherwise(F.lit(0.0))
    total_w = Window.partitionBy(*parts)
    running_w = (Window.partitionBy(*parts)
                 .orderBy(F.desc_nulls_last(value_col), *[F.col(k) for k in keys])
                 .rowsBetween(Window.unboundedPreceding, Window.currentRow))
    frame = (df.withColumn("_abc_total", F.sum(positive).over(total_w))
               .withColumn("_abc_running", F.sum(positive).over(running_w)))
    share = F.when(F.col("_abc_total") > 0, F.col("_abc_running") / F.col("_abc_total"))
    share_above = F.when(F.col("_abc_total") > 0, (F.col("_abc_running") - positive) / F.col("_abc_total"))
    frame = frame.withColumn("cumulative_value_share", F.round(share, 6))
    abc = (F.when(value.isNull() | (value <= 0) | share_above.isNull(), F.lit("C"))
           .when(F.round(share_above, 6) <= F.lit(ABC_A_MAX_SHARE), F.lit("A"))
           .when(F.round(share_above, 6) <= F.lit(ABC_B_MAX_SHARE), F.lit("B"))
           .otherwise(F.lit("C")))
    cv = F.col(cv_col).cast("double")
    xyz = (F.when(cv.isNull() | F.isnan(cv), F.lit("Z"))
           .when(cv <= F.lit(XYZ_X_MAX_CV), F.lit("X"))
           .when(cv <= F.lit(XYZ_Y_MAX_CV), F.lit("Y"))
           .otherwise(F.lit("Z")))
    return (frame.withColumn("abc_class", abc)
                 .withColumn("xyz_class", xyz)
                 .withColumn("abc_xyz", F.concat(F.col("abc_class"), F.col("xyz_class")))
                 .drop("_abc_total", "_abc_running"))


def abc_xyz_matrix(df, value_col=None, partition_cols=()):
    """Positions (and optionally summed ``value_col``) per ABC x XYZ cell."""
    from pyspark.sql import functions as F

    aggs = [F.count(F.lit(1)).alias("positions")]
    if value_col:
        aggs.append(F.round(F.sum(F.col(value_col)), 2).alias("value_total"))
    keys = list(partition_cols) + ["abc_class", "xyz_class"]
    return df.groupBy(*keys).agg(*aggs).orderBy(*keys)


def supplier_scorecard(perf_df, suppliers_df, health_df=None, thresholds=None):
    """Supplier performance joined to DIM_SUPPLIER with a GREEN / AMBER / RED status."""
    from pyspark.sql import functions as F

    limits = dict(SCORECARD_DEFAULTS)
    limits.update(thresholds or {})
    card = perf_df.join(suppliers_df.select("supplier_id", "supplier_name", "lead_time_days", "min_order_qty",
                                            "rating", "rating_band", "active_flag"),
                        "supplier_id", "left")
    if health_df is not None:
        exposure = health_df.groupBy("supplier_id").agg(
            F.count(F.lit(1)).alias("positions"),
            F.sum((F.col("stockout_risk_band") == "CRITICAL").cast("int")).alias("critical_positions"),
            F.sum((F.col("stockout_risk_band") == "HIGH").cast("int")).alias("high_positions"),
            F.sum(F.coalesce(F.col("recommended_order_qty"), F.lit(0))).alias("units_to_order"))
        card = card.join(exposure, "supplier_id", "left")
    late = F.coalesce(F.col("late_shipment_rate_90d"), F.lit(0.0))
    fill = F.col("avg_fill_rate_90d")
    enough = F.col("shipment_count_90d") >= F.lit(int(limits["min_shipments"]))
    status = (F.when(~enough, F.lit("INSUFFICIENT_DATA"))
              .when((late >= F.lit(limits["red_late_rate"])) | (fill < F.lit(limits["red_fill_rate"])), F.lit("RED"))
              .when((late >= F.lit(limits["amber_late_rate"])) | (fill < F.lit(limits["amber_fill_rate"])),
                    F.lit("AMBER"))
              .otherwise(F.lit("GREEN")))
    observed_lead = F.col("avg_transit_days_90d")
    return (card.withColumn("scorecard_status", status)
                .withColumn("lead_time_gap_days",
                            F.round(observed_lead - F.col("lead_time_days").cast("double"), 1)))


# ---------------------------------------------------------------------------------------
# job
# ---------------------------------------------------------------------------------------
class ReplenishmentAnalysisJob(SparkJob):
    """Weekly replenishment analysis export: supplier scorecard, ABC/XYZ, order proposals, forecast accuracy."""

    job_name = "analysis_replenishment"
    pipeline = "inventory_replenishment"
    input_tables = (Tables.MART_INVENTORY_HEALTH, Tables.MART_DEMAND_FORECAST, Tables.FACT_SALES_LINE,
                    Tables.STG_SHIPMENTS, Tables.DIM_SUPPLIER, Tables.V_PRODUCT_CURRENT)
    output_tables = ()
    output_paths = ("hdfs:/data/synthmart/exports/replenishment_analysis",)
    spark_profile = "medium"

    EXPORT_NAME = "replenishment_analysis"

    def _setting(self, key, default):
        return self.config.get("analytics.replenishment.%s" % key, default)

    def execute(self):
        from pyspark.sql import functions as F

        health = self.read_table(Tables.MART_INVENTORY_HEALTH, self.partition_filter("snapshot_dt"))
        if not health.take(1):
            return self.skip("no inventory_health rows for %s" % self.run_date_str)
        health = self.persist(health)
        days = int(self.param("supplier_window_days", self._setting("supplier_window_days", 90), cast=int))
        eval_window_days = int(self.param("eval_window_days", self._setting("eval_window_days", 28), cast=int))

        products = self.read_table(Tables.V_PRODUCT_CURRENT,
                                   columns=["sku_id", "product_name", "category_cd", "dept_cd", "unit_cost"])
        suppliers = self.read_table(Tables.DIM_SUPPLIER)
        ship_start = add_days(self.run_date, -(days + 7))
        shipments = self.read_table(Tables.STG_SHIPMENTS,
                                    self.partition_range_filter("ship_dt", ship_start, self.run_date))

        perf = supplier_performance(shipments, self.run_date, days=days)
        thresholds = dict((k, self._setting(k, v)) for k, v in SCORECARD_DEFAULTS.items())
        scorecard = supplier_scorecard(perf, suppliers, health, thresholds)

        valued = (health.join(products.select("sku_id", "unit_cost"), "sku_id", "left")
                        .withColumn("on_hand_value", F.round(F.col("on_hand_qty").cast("double")
                                                             * F.col("unit_cost").cast("double"), 2)))
        matrix = abc_xyz_matrix(valued, value_col="on_hand_value")
        proposals = self.order_proposals(health, products, suppliers)
        accuracy = self.forecast_accuracy(products, eval_window_days)

        exports = collections.OrderedDict([
            ("supplier_scorecard", scorecard),
            ("abc_xyz_matrix", matrix),
            ("order_proposals", proposals),
            ("forecast_accuracy_by_category", accuracy),
        ])
        metrics = collections.OrderedDict()
        for name, frame in exports.items():
            frame = self.persist(frame)
            metrics["rows.%s" % name] = frame.count()
            self.write_export(name, frame)

        summary = self.summarize(scorecard, proposals, accuracy, metrics, eval_window_days)
        self.write_summary(summary)
        metrics["suppliers_red"] = summary["suppliers_red"]
        metrics["proposal_value_usd"] = summary["proposal_value_usd"]
        metrics["chain_forecast_wape"] = summary["chain_forecast_wape"]
        return metrics

    # -- building blocks -------------------------------------------------------------------
    def order_proposals(self, health, products, suppliers):
        """Positions with a recommended order, valued at cost, with the EOQ for comparison."""
        from pyspark.sql import functions as F

        order_cost = float(self._setting("order_cost", DEFAULT_ORDER_COST))
        holding_rate = float(self._setting("holding_cost_rate", DEFAULT_HOLDING_COST_RATE))
        lines = (health.where(F.col("recommended_order_qty") > 0)
                       .join(products.select("sku_id", "product_name", "unit_cost"), "sku_id", "left")
                       .join(suppliers.select("supplier_id", "supplier_name", "min_order_qty"), "supplier_id", "left"))
        annual_demand = F.col("forecast_units_next_4w") * F.lit(DAYS_PER_YEAR / 28.0)
        unit_cost = F.col("unit_cost").cast("double")
        eoq = F.when((annual_demand > 0) & (unit_cost > 0),
                     F.round(F.sqrt(F.lit(2.0 * order_cost) * annual_demand / (F.lit(holding_rate) * unit_cost))))
        return (lines.withColumn("eoq_units", eoq.cast("int"))
                     .withColumn("order_value_cost", F.round(F.col("recommended_order_qty") * unit_cost, 2))
                     .withColumn("eoq_gap_units", F.col("eoq_units") - F.col("recommended_order_qty"))
                     .withColumn("urgency", F.when(F.col("stockout_risk_band") == "CRITICAL", F.lit(1))
                                             .when(F.col("stockout_risk_band") == "HIGH", F.lit(2))
                                             .otherwise(F.lit(3)))
                     .select("supplier_id", "supplier_name", "store_id", "sku_id", "product_name", "category_cd",
                             "abc_class", "xyz_class", "stockout_risk_band", "urgency", "available_qty",
                             "days_of_supply", "reorder_point", "recommended_order_qty", "min_order_qty",
                             "eoq_units", "eoq_gap_units", "unit_cost", "order_value_cost",
                             "projected_stockout_date")
                     .orderBy("urgency", "supplier_id", "store_id", "sku_id"))

    def forecast_accuracy(self, products, eval_window_days):
        """Horizon-1 forecast vs actual weekly units per category over the evaluation window."""
        from pyspark.sql import functions as F
        from store_analytics.analytics.statistical_utils import forecast_accuracy_by_group

        window_start = add_days(self.run_date, -(eval_window_days - 1))
        forecasts = (self.read_table(Tables.MART_DEMAND_FORECAST,
                                     self.partition_range_filter("forecast_run_dt", add_days(window_start, -7),
                                                                 self.run_date))
                         .where(F.col("horizon_week") == 1)
                         .select("store_id", "sku_id", F.col("forecast_week_start_dt").alias("week_start_dt"),
                                 "forecast_units"))
        sales = (self.read_table(Tables.FACT_SALES_LINE,
                                 self.partition_range_filter("sale_dt", window_start, self.run_date),
                                 columns=["store_id", "sku_id", "qty", "is_return", "sale_dt"])
                     .where(~F.coalesce(F.col("is_return"), F.lit(False)))
                     .withColumn("_d", F.to_date(F.col("sale_dt")))
                     .withColumn("week_start_dt", F.date_format(F.expr("date_sub(_d, dayofweek(_d) - 1)"),
                                                                "yyyy-MM-dd"))
                     .groupBy("store_id", "sku_id", "week_start_dt")
                     .agg(F.sum("qty").cast("double").alias("actual_units")))
        paired = (forecasts.join(sales, ["store_id", "sku_id", "week_start_dt"], "left")
                           .withColumn("actual_units", F.coalesce(F.col("actual_units"), F.lit(0.0)))
                           .join(products.select("sku_id", "category_cd"), "sku_id", "left"))
        return forecast_accuracy_by_group(paired, "actual_units", "forecast_units", ["category_cd"],
                                          date_col="week_start_dt", as_of=self.run_date,
                                          eval_window_days=eval_window_days).orderBy("category_cd")

    def summarize(self, scorecard, proposals, accuracy, metrics, eval_window_days):
        from pyspark.sql import functions as F
        from store_analytics.analytics.statistical_utils import accuracy_status

        status_counts = dict((row["scorecard_status"], row["count"])
                             for row in scorecard.groupBy("scorecard_status").count().collect())
        totals = proposals.agg(F.count(F.lit(1)).alias("lines"),
                               F.sum("recommended_order_qty").alias("units"),
                               F.sum("order_value_cost").alias("value")).collect()[0]
        acc = accuracy.agg(F.sum("actual_total").alias("actual"),
                           F.sum(F.col("wape") * F.col("actual_total") / 100.0).alias("abs_err")).collect()[0]
        chain_wape = None
        if acc["actual"]:
            chain_wape = round(float(acc["abs_err"] or 0.0) / float(acc["actual"]) * 100.0, 2)
        target = self.config.get_float("business.kpi_targets.forecast_mape_pct", 28.0)
        return collections.OrderedDict([
            ("run_date", self.run_date_str),
            ("run_id", self.run_id),
            ("suppliers_red", int(status_counts.get("RED", 0))),
            ("suppliers_amber", int(status_counts.get("AMBER", 0))),
            ("suppliers_green", int(status_counts.get("GREEN", 0))),
            ("proposal_lines", int(totals["lines"] or 0)),
            ("proposal_units", int(totals["units"] or 0)),
            ("proposal_value_usd", round(float(totals["value"] or 0.0), 2)),
            ("eval_window_days", eval_window_days),
            ("chain_forecast_wape", chain_wape),
            ("forecast_wape_target", target),
            ("forecast_status", accuracy_status(chain_wape, target)),
            ("row_counts", dict(metrics)),
        ])

    # -- output ------------------------------------------------------------------------------
    def export_dir(self):
        return self.paths.export_dir(self.EXPORT_NAME, self.run_date)

    def write_export(self, name, frame):
        """One CSV (single part file, header) per export under the dated export directory."""
        target = "%s/%s" % (self.export_dir(), name)
        if self.dry_run:
            self.logger.info("[dry-run] not writing export %s", target)
            return target
        (frame.coalesce(1).write.mode("overwrite").option("header", "true")
              .option("timestampFormat", "yyyy-MM-dd HH:mm:ss").csv(self.paths.qualify(target)))
        self.logger.info("Exported %s to %s", name, target)
        return target

    def write_summary(self, summary):
        from store_analytics.common.hdfs_utils import HdfsClient
        target = "%s/_SUMMARY.json" % self.export_dir()
        HdfsClient(self.config, dry_run=self.dry_run).write_text(target, json.dumps(summary, indent=2, default=str))
        return target

