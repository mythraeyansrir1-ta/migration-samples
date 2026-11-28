"""
Executive KPI dashboard -- synth_mart.exec_kpi_dashboard.

The KPI values themselves come from two SQL files run through ``SqlRunner.query_file``:

* ``sql/marts/mart_exec_kpi_dashboard.hql`` -- SALES, MARGIN, CATEGORY, INVENTORY, CUSTOMER,
  PROMO and STORE groups from the marts and store performance features;
* ``sql/marts/mart_demand_forecast_accuracy.hql`` -- FORECAST (region level) and
  FORECAST_CATEGORY (drill-down) rows.

Both return ``kpi_group, kpi_name, region_cd, channel, kpi_value, kpi_value_ly, kpi_detail``.
This job adds what does not belong in SQL: the targets (``business.kpi_targets`` plus
optional per-region overrides in ``exec_kpi.target_overrides``), variance to target, YoY
change, the RAG status, presentation metadata from :data:`KPI_DEFINITIONS` (merged into
``kpi_detail``), completeness checks on the headline KPIs and ``load_ts``.  The result is
written to partition ``report_dt`` and served through the Impala view v_exec_kpi_latest to
the dashboard export (reporting/exec_dashboard_export.py) and Tableau.

History:
    2020-02  DL   first version, KPIs inserted by the HQL itself (RDE-571)
    2021-06  KM   HQL reduced to a SELECT, targets from config, RAG in Python (RDE-1210)
    2022-08  DL   forecast accuracy rows (RDE-1702)
    2023-02  HW   STORE group, headline completeness check -> PARTIAL (RDE-1874)
"""
import collections
import datetime
import logging

from pyspark.sql import functions as F
from pyspark.sql import types as T

from store_analytics.common.constants import STATUS_PARTIAL
from store_analytics.common.exceptions import ConfigError, DataQualityError
from store_analytics.common.job_base import SparkJob
from store_analytics.common.table_registry import Tables

LOGGER = logging.getLogger(__name__)

KPI_SQL_FILE = "marts/mart_exec_kpi_dashboard.hql"
FORECAST_SQL_FILE = "marts/mart_demand_forecast_accuracy.hql"
KPI_SQL_FILES = (KPI_SQL_FILE, FORECAST_SQL_FILE)

BASE_COLUMNS = ("kpi_group", "kpi_name", "region_cd", "channel", "kpi_value", "kpi_value_ly", "kpi_detail")
OUTPUT_COLUMNS = ("kpi_group", "kpi_name", "region_cd", "channel", "kpi_value", "kpi_value_ly", "kpi_target",
                  "variance_to_target_pct", "yoy_change_pct", "status_rag", "kpi_detail", "load_ts", "report_dt")

DEFAULT_AMBER_TOLERANCE = 0.05
ALL = "ALL"
#: days of earlier dashboards used for RED streaks and day-over-day checks
DEFAULT_HISTORY_DAYS = 14
#: day-over-day moves of a chain-level KPI beyond these limits are logged for the on-call engineer
JUMP_LIMIT_PP = 10.0
JUMP_LIMIT_RELATIVE_PCT = 50.0
KEY_COLUMNS = ("kpi_group", "kpi_name", "region_cd", "channel", "drill_key")

#: unit: AMT (money, base currency basis of the source mart), PCT (0-100), CNT, RATIO, DAYS
KpiDefinition = collections.namedtuple(
    "KpiDefinition", "group label unit higher_is_better target_key amber_tolerance headline")


def _kpi(group, label, unit, higher_is_better=True, target_key=None, amber_tolerance=DEFAULT_AMBER_TOLERANCE,
         headline=False):
    return KpiDefinition(group, label, unit, higher_is_better, target_key, amber_tolerance, headline)


KPI_DEFINITIONS = collections.OrderedDict([
    # -- SALES (fiscal period to date, daily_store_sales)
    ("net_sales_amt", _kpi("SALES", "Net sales PTD", "AMT", headline=True)),
    ("net_sales_growth_pct", _kpi("SALES", "Comp net sales growth vs LY", "PCT",
                                  target_key="net_sales_growth_pct", amber_tolerance=0.30, headline=True)),
    ("gross_margin_pct", _kpi("SALES", "Gross margin %", "PCT", target_key="gross_margin_pct",
                              amber_tolerance=0.03, headline=True)),
    ("loyalty_penetration_pct", _kpi("SALES", "Loyalty penetration", "PCT", target_key="loyalty_penetration_pct",
                                     headline=True)),
    ("return_rate_pct", _kpi("SALES", "Return rate", "PCT", higher_is_better=False, target_key="return_rate_pct",
                             amber_tolerance=0.10)),
    ("promo_sales_pct", _kpi("SALES", "Promo sales share", "PCT")),
    ("avg_ticket", _kpi("SALES", "Average ticket", "AMT")),
    # -- MARGIN (last closed fiscal period, margin_summary)
    ("finance_gross_margin_pct", _kpi("MARGIN", "Gross margin % (finance)", "PCT", target_key="gross_margin_pct",
                                      amber_tolerance=0.03)),
    ("net_margin_pct", _kpi("MARGIN", "Net margin %", "PCT")),
    ("promo_funding_pct", _kpi("MARGIN", "Supplier promo funding % of sales", "PCT")),
    ("shrink_proxy_pct", _kpi("MARGIN", "Shrink proxy % of sales", "PCT", higher_is_better=False)),
    # -- CATEGORY (latest fiscal week, weekly_category_performance)
    ("category_yoy_growth_pct", _kpi("CATEGORY", "Category sales growth vs LY", "PCT")),
    ("declining_category_pct", _kpi("CATEGORY", "Categories declining vs LY", "PCT", higher_is_better=False)),
    ("promo_share_pct", _kpi("CATEGORY", "Promo share of category sales", "PCT")),
    # -- INVENTORY (latest snapshot, inventory_health)
    ("stockout_rate_pct", _kpi("INVENTORY", "Stock-out rate", "PCT", higher_is_better=False,
                               target_key="stockout_rate_pct", amber_tolerance=0.25, headline=True)),
    ("stockout_risk_pct", _kpi("INVENTORY", "Positions at stock-out risk", "PCT", higher_is_better=False)),
    ("overstock_pct", _kpi("INVENTORY", "Overstocked positions", "PCT", higher_is_better=False)),
    ("aged_inventory_pct", _kpi("INVENTORY", "Aged inventory positions", "PCT", higher_is_better=False)),
    ("avg_days_of_supply", _kpi("INVENTORY", "Average days of supply", "DAYS")),
    ("late_shipment_rate_pct", _kpi("INVENTORY", "Late supplier shipments (90d)", "PCT", higher_is_better=False)),
    # -- CUSTOMER (latest snapshot, customer_360)
    ("active_customer_cnt", _kpi("CUSTOMER", "Active loyalty customers", "CNT")),
    ("churn_high_risk_pct", _kpi("CUSTOMER", "Customers at high churn risk", "PCT", higher_is_better=False,
                                 target_key="churn_high_risk_pct", amber_tolerance=0.15, headline=True)),
    ("avg_predicted_ltv_36m", _kpi("CUSTOMER", "Average predicted 36m LTV", "AMT")),
    ("marketing_opt_in_pct", _kpi("CUSTOMER", "Marketing consent", "PCT")),
    ("core_customer_pct", _kpi("CUSTOMER", "Core customers (Champions + Loyal)", "PCT")),
    # -- PROMO (promotions ended this / last month, promo_effectiveness)
    ("promo_roi", _kpi("PROMO", "Promotion ROI", "RATIO", target_key="promo_roi", amber_tolerance=0.12,
                       headline=True)),
    ("promo_uplift_pct", _kpi("PROMO", "Promotion unit uplift", "PCT")),
    ("effective_promo_pct", _kpi("PROMO", "Effective promotions", "PCT")),
    # -- STORE (last closed fiscal period, store_performance_features)
    ("comp_sales_growth_pct", _kpi("STORE", "Comparable store growth (period)", "PCT",
                                   target_key="net_sales_growth_pct", amber_tolerance=0.30)),
    ("avg_sales_per_sqft", _kpi("STORE", "Sales per sq ft", "AMT")),
    ("units_per_txn", _kpi("STORE", "Units per transaction", "RATIO")),
    # -- FORECAST (mart_demand_forecast_accuracy.hql; FORECAST_CATEGORY rows reuse the names)
    ("forecast_mape_pct", _kpi("FORECAST", "Forecast MAPE (h1, 4 weeks)", "PCT", higher_is_better=False,
                               target_key="forecast_mape_pct", amber_tolerance=0.10, headline=True)),
    ("forecast_wmape_pct", _kpi("FORECAST", "Forecast WMAPE", "PCT", higher_is_better=False)),
    ("forecast_bias_pct", _kpi("FORECAST", "Forecast bias (+ = over)", "PCT")),
    ("forecast_interval_coverage_pct", _kpi("FORECAST", "Actuals inside forecast interval", "PCT")),
    ("forecast_coverage_pct", _kpi("FORECAST", "Sales covered by a forecast", "PCT")),
])

#: KPI groups whose rows only feed drill-downs: no target / RAG on the headline tiles
DRILLDOWN_GROUPS = ("FORECAST_CATEGORY",)


def headline_kpis():
    return [name for name, definition in KPI_DEFINITIONS.items() if definition.headline]


def kpi_targets(config):
    """``{kpi_name: target}`` from business.kpi_targets via KPI_DEFINITIONS.target_key."""
    configured = config.get("business.kpi_targets") or {}
    targets = {}
    for name, definition in KPI_DEFINITIONS.items():
        if definition.target_key is None:
            continue
        value = configured.get(definition.target_key)
        if value is None:
            LOGGER.warning("No business.kpi_targets.%s configured; %s has no target", definition.target_key, name)
            continue
        try:
            targets[name] = float(value)
        except (TypeError, ValueError):
            raise ConfigError("business.kpi_targets.%s must be numeric, got %r" % (definition.target_key, value),
                              key="business.kpi_targets.%s" % definition.target_key)
    return targets


def target_overrides(config):
    """``{(kpi_name, region_cd): target}`` from ``exec_kpi.target_overrides.<region>.<target_key>``.

    Used for R04 Coastal (Canadian stores report lower loyalty penetration by design).
    """
    overrides = {}
    section = config.get("exec_kpi.target_overrides") or {}
    for region_cd, values in section.items():
        for name, definition in KPI_DEFINITIONS.items():
            if definition.target_key and definition.target_key in (values or {}):
                overrides[(name, str(region_cd))] = float(values[definition.target_key])
    return overrides


def definitions_frame(spark, config):
    """Small frame of KPI metadata and default targets (broadcast-joined to the KPI rows)."""
    targets = kpi_targets(config)
    rows = []
    for name, definition in KPI_DEFINITIONS.items():
        rows.append((name, definition.group, definition.label, definition.unit, bool(definition.higher_is_better),
                     float(definition.amber_tolerance), targets.get(name), definition.target_key))
    schema = T.StructType([
        T.StructField("kpi_name", T.StringType(), False),
        T.StructField("def_group", T.StringType(), True),
        T.StructField("kpi_label", T.StringType(), True),
        T.StructField("kpi_unit", T.StringType(), True),
        T.StructField("higher_is_better", T.BooleanType(), True),
        T.StructField("amber_tolerance", T.DoubleType(), True),
        T.StructField("default_target", T.DoubleType(), True),
        T.StructField("target_key", T.StringType(), True),
    ])
    return spark.createDataFrame(rows, schema)


def overrides_frame(spark, config):
    schema = T.StructType([T.StructField("kpi_name", T.StringType(), False),
                           T.StructField("region_cd", T.StringType(), False),
                           T.StructField("override_target", T.DoubleType(), True)])
    rows = [(name, region, value) for (name, region), value in sorted(target_overrides(config).items())]
    return spark.createDataFrame(rows, schema)


# ---------------------------------------------------------------------------------------------------
# column expressions
# ---------------------------------------------------------------------------------------------------
def rag_status_expr(value_col="kpi_value", target_col="kpi_target", higher_col="higher_is_better",
                    tolerance_col="amber_tolerance"):
    """Column version of business_rules.rag_status (BR-17); keep both in step.

    GREEN when the target is met, AMBER when the miss is within the relative tolerance of
    the target (absolute tolerance when the target is 0), RED otherwise, NULL without a
    value or target.
    """
    value = F.col(value_col)
    target = F.col(target_col)
    tolerance = F.when(target != 0, F.abs(target) * F.col(tolerance_col)).otherwise(F.col(tolerance_col))
    higher = F.coalesce(F.col(higher_col), F.lit(True))
    missing = value.isNull() | target.isNull() | F.isnan(value) | F.isnan(target)
    better = F.when(higher, value >= target).otherwise(value <= target)
    within = F.when(higher, value >= target - tolerance).otherwise(value <= target + tolerance)
    return (F.when(missing, F.lit(None).cast("string"))
             .when(better, F.lit("GREEN"))
             .when(within, F.lit("AMBER"))
             .otherwise(F.lit("RED")))


def variance_to_target_expr(value_col="kpi_value", target_col="kpi_target"):
    """(value - target) / |target| in percent; NULL for a missing or zero target."""
    target = F.col(target_col)
    return F.when(target.isNotNull() & (target != 0),
                  (F.col(value_col) - target) / F.abs(target) * 100.0)


def yoy_change_expr(value_col="kpi_value", ly_col="kpi_value_ly", unit_col="kpi_unit"):
    """YoY change: percentage points for PCT KPIs, relative percent change otherwise.

    The prior value is taken in absolute terms (same convention as business_rules.pct_change)
    so a recovery from a negative LY reads as growth.
    """
    value = F.col(value_col)
    prior = F.col(ly_col)
    points = value - prior
    relative = F.when(prior != 0, (value - prior) / F.abs(prior) * 100.0)
    return F.when(value.isNull() | prior.isNull(), F.lit(None).cast("double")) \
            .when(F.col(unit_col) == "PCT", points) \
            .otherwise(relative)


# ---------------------------------------------------------------------------------------------------
# frame handling
# ---------------------------------------------------------------------------------------------------
def conform_base_rows(frame, source):
    """Validate and cast the rows of one KPI query to the common shape."""
    missing = [c for c in BASE_COLUMNS if c not in frame.columns]
    if missing:
        raise DataQualityError("%s returned no column(s) %s" % (source, ", ".join(missing)),
                               rule_id="EXEC_KPI_QUERY_SHAPE", details={"source": source})
    return frame.select(
        F.upper(F.trim(F.col("kpi_group"))).alias("kpi_group"),
        F.lower(F.trim(F.col("kpi_name"))).alias("kpi_name"),
        F.coalesce(F.upper(F.trim(F.col("region_cd"))), F.lit(ALL)).alias("region_cd"),
        F.coalesce(F.upper(F.trim(F.col("channel"))), F.lit(ALL)).alias("channel"),
        F.col("kpi_value").cast("double").alias("kpi_value"),
        F.col("kpi_value_ly").cast("double").alias("kpi_value_ly"),
        F.col("kpi_detail").cast("map<string,string>").alias("kpi_detail"),
    )


def drilldown_key():
    """Extra key that tells FORECAST_CATEGORY rows apart (category in kpi_detail)."""
    return F.coalesce(F.col("kpi_detail").getItem("category_cd"), F.lit(""))


def find_duplicates(frame, limit=10):
    """Rows that share kpi_group / kpi_name / region / channel (/ category) -- SQL fan-out."""
    keys = ["kpi_group", "kpi_name", "region_cd", "channel"]
    return (frame.withColumn("_drill", drilldown_key())
            .groupBy(*(keys + ["_drill"])).count()
            .where(F.col("count") > 1)
            .limit(limit)
            .collect())


def enrich_kpis(base, definitions, overrides, report_dt, load_ts=None):
    """Join KPI metadata and targets and derive variance, YoY change and RAG."""
    drill = F.col("kpi_group").isin(*DRILLDOWN_GROUPS)
    joined = (base
              .join(F.broadcast(definitions), "kpi_name", "left")
              .join(F.broadcast(overrides), ["kpi_name", "region_cd"], "left"))
    target = F.when(drill, F.lit(None).cast("double")).otherwise(
        F.coalesce(F.col("override_target"), F.col("default_target")))
    extra_detail = F.create_map(
        F.lit("label"), F.coalesce(F.col("kpi_label"), F.col("kpi_name")),
        F.lit("unit"), F.coalesce(F.col("kpi_unit"), F.lit("UNKNOWN")),
        F.lit("higher_is_better"), F.coalesce(F.col("higher_is_better"), F.lit(True)).cast("string"),
        F.lit("target_source"), F.when(F.col("override_target").isNotNull(),
                                       F.concat(F.lit("exec_kpi.target_overrides."), F.col("region_cd")))
                                 .when(F.col("default_target").isNotNull(),
                                       F.concat(F.lit("business.kpi_targets."), F.col("target_key")))
                                 .otherwise(F.lit("none")),
        F.lit("yoy_basis"), F.when(F.col("kpi_unit") == "PCT", F.lit("pp")).otherwise(F.lit("relative")),
    )
    load_ts_col = F.lit(load_ts).cast("timestamp") if load_ts is not None else F.current_timestamp()
    enriched = (joined
                .withColumn("kpi_target", target)
                .withColumn("amber_tolerance", F.coalesce(F.col("amber_tolerance"), F.lit(DEFAULT_AMBER_TOLERANCE)))
                .withColumn("variance_to_target_pct", F.round(variance_to_target_expr(), 4))
                .withColumn("yoy_change_pct", F.round(yoy_change_expr(), 4))
                .withColumn("status_rag", rag_status_expr())
                .withColumn("kpi_detail", F.map_concat(
                    F.coalesce(F.col("kpi_detail"), F.create_map().cast("map<string,string>")),
                    extra_detail))
                .withColumn("kpi_value", F.round(F.col("kpi_value"), 4))
                .withColumn("kpi_value_ly", F.round(F.col("kpi_value_ly"), 4))
                .withColumn("load_ts", load_ts_col)
                .withColumn("report_dt", F.lit(report_dt)))
    return enriched.select(*OUTPUT_COLUMNS)


def with_drill_key(frame):
    return frame.withColumn("drill_key", drilldown_key())


def red_streaks(today, history):
    """Consecutive RED days per KPI key ending today (0 when today is not RED).

    ``history`` holds earlier dashboard rows (kpi keys, report_dt, status_rag).  The streak
    counts today's RED plus the RED days after the latest non-RED day; a day without a row
    (the job did not run) does not break it.
    """
    keys = list(KEY_COLUMNS)
    current = with_drill_key(today).select(*(keys + ["report_dt", "status_rag"]))
    earlier = with_drill_key(history).select(*(keys + ["report_dt", "status_rag"]))
    combined = current.unionByName(earlier)
    is_red = F.coalesce(F.col("status_rag"), F.lit("")) == "RED"
    last_ok = combined.groupBy(*keys).agg(F.max(F.when(~is_red, F.col("report_dt"))).alias("_last_ok"))
    reds = (combined.where(is_red).join(last_ok, keys)
            .where(F.col("_last_ok").isNull() | (F.col("report_dt") > F.col("_last_ok")))
            .groupBy(*keys).agg(F.countDistinct("report_dt").alias("red_streak_days")))
    today_red = current.where(is_red).select(*keys)
    return today_red.join(reds, keys, "left").fillna({"red_streak_days": 0})


def add_red_streaks(kpis, history):
    """Merge ``red_streak_days`` into kpi_detail of today's RED rows."""
    keys = list(KEY_COLUMNS)
    streaks = red_streaks(kpis, history)
    detail = F.when(F.col("red_streak_days") > 0,
                    F.map_concat(F.col("kpi_detail"),
                                 F.create_map(F.lit("red_streak_days"), F.col("red_streak_days").cast("string"))))
    return (with_drill_key(kpis)
            .join(streaks, keys, "left")
            .withColumn("kpi_detail", F.coalesce(detail, F.col("kpi_detail")))
            .select(*OUTPUT_COLUMNS))


def day_over_day_jumps(kpis, previous):
    """Chain-level rows whose value moved beyond the jump limits since the previous dashboard."""
    keys = list(KEY_COLUMNS)
    prior = with_drill_key(previous).select(*(keys + [F.col("kpi_value").alias("previous_value")]))
    joined = (with_drill_key(kpis).where(F.col("region_cd") == ALL)
              .join(prior, keys)
              .withColumn("_unit", F.col("kpi_detail").getItem("unit")))
    points = F.abs(F.col("kpi_value") - F.col("previous_value"))
    relative = F.when(F.col("previous_value") != 0, points / F.abs(F.col("previous_value")) * 100.0)
    jump = F.when(F.col("_unit") == "PCT", points > JUMP_LIMIT_PP).otherwise(relative > JUMP_LIMIT_RELATIVE_PCT)
    return (joined.where(F.coalesce(jump, F.lit(False)))
            .select("kpi_group", "kpi_name", "channel", "previous_value", "kpi_value")
            .orderBy("kpi_group", "kpi_name", "channel"))


class ExecKpiBuildJob(SparkJob):
    """Build the executive KPI dashboard rows for the report date."""

    job_name = "mart_exec_kpi"
    pipeline = "exec_kpi"
    input_tables = (
        Tables.MART_DAILY_STORE_SALES,
        Tables.MART_MARGIN_SUMMARY,
        Tables.MART_WEEKLY_CATEGORY_PERFORMANCE,
        Tables.MART_INVENTORY_HEALTH,
        Tables.MART_CUSTOMER_360,
        Tables.MART_PROMO_EFFECTIVENESS,
        Tables.FEAT_STORE_PERFORMANCE,
        Tables.MART_DEMAND_FORECAST,
        Tables.FACT_SALES_LINE,
        Tables.DIM_DATE,
        Tables.DIM_STORE,
        Tables.V_PRODUCT_CURRENT,
        Tables.MART_EXEC_KPI_DASHBOARD,
    )
    output_tables = (Tables.MART_EXEC_KPI_DASHBOARD,)
    spark_profile = "medium"

    def sql_params(self):
        return {"report_dt": self.run_date_str}

    def query_kpis(self):
        """Run both KPI queries and union their rows; a failing forecast query is tolerated."""
        frames = []
        failed = []
        for relative_path in KPI_SQL_FILES:
            try:
                frame = self.sql.query_file(relative_path, self.sql_params())
            except Exception as exc:
                # forecast accuracy depends on demand_forecast, which is skipped on some days;
                # the business KPIs must still be published
                if relative_path == FORECAST_SQL_FILE and not self.param("strict", False, cast=bool):
                    self.logger.error("Forecast accuracy query failed, publishing without FORECAST rows: %s", exc)
                    failed.append(relative_path)
                    continue
                raise
            frames.append(conform_base_rows(frame, relative_path))
        base = frames[0]
        for frame in frames[1:]:
            base = base.unionByName(frame)
        return base, failed

    def execute(self):
        base, failed_sources = self.query_kpis()
        base = self.persist(base)
        duplicates = find_duplicates(base)
        if duplicates:
            sample = ", ".join("%s/%s/%s/%s" % (r["kpi_group"], r["kpi_name"], r["region_cd"], r["channel"])
                               for r in duplicates[:5])
            raise DataQualityError("KPI queries returned duplicate rows (join fan-out?): %s" % sample,
                                   rule_id="EXEC_KPI_UNIQUE", details={"duplicates": len(duplicates)})

        unknown = [row["kpi_name"] for row in
                   base.select("kpi_name").distinct().where(~F.col("kpi_name").isin(*KPI_DEFINITIONS.keys())).collect()]
        if unknown:
            self.logger.warning("KPI(s) without a definition (shown without label/target): %s",
                                ", ".join(sorted(unknown)))

        kpis = enrich_kpis(base, definitions_frame(self.spark, self.config),
                           overrides_frame(self.spark, self.config), self.run_date_str)
        history = self.load_history()
        kpis = self.persist(add_red_streaks(kpis, history))
        jumps = day_over_day_jumps(kpis, history.where(F.col("report_dt") == self.previous_report_dt())).collect()
        for row in jumps:
            self.logger.warning("KPI %s/%s/%s moved from %s to %s since the previous dashboard", row["kpi_group"],
                                row["kpi_name"], row["channel"], row["previous_value"], row["kpi_value"])

        summary = kpis.agg(
            F.count(F.lit(1)).alias("rows"),
            F.sum(F.when(F.col("kpi_value").isNull(), 1).otherwise(0)).alias("null_values"),
            F.sum(F.when(F.col("status_rag") == "GREEN", 1).otherwise(0)).alias("green"),
            F.sum(F.when(F.col("status_rag") == "AMBER", 1).otherwise(0)).alias("amber"),
            F.sum(F.when(F.col("status_rag") == "RED", 1).otherwise(0)).alias("red"),
            F.countDistinct("kpi_name").alias("kpis"),
            F.countDistinct("region_cd").alias("regions"),
        ).collect()[0]
        if not summary["rows"]:
            raise DataQualityError("KPI queries returned no rows for report_dt %s" % self.run_date_str,
                                   rule_id="EXEC_KPI_EMPTY")

        missing_headlines = self.missing_headlines(kpis)
        self.write_table(kpis, Tables.MART_EXEC_KPI_DASHBOARD)

        metrics = collections.OrderedDict([
            ("kpi_rows", int(summary["rows"])),
            ("kpi_names", int(summary["kpis"])),
            ("regions", int(summary["regions"])),
            ("null_values", int(summary["null_values"] or 0)),
            ("rag_green", int(summary["green"] or 0)),
            ("rag_amber", int(summary["amber"] or 0)),
            ("rag_red", int(summary["red"] or 0)),
            ("unknown_kpis", len(unknown)),
            ("missing_headlines", len(missing_headlines)),
            ("kpi_jumps", len(jumps)),
            ("max_red_streak_days", self.max_red_streak(kpis)),
        ])
        reasons = []
        if missing_headlines:
            reasons.append("headline KPI(s) missing or NULL at ALL/ALL: %s" % ", ".join(missing_headlines))
        if failed_sources:
            reasons.append("query failed: %s" % ", ".join(failed_sources))
        if reasons:
            metrics["status"] = STATUS_PARTIAL
            metrics["partial_reason"] = "; ".join(reasons)
        self.log_headlines(kpis)
        return metrics

    def previous_report_dt(self):
        return (self.run_date - datetime.timedelta(days=1)).isoformat()

    def load_history(self):
        """Dashboard rows of the previous ``history_days`` days (materialised before today's
        partition is overwritten)."""
        days = int(self.param("history_days", DEFAULT_HISTORY_DAYS))
        start = self.run_date - datetime.timedelta(days=max(days, 1))
        end = self.run_date - datetime.timedelta(days=1)
        history = self.read_table(Tables.MART_EXEC_KPI_DASHBOARD, self.partition_range_filter("report_dt", start, end),
                                  columns=["kpi_group", "kpi_name", "region_cd", "channel", "kpi_value", "status_rag",
                                           "kpi_detail", "report_dt"])
        return self.persist(history)

    @staticmethod
    def max_red_streak(kpis):
        values = [int(row["streak"]) for row in
                  kpis.select(F.col("kpi_detail").getItem("red_streak_days").cast("int").alias("streak"))
                      .where(F.col("streak").isNotNull()).distinct().collect()]
        return max(values) if values else 0

    def missing_headlines(self, kpis):
        """Headline KPIs without a non-NULL chain-level (ALL / any channel) value."""
        present = set(row["kpi_name"] for row in
                      kpis.where((F.col("region_cd") == ALL) & F.col("kpi_value").isNotNull()
                                 & ~F.col("kpi_group").isin(*DRILLDOWN_GROUPS))
                          .select("kpi_name").distinct().collect())
        missing = [name for name in headline_kpis() if name not in present]
        for name in missing:
            self.logger.warning("Headline KPI %s has no chain-level value for %s", name, self.run_date_str)
        return missing

    def log_headlines(self, kpis):
        rows = (kpis.where((F.col("region_cd") == ALL) & F.col("kpi_name").isin(*headline_kpis())
                           & ~F.col("kpi_group").isin(*DRILLDOWN_GROUPS))
                .select("kpi_name", "channel", "kpi_value", "kpi_target", "status_rag")
                .orderBy("kpi_name", "channel").collect())
        for row in rows:
            self.logger.info("KPI %-26s %-5s value=%s target=%s rag=%s", row["kpi_name"], row["channel"],
                             row["kpi_value"], row["kpi_target"], row["status_rag"])


if __name__ == "__main__":
    import sys
    sys.exit(ExecKpiBuildJob.main())
