"""
Weekly SKU x store demand features (``synth_features.product_demand_features``).

Runs on the fiscal week end (Saturday) for the week Sunday..Saturday; the partition is the
week start (``week_start_dt``).  Inputs of the week: sales lines (units, net USD), the daily
price/promo bridge (effective price, promo days) and daily inventory (stock-out days).

History comes from earlier partitions of this table (``history_source=features``, the
default: 52+ weeks of one INT column is cheap) or, for the first build and backfills, from
``fact_sales_line`` (``--param history_source=facts``, expensive: one year of sales lines).

Series in a week: every SKU/store with a sale this week plus every SKU/store that sold in
the previous ``active_weeks`` (13) weeks - those get a zero-demand row, which the forecaster
needs to see.  Lags and rolling statistics treat weeks without a row as zero
(see window_specs); ``units_lag_52w`` is the same fiscal week last year (52 weeks, not 364
days, which is the same thing on a Sunday-based week grid).

Seasonality index: category level, fiscal week of year, ``seasonality_years`` (3) years of
history, shrunk and clamped by features/seasonality.py.  It is joined by category because
SKU level indices from 2-3 observations per week are noise.
"""
import collections
import datetime

from pyspark.sql import Window
from pyspark.sql import functions as F

from store_analytics.common.dataframe_utils import to_decimal
from store_analytics.common.date_utils import format_date, parse_date, week_start
from store_analytics.common.table_registry import Tables
from store_analytics.features.feature_base import CADENCE_WEEKLY, FeatureJob
from store_analytics.features.feature_definitions import GROUP_PRODUCT_DEMAND
from store_analytics.features.holiday_calendar import holidays_between, is_holiday_week
from store_analytics.features.seasonality import compute_seasonality_indices, fiscal_week_of_year
from store_analytics.features.window_specs import (
    add_exact_lags,
    rolling_mean_zero_filled,
    rolling_ols_slope,
    rolling_std_zero_filled,
    week_index,
    week_start_col,
)

SERIES_KEYS = ["sku_id", "store_id"]
LAGS = (1, 2, 4, 52)
SHORT_MA_WEEKS = 4
LONG_MA_WEEKS = 13
TREND_WEEKS = 13
DEFAULT_ACTIVE_WEEKS = 13
DEFAULT_SEASONALITY_YEARS = 3
HISTORY_SOURCES = ("features", "facts")

SALES_COLUMNS = ["sku_id", "store_id", "qty", "net_amt_usd", "is_return", "sale_dt"]
BRIDGE_COLUMNS = ["sku_id", "store_id", "effective_price", "is_on_promo", "calendar_dt"]
INVENTORY_COLUMNS = ["sku_id", "store_id", "is_stockout", "snapshot_dt"]


def _date_lit(value):
    return F.lit(format_date(parse_date(value))).cast("date")


# ---------------------------------------------------------------------------------------
# weekly aggregates
# ---------------------------------------------------------------------------------------
def weekly_sales(lines_df):
    """Units and net USD per SKU/store/week from sales lines (returns excluded).

    Returns are excluded on purpose: a return is not negative demand in the week it is
    processed, and the replenishment team plans on gross sell-through.
    """
    sales = lines_df.where(~F.coalesce(F.col("is_return"), F.lit(False)))
    return (sales.withColumn("week_start_dt", week_start_col("sale_dt"))
            .groupBy(*(SERIES_KEYS + ["week_start_dt"]))
            .agg(F.sum(F.coalesce(F.col("qty"), F.lit(0))).cast("long").alias("units_sold_wk"),
                 F.sum(F.col("net_amt_usd").cast("double")).alias("net_amt_wk")))


def weekly_price_promo(bridge_df):
    """Mean effective price and days on promotion per SKU/store/week."""
    return (bridge_df.withColumn("week_start_dt", week_start_col("calendar_dt"))
            .groupBy(*(SERIES_KEYS + ["week_start_dt"]))
            .agg(F.avg(F.col("effective_price").cast("double")).alias("avg_effective_price"),
                 F.sum(F.when(F.coalesce(F.col("is_on_promo"), F.lit(False)), 1).otherwise(0))
                  .alias("promo_days_in_week")))


def weekly_stockouts(inventory_df):
    """Days with ``is_stockout`` per SKU/store/week (one snapshot per day)."""
    deduped = inventory_df.dropDuplicates(SERIES_KEYS + ["snapshot_dt"])
    return (deduped.withColumn("week_start_dt", week_start_col("snapshot_dt"))
            .groupBy(*(SERIES_KEYS + ["week_start_dt"]))
            .agg(F.sum(F.when(F.coalesce(F.col("is_stockout"), F.lit(False)), 1).otherwise(0))
                  .alias("stockout_days_in_week")))


def active_series(history_df, week_start_date, active_weeks=DEFAULT_ACTIVE_WEEKS):
    """SKU/store pairs with units in the ``active_weeks`` weeks before ``week_start_date``."""
    current = parse_date(week_start_date)
    start = current - datetime.timedelta(days=7 * int(active_weeks))
    week = F.to_date(F.col("week_start_dt"))
    return (history_df
            .where((week >= _date_lit(start)) & (week < _date_lit(current)))
            .where(F.coalesce(F.col("units_sold_wk"), F.lit(0)) > 0)
            .select(*SERIES_KEYS).distinct())


def build_current_week(sales_wk, price_wk, stock_wk, active_df, week_start_date):
    """Rows of the current week: sold this week or active recently, plus price and stock."""
    week_lit = _date_lit(week_start_date)
    sold = sales_wk.where(F.to_date(F.col("week_start_dt")) == week_lit)
    keys = sold.select(*SERIES_KEYS)
    if active_df is not None:
        keys = keys.union(active_df.select(*SERIES_KEYS))
    grid = keys.distinct().withColumn("week_start_dt", week_lit)
    current = (grid.join(sold.drop("week_start_dt"), SERIES_KEYS, "left")
               .join(price_wk.where(F.to_date(F.col("week_start_dt")) == week_lit).drop("week_start_dt"),
                     SERIES_KEYS, "left")
               .join(stock_wk.where(F.to_date(F.col("week_start_dt")) == week_lit).drop("week_start_dt"),
                     SERIES_KEYS, "left"))
    return (current
            .withColumn("units_sold_wk", F.coalesce(F.col("units_sold_wk"), F.lit(0)).cast("long"))
            .withColumn("net_amt_wk", F.coalesce(F.col("net_amt_wk"), F.lit(0.0)))
            .withColumn("promo_days_in_week", F.coalesce(F.col("promo_days_in_week"), F.lit(0)))
            .withColumn("stockout_days_in_week", F.coalesce(F.col("stockout_days_in_week"), F.lit(0))))


# ---------------------------------------------------------------------------------------
# time series features
# ---------------------------------------------------------------------------------------
def add_time_series_features(current_df, history_df, lags=LAGS):
    """Lags, moving averages, 13 week std and trend for the current-week rows.

    ``history_df`` (sku_id, store_id, week_start_dt, units_sold_wk) supplies earlier weeks;
    the result keeps only the rows of ``current_df``.
    """
    history = history_df.select(*(SERIES_KEYS + [F.to_date(F.col("week_start_dt")).alias("week_start_dt"),
                                                 F.col("units_sold_wk").cast("long").alias("units_sold_wk")]))
    current_weeks = current_df.select(F.to_date(F.col("week_start_dt")).alias("week_start_dt")).distinct()
    # history rows of the current week (re-runs) are replaced by the fresh aggregates
    history = history.join(F.broadcast(current_weeks), "week_start_dt", "left_anti")
    series = (current_df.select(*(SERIES_KEYS + [F.to_date(F.col("week_start_dt")).alias("week_start_dt"),
                                                 "units_sold_wk"]))
              .withColumn("_is_current", F.lit(True))
              .unionByName(history.withColumn("_is_current", F.lit(False)))
              .withColumn("_week_idx", week_index("week_start_dt")))
    series = add_exact_lags(series, "units_sold_wk", SERIES_KEYS, "_week_idx", lags, "units_lag_{}w")
    series = (series
              .withColumn("units_ma_4w", rolling_mean_zero_filled("units_sold_wk", SERIES_KEYS, "_week_idx",
                                                                  SHORT_MA_WEEKS))
              .withColumn("units_ma_13w", rolling_mean_zero_filled("units_sold_wk", SERIES_KEYS, "_week_idx",
                                                                   LONG_MA_WEEKS))
              .withColumn("units_std_13w", rolling_std_zero_filled("units_sold_wk", SERIES_KEYS, "_week_idx",
                                                                   LONG_MA_WEEKS))
              .withColumn("trend_slope_13w", rolling_ols_slope("units_sold_wk", SERIES_KEYS, "_week_idx",
                                                               TREND_WEEKS)))
    lag_cols = ["units_lag_%dw" % lag for lag in lags]
    # a lag with no history row is a zero-demand week, unless the series did not exist yet
    series = series.withColumn("_first_idx", F.min("_week_idx").over(Window.partitionBy(*SERIES_KEYS)))
    for lag, name in zip(lags, lag_cols):
        series = series.withColumn(name, F.when(F.col("_week_idx") - F.lit(lag) < F.col("_first_idx"), F.lit(None))
                                   .otherwise(F.coalesce(F.col(name), F.lit(0))))
    features = series.where(F.col("_is_current")).select(
        *(SERIES_KEYS + ["week_start_dt"] + lag_cols + ["units_ma_4w", "units_ma_13w", "units_std_13w",
                                                       "trend_slope_13w"]))
    return current_df.join(features.drop("week_start_dt").drop("units_sold_wk"), SERIES_KEYS, "left")


def category_seasonality(history_df, current_df, products_df, years, week_start_date):
    """Category seasonality index of the current fiscal week (category_cd, seasonality_index)."""
    products = products_df.select("sku_id", "category_cd").dropDuplicates(["sku_id"])
    weekly = (history_df.select("sku_id", F.to_date(F.col("week_start_dt")).alias("week_start_dt"),
                                "units_sold_wk")
              .unionByName(current_df.select("sku_id", F.to_date(F.col("week_start_dt")).alias("week_start_dt"),
                                             F.col("units_sold_wk")))
              .join(F.broadcast(products), "sku_id")
              .groupBy("category_cd", "week_start_dt")
              .agg(F.sum("units_sold_wk").alias("units")))
    indices = compute_seasonality_indices(weekly, ["category_cd"], "week_start_dt", "units", years=years,
                                          as_of=week_start_date)
    target_week = fiscal_week_of_year(week_start_date)
    return (indices.where(F.col("fiscal_week_of_year") == F.lit(target_week))
            .select("category_cd", "seasonality_index"))


def attach_keys(df, products_df, stores_df):
    """Current product_sk / category_cd and store_sk; unknown SKUs keep -1 as product_sk."""
    products = products_df.select("sku_id", F.col("product_sk").cast("bigint").alias("product_sk"),
                                  "category_cd").dropDuplicates(["sku_id"])
    stores = stores_df.select("store_id", F.col("store_sk").cast("bigint").alias("store_sk")) \
        .dropDuplicates(["store_id"])
    return (df.join(F.broadcast(products), "sku_id", "left")
            .join(F.broadcast(stores), "store_id", "left")
            .withColumn("product_sk", F.coalesce(F.col("product_sk"), F.lit(-1).cast("bigint"))))


def finalize_demand_frame(df, holiday_flag):
    return df.select(
        "product_sk", "sku_id", "store_sk", "store_id", "category_cd",
        F.col("units_sold_wk").cast("int").alias("units_sold_wk"),
        to_decimal(F.col("net_amt_wk"), 18, 2).alias("net_amt_wk"),
        F.col("units_lag_1w").cast("int").alias("units_lag_1w"),
        F.col("units_lag_2w").cast("int").alias("units_lag_2w"),
        F.col("units_lag_4w").cast("int").alias("units_lag_4w"),
        F.col("units_lag_52w").cast("int").alias("units_lag_52w"),
        to_decimal(F.col("units_ma_4w"), 12, 4).alias("units_ma_4w"),
        to_decimal(F.col("units_ma_13w"), 12, 4).alias("units_ma_13w"),
        to_decimal(F.col("units_std_13w"), 12, 4).alias("units_std_13w"),
        to_decimal(F.col("avg_effective_price"), 18, 2).alias("avg_effective_price"),
        F.col("promo_days_in_week").cast("int").alias("promo_days_in_week"),
        F.col("stockout_days_in_week").cast("int").alias("stockout_days_in_week"),
        F.lit(bool(holiday_flag)).alias("holiday_flag"),
        to_decimal(F.coalesce(F.col("seasonality_index"), F.lit(1.0)), 10, 6).alias("seasonality_index"),
        to_decimal(F.col("trend_slope_13w"), 12, 6).alias("trend_slope_13w"),
    )


# ---------------------------------------------------------------------------------------
# job
# ---------------------------------------------------------------------------------------
class ProductDemandFeaturesJob(FeatureJob):
    """Weekly SKU x store demand features for the demand forecast and inventory health."""

    job_name = "feat_product_demand"
    pipeline = "inventory_replenishment"
    input_tables = (Tables.FACT_SALES_LINE, Tables.BRIDGE_PRICE_PROMO_DAILY, Tables.FACT_INVENTORY_DAILY,
                    Tables.V_PRODUCT_CURRENT, Tables.DIM_STORE, Tables.FEAT_PRODUCT_DEMAND)
    output_tables = (Tables.FEAT_PRODUCT_DEMAND,)
    spark_profile = "large"

    feature_table = Tables.FEAT_PRODUCT_DEMAND
    feature_group = GROUP_PRODUCT_DEMAND
    partition_column = "week_start_dt"
    cadence = CADENCE_WEEKLY
    key_columns = ("sku_id", "store_id")

    def __init__(self, spark, config, run_date, dry_run=False, params=None):
        super(ProductDemandFeaturesJob, self).__init__(spark, config, run_date, dry_run=dry_run, params=params)
        self.week_start_date = None
        self.settings_used = None

    def settings(self):
        source = str(self.param("history_source") or self.feature_setting("history_source", "features")).lower()
        if source not in HISTORY_SOURCES:
            raise ValueError("history_source must be one of %s, got %r" % (HISTORY_SOURCES, source))
        years = self.int_setting("seasonality_years", "seasonality_years", DEFAULT_SEASONALITY_YEARS)
        return collections.OrderedDict([
            ("history_source", source),
            ("active_weeks", self.int_setting("active_weeks", "active_weeks", DEFAULT_ACTIVE_WEEKS)),
            ("seasonality_years", years),
            ("history_weeks", max(max(LAGS), 52 * years)),
            ("use_seasonality", self.param("use_seasonality", default=True, cast=bool)),
        ])

    def week_bounds(self):
        start = week_start(self.snapshot_date())
        return start, start + datetime.timedelta(days=6)

    def load_week_inputs(self, start, end):
        lines = self.read_table(Tables.FACT_SALES_LINE, self.range_filter("sale_dt", start, end),
                                columns=SALES_COLUMNS)
        bridge = self.read_table(Tables.BRIDGE_PRICE_PROMO_DAILY, self.range_filter("calendar_dt", start, end),
                                 columns=BRIDGE_COLUMNS)
        inventory = self.read_table(Tables.FACT_INVENTORY_DAILY, self.range_filter("snapshot_dt", start, end),
                                    columns=INVENTORY_COLUMNS)
        return weekly_sales(lines), weekly_price_promo(bridge), weekly_stockouts(inventory)

    def load_history(self, start, weeks, source):
        """Weekly units of the ``weeks`` weeks before ``start``."""
        first = start - datetime.timedelta(days=7 * int(weeks))
        last = start - datetime.timedelta(days=1)
        if source == "facts":
            self.logger.warning("Rebuilding %d weeks of history from %s (%s .. %s); this reads a full year "
                                "of sales lines or more", weeks, Tables.FACT_SALES_LINE, first, last)
            lines = self.read_table(Tables.FACT_SALES_LINE, self.range_filter("sale_dt", first, last),
                                    columns=SALES_COLUMNS)
            return weekly_sales(lines).select(*(SERIES_KEYS + ["week_start_dt", "units_sold_wk"]))
        history = self.read_table(Tables.FEAT_PRODUCT_DEMAND, self.range_filter("week_start_dt", first, last),
                                  columns=SERIES_KEYS + ["units_sold_wk", "week_start_dt"])
        return history.select(*(SERIES_KEYS + [F.to_date(F.col("week_start_dt")).alias("week_start_dt"),
                                               F.col("units_sold_wk").cast("long").alias("units_sold_wk")]))

    def build_features(self):
        settings = self.settings_used = self.settings()
        start, end = self.week_bounds()
        self.week_start_date = start
        self.logger.info("Demand features for week %s .. %s (history from %s, %d weeks)", start, end,
                         settings["history_source"], settings["history_weeks"])

        sales_wk, price_wk, stock_wk = self.load_week_inputs(start, end)
        history = self.persist(self.load_history(start, settings["history_weeks"], settings["history_source"]))
        if not history.take(1):
            self.logger.warning("No demand history before %s - lags and moving averages start from zero", start)
            self.add_metric("history_missing", 1)

        current = build_current_week(sales_wk, price_wk, stock_wk,
                                     active_series(history, start, settings["active_weeks"]), start)
        current = self.persist(current)
        features = add_time_series_features(current, history)

        products = self.read_table(Tables.V_PRODUCT_CURRENT, columns=["sku_id", "product_sk", "category_cd"])
        stores = self.read_table(Tables.DIM_STORE, columns=["store_id", "store_sk"])
        features = attach_keys(features, products, stores)
        if settings["use_seasonality"]:
            seasonal = category_seasonality(history, current, products, settings["seasonality_years"], start)
            features = features.join(F.broadcast(seasonal), "category_cd", "left")
        else:
            features = features.withColumn("seasonality_index", F.lit(1.0))

        holiday_week = is_holiday_week(start)
        if holiday_week:
            names = [name for _, name in holidays_between(start, end)]
            self.logger.info("Week %s contains holiday(s): %s", start, ", ".join(names))
        self.add_metric("holiday_week", int(holiday_week))
        return finalize_demand_frame(features, holiday_week)

    def metadata_extra(self):
        extra = collections.OrderedDict(self.settings_used or {})
        if self.week_start_date is not None:
            extra["fiscal_week_of_year"] = fiscal_week_of_year(self.week_start_date)
        extra["lags"] = list(LAGS)
        return extra


if __name__ == "__main__":
    import sys
    sys.exit(ProductDemandFeaturesJob.main())
