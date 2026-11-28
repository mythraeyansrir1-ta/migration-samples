"""
Promotion effectiveness -- incremental (daily) Spark path of synth_mart.promo_effectiveness.

For every promotion whose post-promotion window closed recently the job measures, per
promotion x category x region:

* the **baseline** -- units the promoted SKU x store cells would have sold without the
  promotion, from the clean days (no other promotion, no clearance) of the 28-day pre-period,
  adjusted by the category seasonality index of the promo weeks vs the pre-period weeks;
* **uplift** -- promo-period units/net sales/margin against that baseline, plus the
  discount cost (regular minus effective price times units, from the price/promo bridge);
* **halo** -- extra other-category spend in the additional baskets the promotion drew in;
* **cannibalization** -- sales lost by the non-promoted SKUs of the same category in the
  promoted stores;
* **post-promotion dip** -- pantry loading after the promotion (14 days by default);
* **ROI** = 1 + (incremental margin + halo margin - cannibalized margin - dip margin +
  supplier funding) / discount cost, and the effectiveness band (BR-18).

Rows land in partition ``promo_end_month`` of synth_mart.promo_effectiveness.  Other
promotions of the same month written by earlier runs are kept: the partition is re-read,
the promotions evaluated now are replaced and the partition is written back.

The full history (5 years) is rebuilt weekly by ``sql/marts/mart_promo_effectiveness.hql``
in history mode on the heavy queue (config/heavy_jobs.yaml ``promo_effectiveness_history``).
The two baselines are NOT identical: the HQL uses a plain pre-window average -- see
RDE-2374 and the promo uplift deep-dive notebook before comparing months written by the two.

History:
    2020-07  NS   first version (uplift and ROI only), RDE-820
    2021-03  NS   halo / cannibalization, supplier funding from promo terms, RDE-1104
    2022-01  KM   seasonality-adjusted clean baseline, partition merge, RDE-1530
    2023-04  NS   post-promotion dip in ROI, elasticity column, RDE-1951
"""
import datetime
import logging

from pyspark.sql import functions as F
from pyspark.sql import Window

from store_analytics.common.constants import STATUS_PARTIAL
from store_analytics.common.date_utils import format_date, month_id, parse_date
from store_analytics.common.exceptions import ConfigError, DataQualityError
from store_analytics.common.job_base import SparkJob
from store_analytics.common.table_registry import Tables

LOGGER = logging.getLogger(__name__)

PERIOD_PRE = "PRE"
PERIOD_PROMO = "PROMO"
PERIOD_POST = "POST"

DEFAULT_PRE_DAYS = 28
DEFAULT_POST_DAYS = 14
#: promotions whose post window closed within this many days are (re-)evaluated -- late
#: arriving sales lines (up to 7 days, business.late_arrival_window_days) are picked up
DEFAULT_REEVALUATION_DAYS = 7
DEFAULT_MIN_CLEAN_PRE_DAYS = 7
#: evergreen "promotions" (loyalty price locks running for months) have no meaningful baseline
DEFAULT_MAX_PROMO_DAYS = 56
DEFAULT_SUPPLIER_FUNDING_PCT = 50.0
DEFAULT_MIN_PROMO_UNITS = 20
DEFAULT_SEASONALITY_YEARS = 2
SEASONAL_FACTOR_MIN = 0.5
SEASONAL_FACTOR_MAX = 2.0
#: LOYALTY_MULTIPLIER promotions do not change the shelf price, the bridge shows no discount
#: and their cost is points liability -- evaluated by the loyalty team, not here
PRICE_PROMO_TYPES = ("PCT_OFF", "AMT_OFF", "BOGO", "BUNDLE")

GROUP_COLS = ("promo_id", "category_cd", "region_cd")

OUTPUT_COLUMNS = (
    "promo_id", "promo_name", "promo_type", "category_cd", "region_cd", "promo_days", "baseline_units",
    "promo_units", "incremental_units", "uplift_pct", "baseline_net_amt", "promo_net_amt", "incremental_net_amt",
    "incremental_margin_amt", "discount_cost_amt", "supplier_funding_amt", "roi", "halo_net_amt",
    "cannibalization_net_amt", "post_promo_dip_pct", "avg_elasticity", "effectiveness_band", "load_ts",
    "promo_end_month",
)
MONEY_COLUMNS = ("baseline_net_amt", "promo_net_amt", "incremental_net_amt", "incremental_margin_amt",
                 "discount_cost_amt", "supplier_funding_amt", "halo_net_amt", "cannibalization_net_amt")


def _bool(column):
    return F.coalesce(F.col(column).cast("boolean"), F.lit(False))


def _dbl(column):
    return F.col(column).cast("double")


def _safe_ratio(numerator, denominator):
    """numerator / denominator as double, NULL for a zero or NULL denominator."""
    return F.when(denominator.isNotNull() & (denominator != 0), numerator.cast("double") / denominator.cast("double"))


# ---------------------------------------------------------------------------------------------------
# promotion selection
# ---------------------------------------------------------------------------------------------------
def promos_to_evaluate(promo_df, run_date, pre_days=DEFAULT_PRE_DAYS, post_days=DEFAULT_POST_DAYS,
                       reevaluation_days=DEFAULT_REEVALUATION_DAYS, promo_ids=None,
                       max_promo_days=DEFAULT_MAX_PROMO_DAYS, promo_types=PRICE_PROMO_TYPES):
    """Promotions (synth_core.dim_promotion rows) to evaluate on ``run_date``.

    By default those whose post-promotion window ended in the last ``reevaluation_days``
    days (inclusive of ``run_date``).  With ``promo_ids`` the given promotions are taken
    whatever their end date, as long as their post window is complete -- used for manual
    re-runs after a sales correction.

    Adds the window columns used everywhere downstream (all ``yyyy-MM-dd`` strings so they
    compare directly with the string partition columns): ``pre_start_dt``, ``start_dt``,
    ``end_dt``, ``post_end_dt``; plus ``promo_days``, ``pre_days``, ``post_days``,
    ``promo_end_month`` and ``funding_pct`` (from the promotion terms).
    """
    run_date = parse_date(run_date)
    latest_end = run_date - datetime.timedelta(days=int(post_days))
    earliest_end = latest_end - datetime.timedelta(days=max(int(reevaluation_days), 1) - 1)

    candidates = (promo_df
                  .where(F.col("start_date").isNotNull() & F.col("end_date").isNotNull())
                  .where(F.col("end_date") >= F.col("start_date"))
                  .where(F.col("end_date") <= F.lit(format_date(latest_end)).cast("date")))
    if promo_ids:
        candidates = candidates.where(F.col("promo_id").isin(list(promo_ids)))
    else:
        candidates = candidates.where(F.col("end_date") >= F.lit(format_date(earliest_end)).cast("date"))
    if promo_types:
        candidates = candidates.where(F.col("promo_type").isin(list(promo_types)))

    duration = F.datediff(F.col("end_date"), F.col("start_date")) + 1
    funding_pct = F.when(F.col("terms").isNotNull(),
                         F.col("terms").getItem("funding_pct").cast("double"))
    return (candidates
            .withColumn("promo_days", duration.cast("int"))
            .where(F.col("promo_days") <= int(max_promo_days))
            .withColumn("pre_days", F.lit(int(pre_days)))
            .withColumn("post_days", F.lit(int(post_days)))
            .withColumn("start_dt", F.date_format(F.col("start_date"), "yyyy-MM-dd"))
            .withColumn("end_dt", F.date_format(F.col("end_date"), "yyyy-MM-dd"))
            .withColumn("pre_start_dt", F.date_format(F.date_sub(F.col("start_date"), int(pre_days)), "yyyy-MM-dd"))
            .withColumn("post_end_dt", F.date_format(F.date_add(F.col("end_date"), int(post_days)), "yyyy-MM-dd"))
            .withColumn("promo_end_month", F.date_format(F.col("end_date"), "yyyy-MM"))
            .withColumn("funding_pct", funding_pct)
            .select("promo_id", "promo_name", "promo_type", "discount_value", "start_date", "end_date",
                    "funding_supplier_id", "budget_amt", "funding_pct", "promo_days", "pre_days", "post_days",
                    "pre_start_dt", "start_dt", "end_dt", "post_end_dt", "promo_end_month"))


def evaluation_window(promos_rows):
    """(first pre-period day, last post-period day) over collected promotion rows."""
    if not promos_rows:
        return None, None
    start = min(parse_date(row["pre_start_dt"]) for row in promos_rows)
    end = max(parse_date(row["post_end_dt"]) for row in promos_rows)
    return start, end


# ---------------------------------------------------------------------------------------------------
# daily SKU x store frame
# ---------------------------------------------------------------------------------------------------
def promo_cells(promos, bridge_df):
    """Distinct (promo_id, sku_id, store_id) cells the promotion was active on during its window."""
    windows = F.broadcast(promos.select("promo_id", "start_dt", "end_dt"))
    active = (bridge_df
              .select("sku_id", "store_id", "calendar_dt", F.explode("active_promo_ids").alias("active_promo_id"))
              .join(windows, F.col("active_promo_id") == F.col("promo_id"))
              .where((F.col("calendar_dt") >= F.col("start_dt")) & (F.col("calendar_dt") <= F.col("end_dt"))))
    return active.select("promo_id", "sku_id", "store_id").distinct()


def daily_sales_by_cell(sales_df):
    """Non-return sales lines summed per sku x store x day (``calendar_dt``)."""
    lines = sales_df
    if "is_return" in sales_df.columns:
        lines = lines.where(~_bool("is_return"))
    return (lines
            .groupBy("sku_id", "store_id", F.col("sale_dt").alias("calendar_dt"))
            .agg(F.sum("qty").alias("units"),
                 F.sum(_dbl("net_amt")).alias("net_amt"),
                 F.sum(_dbl("cost_amt")).alias("cost_amt")))


def build_promo_sales_frame(promos, bridge_df, sales_df, products_df=None, stores_df=None):
    """Daily frame of every promoted cell over pre, promo and post window.

    One row per promo_id x sku_id x store_id x calendar_dt (from the bridge, so days without
    sales are present with ``units`` 0) with ``period`` PRE / PROMO / POST, prices and flags
    from the bridge, units / net / cost from fact_sales_line, ``discount_amt`` (promo days
    only), and -- when the dimension frames are given -- ``category_cd``, ``unit_cost``
    (catalogue cost, falling back to the realised cost of the day) and ``region_cd``.
    """
    cells = promo_cells(promos, bridge_df)
    windows = F.broadcast(promos.select("promo_id", "pre_start_dt", "start_dt", "end_dt", "post_end_dt"))
    grid = (bridge_df
            .select("sku_id", "store_id", "calendar_dt",
                    _dbl("regular_price").alias("regular_price"),
                    _dbl("effective_price").alias("effective_price"),
                    _bool("is_on_promo").alias("is_on_promo"),
                    _bool("is_clearance").alias("is_clearance"),
                    "best_promo_id")
            .join(cells, ["sku_id", "store_id"])
            .join(windows, "promo_id")
            .where((F.col("calendar_dt") >= F.col("pre_start_dt")) & (F.col("calendar_dt") <= F.col("post_end_dt"))))

    period = (F.when(F.col("calendar_dt") < F.col("start_dt"), F.lit(PERIOD_PRE))
               .when(F.col("calendar_dt") <= F.col("end_dt"), F.lit(PERIOD_PROMO))
               .otherwise(F.lit(PERIOD_POST)))
    frame = (grid
             .join(daily_sales_by_cell(sales_df), ["sku_id", "store_id", "calendar_dt"], "left")
             .fillna({"units": 0, "net_amt": 0.0, "cost_amt": 0.0})
             .withColumn("period", period))

    if products_df is not None:
        products = products_df.select("sku_id", "category_cd", _dbl("unit_cost").alias("catalog_unit_cost"))
        frame = frame.join(F.broadcast(products), "sku_id", "left")
        realised = _safe_ratio(F.col("cost_amt"), F.col("units"))
        frame = (frame
                 .withColumn("unit_cost", F.coalesce(F.col("catalog_unit_cost"), realised))
                 .drop("catalog_unit_cost"))
    if stores_df is not None:
        frame = frame.join(F.broadcast(stores_df.select("store_id", "region_cd")), "store_id", "left")

    discount = F.greatest(F.col("regular_price") - F.col("effective_price"), F.lit(0.0)) * F.col("units")
    return (frame
            .withColumn("discount_amt",
                        F.when(F.col("period") == PERIOD_PROMO, F.coalesce(discount, F.lit(0.0))).otherwise(F.lit(0.0)))
            .drop("pre_start_dt", "start_dt", "end_dt", "post_end_dt"))


# ---------------------------------------------------------------------------------------------------
# seasonality
# ---------------------------------------------------------------------------------------------------
def weekly_category_units(sales_df, products_df):
    """Weekly (Sunday week start) units per category, input of the seasonality indices."""
    lines = sales_df
    if "is_return" in sales_df.columns:
        lines = lines.where(~_bool("is_return"))
    week_start = F.date_sub(F.next_day(F.to_date(F.col("sale_dt")), "Sun"), 7)
    by_sku = (lines.groupBy("sku_id", week_start.alias("week_start_dt"))
              .agg(F.sum("qty").alias("units")))
    return (by_sku.join(F.broadcast(products_df.select("sku_id", "category_cd")), "sku_id")
            .groupBy("category_cd", "week_start_dt")
            .agg(F.sum("units").cast("double").alias("units")))


def normalize_seasonality(indices_df):
    """Reduce seasonality output to (category_cd, week_of_year, seasonality_index).

    ``week_of_year`` is the FISCAL week of year (1..52, week 53 folded into 52) -- the key of
    ``features.seasonality.compute_seasonality_indices`` since 2021; its newer
    ``fiscal_week_of_year`` column is accepted too.  Returns None (no adjustment) when the
    frame has no usable key or index column.
    """
    if indices_df is None:
        return None
    columns = set(indices_df.columns)
    if "category_cd" not in columns or "seasonality_index" not in columns:
        LOGGER.warning("Seasonality frame has columns %s; expected category_cd and seasonality_index -- "
                       "baselines are not seasonality adjusted", sorted(columns))
        return None
    if "week_of_year" in columns:
        week = F.col("week_of_year").cast("int")
    elif "fiscal_week_of_year" in columns:
        week = F.col("fiscal_week_of_year").cast("int")
    else:
        LOGGER.warning("Seasonality frame has no week key (%s); ignoring it", sorted(columns))
        return None
    return (indices_df
            .select("category_cd", week.alias("week_of_year"), _dbl("seasonality_index").alias("seasonality_index"))
            .where(F.col("seasonality_index").isNotNull() & (F.col("seasonality_index") > 0))
            .groupBy("category_cd", "week_of_year")
            .agg(F.avg("seasonality_index").alias("seasonality_index")))


# ---------------------------------------------------------------------------------------------------
# baseline and uplift
# ---------------------------------------------------------------------------------------------------
def estimate_baseline(daily, group_cols=("promo_id",), seasonality=None,
                      min_clean_days=DEFAULT_MIN_CLEAN_PRE_DAYS,
                      factor_bounds=(SEASONAL_FACTOR_MIN, SEASONAL_FACTOR_MAX)):
    """Baseline units for the promo days of each group of ``daily``.

    ``daily`` is the frame of :func:`build_promo_sales_frame` (or an equivalent with at least
    sku_id, store_id, calendar_dt, period, units, is_on_promo, is_clearance plus the group
    columns).  Per group:

    * clean pre days = PRE rows not on any promotion and not on clearance; the rate is
      clean units / clean cell-days, scaled to all cells of the group -- a cell that was on
      another promotion for part of the pre-period still counts with its clean days only;
    * fewer than ``min_clean_days`` distinct clean days -> the plain pre-period average
      (``baseline_method`` PRE_ALL); no pre-period rows at all -> NONE (NULL baseline);
    * with ``seasonality`` (category_cd, week_of_year, seasonality_index) and a
      ``category_cd`` column the baseline is multiplied by mean index of the promo days /
      mean index of the baseline days, bounded to ``factor_bounds``.

    Returns the group columns plus cells, promo_days, clean_pre_days, baseline_method,
    seasonal_factor, baseline_units_per_day (unadjusted), baseline_units (promo days,
    adjusted) and -- when the price / cost columns are present -- avg_regular_price,
    avg_unit_cost, baseline_net_amt (at regular price) and baseline_margin_amt.
    """
    group_cols = list(group_cols)
    columns = set(daily.columns)
    missing = [c for c in group_cols + ["sku_id", "store_id", "calendar_dt", "period", "units"] if c not in columns]
    if missing:
        raise ValueError("estimate_baseline: frame lacks column(s) %s" % ", ".join(missing))

    on_promo = _bool("is_on_promo") if "is_on_promo" in columns else F.lit(False)
    clearance = _bool("is_clearance") if "is_clearance" in columns else F.lit(False)
    is_pre = F.col("period") == PERIOD_PRE
    is_promo = F.col("period") == PERIOD_PROMO
    flagged = daily.withColumn("_clean", is_pre & ~on_promo & ~clearance)

    if seasonality is not None and "category_cd" in columns:
        # indices are keyed by fiscal week (Sunday weeks of the 4-5-4 calendar), not ISO week
        from store_analytics.features.seasonality import add_fiscal_week_of_year
        flagged = flagged.withColumn("_week_start", F.date_sub(F.next_day(F.to_date(F.col("calendar_dt")), "Sun"), 7))
        flagged = (add_fiscal_week_of_year(flagged, "_week_start", out_col="week_of_year")
                   .drop("_week_start")
                   .join(F.broadcast(seasonality), ["category_cd", "week_of_year"], "left"))
        index = F.coalesce(F.col("seasonality_index"), F.lit(1.0))
    else:
        index = F.lit(1.0)

    clean = F.col("_clean")
    cell = F.concat_ws("|", F.col("sku_id"), F.col("store_id"))
    aggregations = [
        F.countDistinct(cell).alias("cells"),
        F.countDistinct(F.when(is_promo, F.col("calendar_dt"))).alias("promo_days"),
        F.countDistinct(F.when(is_pre, F.col("calendar_dt"))).alias("pre_days_observed"),
        F.countDistinct(F.when(clean, F.col("calendar_dt"))).alias("clean_pre_days"),
        F.sum(F.when(clean, F.col("units"))).alias("clean_units"),
        F.sum(F.when(clean, F.lit(1))).alias("clean_cell_days"),
        F.sum(F.when(is_pre, F.col("units"))).alias("pre_units"),
        F.sum(F.when(is_pre, F.lit(1))).alias("pre_cell_days"),
        F.avg(F.when(is_promo, index)).alias("_promo_index"),
        F.avg(F.when(clean, index)).alias("_clean_index"),
        F.avg(F.when(is_pre, index)).alias("_pre_index"),
    ]
    has_price = "regular_price" in columns
    has_cost = "unit_cost" in columns
    if has_price:
        aggregations.append(F.avg(F.when(is_promo, _dbl("regular_price"))).alias("avg_regular_price"))
    if has_cost:
        aggregations.append(F.avg(F.when(is_promo, _dbl("unit_cost"))).alias("avg_unit_cost"))
    stats = flagged.groupBy(*group_cols).agg(*aggregations)

    method = (F.when((F.col("clean_pre_days") >= int(min_clean_days)) & (F.col("clean_cell_days") > 0),
                     F.lit("CLEAN_PRE"))
               .when(F.col("pre_cell_days") > 0, F.lit("PRE_ALL"))
               .otherwise(F.lit("NONE")))
    stats = stats.withColumn("baseline_method", method)
    rate = (F.when(F.col("baseline_method") == "CLEAN_PRE", _safe_ratio(F.col("clean_units"), F.col("clean_cell_days")))
             .when(F.col("baseline_method") == "PRE_ALL", _safe_ratio(F.col("pre_units"), F.col("pre_cell_days"))))
    base_index = F.when(F.col("baseline_method") == "CLEAN_PRE", F.col("_clean_index")).otherwise(F.col("_pre_index"))
    low, high = float(factor_bounds[0]), float(factor_bounds[1])
    raw_factor = F.coalesce(_safe_ratio(F.col("_promo_index"), base_index), F.lit(1.0))
    factor = F.least(F.greatest(raw_factor, F.lit(low)), F.lit(high))

    result = (stats
              .withColumn("seasonal_factor", factor)
              .withColumn("baseline_units_per_day", rate * F.col("cells"))
              .withColumn("baseline_units",
                          F.col("baseline_units_per_day") * F.col("promo_days") * F.col("seasonal_factor")))
    if has_price:
        result = result.withColumn("baseline_net_amt", F.col("baseline_units") * F.col("avg_regular_price"))
    if has_price and has_cost:
        result = result.withColumn("baseline_margin_amt",
                                   F.col("baseline_units") * (F.col("avg_regular_price") - F.col("avg_unit_cost")))
    return result.drop("_promo_index", "_clean_index", "_pre_index", "clean_units", "pre_units")


def compute_uplift(daily, baseline, group_cols=GROUP_COLS):
    """Promo-period actuals joined to the baseline: units, net, margin and discount uplift."""
    group_cols = list(group_cols)
    actuals = (daily.where(F.col("period") == PERIOD_PROMO)
               .groupBy(*group_cols)
               .agg(F.sum("units").cast("long").alias("promo_units"),
                    F.sum(_dbl("net_amt")).alias("promo_net_amt"),
                    F.sum(_dbl("cost_amt")).alias("promo_cost_amt"),
                    F.sum(_dbl("discount_amt")).alias("discount_cost_amt")))
    joined = baseline.join(actuals, group_cols, "left").fillna(
        {"promo_units": 0, "promo_net_amt": 0.0, "promo_cost_amt": 0.0, "discount_cost_amt": 0.0})
    baseline_margin = F.col("baseline_margin_amt") if "baseline_margin_amt" in baseline.columns else F.lit(None)
    baseline_net = F.col("baseline_net_amt") if "baseline_net_amt" in baseline.columns else F.lit(None)
    incremental_units = F.col("promo_units") - F.col("baseline_units")
    return (joined
            .withColumn("incremental_units", incremental_units)
            .withColumn("uplift_pct",
                        F.when(F.col("baseline_units") > 0, incremental_units / F.col("baseline_units") * 100.0))
            .withColumn("incremental_net_amt", F.col("promo_net_amt") - baseline_net.cast("double"))
            .withColumn("incremental_margin_amt",
                        (F.col("promo_net_amt") - F.col("promo_cost_amt")) - baseline_margin.cast("double")))


# ---------------------------------------------------------------------------------------------------
# halo, cannibalization, post-promo dip
# ---------------------------------------------------------------------------------------------------
def _with_window_period(frame, promos, date_col="sale_dt", include_post=False):
    windows = F.broadcast(promos.select("promo_id", "pre_start_dt", "start_dt", "end_dt", "post_end_dt",
                                        "pre_days", "promo_days"))
    upper = F.col("post_end_dt") if include_post else F.col("end_dt")
    framed = (frame.join(windows, "promo_id")
              .where((F.col(date_col) >= F.col("pre_start_dt")) & (F.col(date_col) <= upper)))
    period = (F.when(F.col(date_col) < F.col("start_dt"), F.lit(PERIOD_PRE))
               .when(F.col(date_col) <= F.col("end_dt"), F.lit(PERIOD_PROMO))
               .otherwise(F.lit(PERIOD_POST)))
    return framed.withColumn("period", period)


def estimate_halo(lines, cells, promos, group_cols=GROUP_COLS):
    """Other-category spend brought in by the additional baskets of the promotion.

    ``lines`` are fact_sales_line rows of the window with category_cd and region_cd attached;
    ``cells`` (promo_id, sku_id, store_id) the promoted cells.  A basket that contains a
    promoted line is a trigger basket.  The promotion's extra trigger baskets (promo-period
    count minus the pre-period daily rate times the promo days) are credited with the average
    other-category spend of the promo-period trigger baskets.
    """
    group_cols = list(group_cols)
    tagged = _with_window_period(
        lines.join(cells.select("promo_id", "sku_id", "store_id"), ["sku_id", "store_id"]), promos)
    triggers = tagged.select(*(group_cols + ["period", "txn_id", "pre_days", "promo_days"])).distinct()

    basket_lines = lines.select("txn_id", F.col("category_cd").alias("line_category_cd"),
                                _dbl("net_amt").alias("line_net_amt"), _dbl("margin_amt").alias("line_margin_amt"))
    attach = (triggers.join(basket_lines, "txn_id")
              .where(F.col("line_category_cd").isNull() | (F.col("line_category_cd") != F.col("category_cd"))))

    keys = group_cols + ["period"]
    txn_stats = triggers.groupBy(*keys).agg(F.countDistinct("txn_id").alias("txns"),
                                            F.max("pre_days").alias("pre_days"),
                                            F.max("promo_days").alias("promo_days"))
    attach_stats = attach.groupBy(*keys).agg(F.sum("line_net_amt").alias("attach_net"),
                                             F.sum("line_margin_amt").alias("attach_margin"))
    per_period = txn_stats.join(attach_stats, keys, "left").fillna({"attach_net": 0.0, "attach_margin": 0.0})

    pivot = per_period.groupBy(*group_cols).agg(
        F.sum(F.when(F.col("period") == PERIOD_PRE, F.col("txns"))).alias("pre_txns"),
        F.sum(F.when(F.col("period") == PERIOD_PROMO, F.col("txns"))).alias("promo_txns"),
        F.sum(F.when(F.col("period") == PERIOD_PROMO, F.col("attach_net"))).alias("promo_attach_net"),
        F.sum(F.when(F.col("period") == PERIOD_PROMO, F.col("attach_margin"))).alias("promo_attach_margin"),
        F.max("pre_days").alias("pre_days"),
        F.max("promo_days").alias("promo_days"))
    expected = F.coalesce(F.col("pre_txns"), F.lit(0)) / F.col("pre_days") * F.col("promo_days")
    extra_txns = F.greatest(F.coalesce(F.col("promo_txns"), F.lit(0)) - expected, F.lit(0.0))
    per_txn_net = F.coalesce(_safe_ratio(F.col("promo_attach_net"), F.col("promo_txns")), F.lit(0.0))
    per_txn_margin = F.coalesce(_safe_ratio(F.col("promo_attach_margin"), F.col("promo_txns")), F.lit(0.0))
    return (pivot
            .withColumn("halo_extra_txns", extra_txns)
            .withColumn("halo_net_amt", extra_txns * per_txn_net)
            .withColumn("halo_margin_amt", extra_txns * per_txn_margin)
            .select(*(group_cols + ["halo_extra_txns", "halo_net_amt", "halo_margin_amt"])))


def estimate_cannibalization(lines, cells, promos, group_cols=GROUP_COLS):
    """Daily net / margin lost by non-promoted SKUs of the promoted category in the promoted stores."""
    group_cols = list(group_cols)
    scope = cells.select("promo_id", "store_id", "category_cd").distinct()
    others = (lines.join(scope, ["store_id", "category_cd"])
              .join(cells.select("promo_id", "sku_id", "store_id"), ["promo_id", "sku_id", "store_id"], "left_anti"))
    framed = _with_window_period(others, promos)
    per_group = framed.groupBy(*group_cols).agg(
        F.sum(F.when(F.col("period") == PERIOD_PRE, _dbl("net_amt"))).alias("pre_net"),
        F.sum(F.when(F.col("period") == PERIOD_PROMO, _dbl("net_amt"))).alias("promo_net"),
        F.sum(F.when(F.col("period") == PERIOD_PRE, _dbl("margin_amt"))).alias("pre_margin"),
        F.sum(F.when(F.col("period") == PERIOD_PROMO, _dbl("margin_amt"))).alias("promo_margin"),
        F.max("pre_days").alias("pre_days"),
        F.max("promo_days").alias("promo_days"))

    def lost(pre_col, promo_col):
        daily_drop = (F.coalesce(F.col(pre_col), F.lit(0.0)) / F.col("pre_days")
                      - F.coalesce(F.col(promo_col), F.lit(0.0)) / F.col("promo_days"))
        return F.greatest(daily_drop, F.lit(0.0)) * F.col("promo_days")

    return (per_group
            .withColumn("cannibalization_net_amt", lost("pre_net", "promo_net"))
            .withColumn("cannibalization_margin_amt", lost("pre_margin", "promo_margin"))
            .select(*(group_cols + ["cannibalization_net_amt", "cannibalization_margin_amt"])))


def post_promo_dip(daily, baseline, group_cols=GROUP_COLS):
    """Post-period units per day of the promoted cells against the (unadjusted) baseline rate.

    ``post_promo_dip_pct`` is negative when sales fall below baseline after the promotion
    (pantry loading); ``dip_margin_amt`` is the margin of the missing units.
    """
    group_cols = list(group_cols)
    post = (daily.where(F.col("period") == PERIOD_POST)
            .groupBy(*group_cols)
            .agg(F.sum("units").alias("post_units"),
                 F.countDistinct("calendar_dt").alias("post_days_observed")))
    unit_margin = (F.col("avg_regular_price") - F.col("avg_unit_cost")
                   if {"avg_regular_price", "avg_unit_cost"} <= set(baseline.columns) else F.lit(0.0))
    joined = (baseline.select(*(group_cols + ["baseline_units_per_day"]),
                              unit_margin.cast("double").alias("_unit_margin"))
              .join(post, group_cols, "left"))
    post_rate = _safe_ratio(F.col("post_units"), F.col("post_days_observed"))
    dip_pct = F.when(F.col("baseline_units_per_day") > 0,
                     (post_rate - F.col("baseline_units_per_day")) / F.col("baseline_units_per_day") * 100.0)
    missing_units = F.greatest(F.col("baseline_units_per_day") - post_rate, F.lit(0.0)) * F.col("post_days_observed")
    return (joined
            .withColumn("post_promo_dip_pct", dip_pct)
            .withColumn("dip_margin_amt", F.coalesce(missing_units * F.col("_unit_margin"), F.lit(0.0)))
            .select(*(group_cols + ["post_promo_dip_pct", "dip_margin_amt"])))


# ---------------------------------------------------------------------------------------------------
# ROI and classification
# ---------------------------------------------------------------------------------------------------
def compute_roi(frame, default_funding_pct=DEFAULT_SUPPLIER_FUNDING_PCT):
    """Supplier funding and ROI.

    Funding applies when the promotion has a funding supplier: ``funding_pct`` of the
    discount cost (promo terms), ``default_funding_pct`` when the terms do not say.
    ROI is NULL without discount cost (nothing was given away, e.g. a bundle priced at
    regular).
    """
    funded = F.col("funding_supplier_id").isNotNull() & (F.trim(F.col("funding_supplier_id")) != "")
    pct = F.least(F.greatest(F.coalesce(F.col("funding_pct"), F.lit(float(default_funding_pct))), F.lit(0.0)),
                  F.lit(100.0))
    funding = F.when(funded, F.col("discount_cost_amt") * pct / 100.0).otherwise(F.lit(0.0))
    net_effect = (F.coalesce(F.col("incremental_margin_amt"), F.lit(0.0))
                  + F.coalesce(F.col("halo_margin_amt"), F.lit(0.0))
                  - F.coalesce(F.col("cannibalization_margin_amt"), F.lit(0.0))
                  - F.coalesce(F.col("dip_margin_amt"), F.lit(0.0))
                  + F.col("supplier_funding_amt"))
    return (frame
            .withColumn("supplier_funding_amt", funding)
            .withColumn("net_promo_effect_amt", net_effect)
            .withColumn("roi", F.when(F.col("discount_cost_amt") > 0,
                                      1.0 + F.col("net_promo_effect_amt") / F.col("discount_cost_amt"))))


def effectiveness_band_expr(roi_col="roi", uplift_col="uplift_pct"):
    """Column version of business_rules.effectiveness_band (BR-18) -- keep the thresholds in sync."""
    roi = F.col(roi_col)
    uplift = F.col(uplift_col)
    return (F.when(roi.isNull() | uplift.isNull() | F.isnan(roi) | F.isnan(uplift), F.lit("INSUFFICIENT_DATA"))
             .when((roi >= 2.0) & (uplift >= 25.0), F.lit("HIGHLY_EFFECTIVE"))
             .when((roi >= 1.25) & (uplift >= 10.0), F.lit("EFFECTIVE"))
             .when((roi >= 1.0) | (uplift >= 5.0), F.lit("MARGINAL"))
             .otherwise(F.lit("INEFFECTIVE")))


def classify_effectiveness(frame, min_promo_units=DEFAULT_MIN_PROMO_UNITS):
    """Effectiveness band; groups with too few promo units or no baseline are INSUFFICIENT_DATA."""
    thin = (F.coalesce(F.col("promo_units"), F.lit(0)) < int(min_promo_units)) | F.col("baseline_units").isNull()
    return frame.withColumn("effectiveness_band",
                            F.when(thin, F.lit("INSUFFICIENT_DATA")).otherwise(effectiveness_band_expr()))


def latest_elasticity(elasticity_df):
    """Average valid elasticity per SKU from the latest ``as_of_week`` of the frame."""
    latest = Window.partitionBy("sku_id").orderBy(F.col("as_of_week").desc())
    valid = elasticity_df.where(F.col("elasticity_coef").isNotNull() &
                                (F.coalesce(F.col("elasticity_band"), F.lit("INVALID")) != "INVALID"))
    return (valid
            .withColumn("_week_rank", F.dense_rank().over(latest))
            .where(F.col("_week_rank") == 1)
            .groupBy("sku_id")
            .agg(F.avg("elasticity_coef").alias("elasticity_coef")))


def average_elasticity(cells, sku_elasticity, group_cols=GROUP_COLS):
    """Mean SKU elasticity over the distinct promoted SKUs of each group."""
    group_cols = list(group_cols)
    skus = cells.select(*(group_cols + ["sku_id"])).distinct()
    return (skus.join(sku_elasticity, "sku_id")
            .groupBy(*group_cols)
            .agg(F.avg("elasticity_coef").alias("avg_elasticity")))


def overlapping_promotions(cells):
    """SKU x store cells evaluated for more than one promotion in the same run.

    Their halo and cannibalization are attributed to every promotion they belong to (the
    same extra baskets are counted twice); the count goes to the run metrics so the promo
    planning team can see when stacked promotions make the numbers soft.
    """
    return (cells.groupBy("sku_id", "store_id")
            .agg(F.countDistinct("promo_id").alias("promos"), F.sort_array(F.collect_set("promo_id")).alias("promo_ids"))
            .where(F.col("promos") > 1))


def bridge_price_anomalies(daily):
    """Promo-period rows flagged on promotion whose effective price is not below the regular one.

    Usually a promotion loaded after the bridge ran for that day (price_promo_bridge picks it
    up on its next run); the discount cost of those rows is 0, which flatters the ROI.
    """
    on_promo = (F.col("period") == PERIOD_PROMO) & _bool("is_on_promo")
    bad_price = (F.col("effective_price").isNull() | F.col("regular_price").isNull()
                 | (F.col("effective_price") >= F.col("regular_price")) | (F.col("effective_price") <= 0))
    return daily.where(on_promo & bad_price)


def promo_rollup(output):
    """One line per promotion over its category x region rows, for the run log."""
    return (output.groupBy("promo_id", "promo_type")
            .agg(F.sum("promo_units").alias("promo_units"),
                 F.sum("baseline_units").alias("baseline_units"),
                 F.sum(F.col("discount_cost_amt").cast("double")).alias("discount_cost"),
                 F.sum(F.col("incremental_margin_amt").cast("double")).alias("incremental_margin"),
                 F.sum(F.col("supplier_funding_amt").cast("double")).alias("funding"),
                 F.countDistinct("region_cd").alias("regions"))
            .withColumn("uplift_pct", F.when(F.col("baseline_units") > 0,
                                             (F.col("promo_units") - F.col("baseline_units"))
                                             / F.col("baseline_units") * 100.0))
            .orderBy("promo_id"))


def assemble_output(evaluated, promos, load_ts=None):
    """Mart rows in table order with money columns as DECIMAL(18,2)."""
    attributes = promos.select("promo_id", "promo_name", "promo_type", "promo_end_month")
    frame = evaluated.join(F.broadcast(attributes), "promo_id")
    for column in MONEY_COLUMNS:
        frame = frame.withColumn(column, F.round(F.col(column).cast("double"), 2).cast("decimal(18,2)"))
    load_ts_col = F.lit(load_ts).cast("timestamp") if load_ts is not None else F.current_timestamp()
    return (frame
            .withColumn("category_cd", F.coalesce(F.col("category_cd"), F.lit("UNKNOWN")))
            .withColumn("region_cd", F.coalesce(F.col("region_cd"), F.lit("UNK")))
            .withColumn("promo_days", F.col("promo_days").cast("int"))
            .withColumn("baseline_units", F.round(F.col("baseline_units"), 2))
            .withColumn("promo_units", F.col("promo_units").cast("long"))
            .withColumn("incremental_units", F.round(F.col("incremental_units"), 2))
            .withColumn("uplift_pct", F.round(F.col("uplift_pct"), 4))
            .withColumn("roi", F.round(F.col("roi"), 4))
            .withColumn("post_promo_dip_pct", F.round(F.col("post_promo_dip_pct"), 4))
            .withColumn("avg_elasticity", F.round(F.col("avg_elasticity"), 4))
            .withColumn("load_ts", load_ts_col)
            .select(*OUTPUT_COLUMNS))


def merge_with_existing(new_rows, existing_rows):
    """Keep rows of other promotions in the affected partitions, replace the re-evaluated ones."""
    if existing_rows is None:
        return new_rows
    evaluated = new_rows.select("promo_id").distinct()
    kept = existing_rows.join(evaluated, "promo_id", "left_anti").select(*OUTPUT_COLUMNS)
    return new_rows.select(*OUTPUT_COLUMNS).unionByName(kept)


# ---------------------------------------------------------------------------------------------------
# job
# ---------------------------------------------------------------------------------------------------
class PromoEffectivenessJob(SparkJob):
    """Measure uplift, halo, cannibalization and ROI of recently finished promotions."""

    job_name = "mart_promo_effectiveness"
    pipeline = "promo_pricing"
    input_tables = (
        Tables.DIM_PROMOTION,
        Tables.BRIDGE_PRICE_PROMO_DAILY,
        Tables.FACT_SALES_LINE,
        Tables.FEAT_PRICE_ELASTICITY,
        Tables.V_PRODUCT_CURRENT,
        Tables.DIM_STORE,
        Tables.MART_PROMO_EFFECTIVENESS,
    )
    output_tables = (Tables.MART_PROMO_EFFECTIVENESS,)
    spark_profile = "large"

    # ---------------------------------------------------------------------------------- settings
    def _setting(self, name, default, cast):
        """Job parameter, then ``promo_effectiveness.<name>`` in config, then the default."""
        value = self.param(name)
        if value in (None, ""):
            value = self.config.get("promo_effectiveness.%s" % name, default)
        try:
            return cast(value) if value is not None else None
        except (TypeError, ValueError):
            raise ConfigError("invalid %s for %s: %r" % (name, self.job_name, value), key=name)

    def settings(self):
        mode = str(self.param("mode", "incremental")).lower()
        if mode != "incremental":
            raise ConfigError("%s only runs incrementally; history mode is "
                              "sql/marts/mart_promo_effectiveness.hql (run_heavy_backfill.py --job "
                              "promo_effectiveness_history)" % self.job_name, key="mode")
        settings = {
            "pre_days": self._setting("pre_days", DEFAULT_PRE_DAYS, int),
            "post_days": self._setting("post_days", DEFAULT_POST_DAYS, int),
            "reevaluation_days": self._setting("reevaluation_days", DEFAULT_REEVALUATION_DAYS, int),
            "min_clean_pre_days": self._setting("min_clean_pre_days", DEFAULT_MIN_CLEAN_PRE_DAYS, int),
            "max_promo_days": self._setting("max_promo_days", DEFAULT_MAX_PROMO_DAYS, int),
            "default_funding_pct": self._setting("default_funding_pct", DEFAULT_SUPPLIER_FUNDING_PCT, float),
            "min_promo_units": self._setting("min_promo_units", DEFAULT_MIN_PROMO_UNITS, int),
            "seasonality_years": self._setting("seasonality_years", DEFAULT_SEASONALITY_YEARS, int),
            "use_seasonality": bool(self.param("use_seasonality", True, cast=bool)),
            "promo_ids": self.param("promo_ids", cast=list) or [],
        }
        if settings["pre_days"] < 7 or settings["post_days"] < 1:
            raise ConfigError("pre_days must be >= 7 and post_days >= 1 (got %(pre_days)s / %(post_days)s)"
                              % settings, key="pre_days")
        return settings

    def pre_checks(self):
        super(PromoEffectivenessJob, self).pre_checks()
        self.settings()
        if not self.param("skip_input_check", False, cast=bool):
            # the promo window ends post_days before the run date, but the late-arrival
            # handler restates the last 7 days: today's partition must be there
            self.assert_partition_has_data(Tables.FACT_SALES_LINE, "sale_dt")

    # ---------------------------------------------------------------------------------- inputs
    def load_promotions(self, settings):
        promos = promos_to_evaluate(self.read_table(Tables.DIM_PROMOTION), self.run_date,
                                    pre_days=settings["pre_days"], post_days=settings["post_days"],
                                    reevaluation_days=settings["reevaluation_days"],
                                    promo_ids=settings["promo_ids"], max_promo_days=settings["max_promo_days"])
        return self.persist(promos)

    def load_seasonality(self, settings, window_start, products):
        """Category seasonality indices from ``seasonality_years`` of weekly sales, or None."""
        if not settings["use_seasonality"]:
            self.logger.info("Seasonality adjustment disabled (use_seasonality=false)")
            return None
        try:
            from store_analytics.features.seasonality import compute_seasonality_indices
        except ImportError as exc:
            self.logger.warning("features.seasonality not importable (%s); baselines are not seasonality "
                                "adjusted", exc)
            self.add_metric("seasonality_skipped", 1)
            return None
        years = max(int(settings["seasonality_years"]), 1)
        history_start = window_start - datetime.timedelta(days=364 * years)
        # TODO(NS): ~2 years of fact_sales_line is the most expensive read of this job; switch to
        #           product_demand_features.seasonality_index once it covers every category (RDE-2240)
        history = self.read_table(Tables.FACT_SALES_LINE,
                                  self.partition_range_filter("sale_dt", history_start,
                                                              window_start - datetime.timedelta(days=1)),
                                  columns=["sku_id", "qty", "is_return", "sale_dt"])
        weekly = weekly_category_units(history, products)
        indices = compute_seasonality_indices(weekly, ["category_cd"], "week_start_dt", "units", years=years)
        return normalize_seasonality(indices)

    def existing_rows(self, months):
        """Rows already in the affected promo_end_month partitions (materialised: the same
        partitions are overwritten afterwards and Hive refuses to overwrite a table that is
        being read from)."""
        existing = self.read_table(Tables.MART_PROMO_EFFECTIVENESS, {"promo_end_month": sorted(months)})
        return existing.select(*OUTPUT_COLUMNS).localCheckpoint(eager=True)

    # ---------------------------------------------------------------------------------- execute
    def execute(self):
        settings = self.settings()
        promos = self.load_promotions(settings)
        promo_rows = promos.select("promo_id", "promo_type", "pre_start_dt", "post_end_dt", "promo_end_month",
                                   "budget_amt").collect()
        if not promo_rows:
            return self.skip("no promotion finished its post-promotion window in the last %d day(s)"
                             % settings["reevaluation_days"], promos_evaluated=0)
        window_start, window_end = evaluation_window(promo_rows)
        months = sorted(set(row["promo_end_month"] for row in promo_rows))
        self.logger.info("Evaluating %d promotion(s) ending in %s; reading %s .. %s", len(promo_rows),
                         ", ".join(months), window_start, window_end)

        products = self.read_table(Tables.V_PRODUCT_CURRENT,
                                   columns=["sku_id", "category_cd", "unit_cost", "dept_cd"])
        stores = self.read_table(Tables.DIM_STORE, columns=["store_id", "region_cd"])
        window_filter = self.partition_range_filter("calendar_dt", window_start, window_end)
        bridge = self.read_table(Tables.BRIDGE_PRICE_PROMO_DAILY, window_filter,
                                 columns=["sku_id", "store_id", "calendar_dt", "regular_price", "effective_price",
                                          "active_promo_ids", "best_promo_id", "is_on_promo", "is_clearance"])
        sales = self.read_table(Tables.FACT_SALES_LINE,
                                self.partition_range_filter("sale_dt", window_start, window_end),
                                columns=["txn_id", "sku_id", "store_id", "qty", "net_amt", "cost_amt", "margin_amt",
                                         "is_return", "sale_dt"])
        sales = self.persist(sales.where(~_bool("is_return")))

        daily = self.persist(build_promo_sales_frame(promos, bridge, sales, products, stores))
        seasonality = self.load_seasonality(settings, window_start, products)
        baseline = self.persist(estimate_baseline(daily, GROUP_COLS, seasonality,
                                                  min_clean_days=settings["min_clean_pre_days"]))
        uplift = compute_uplift(daily, baseline, GROUP_COLS)

        cells = daily.select("promo_id", "sku_id", "store_id", "category_cd", "region_cd").distinct()
        lines = (sales.join(F.broadcast(products.select("sku_id", "category_cd")), "sku_id", "left")
                 .join(F.broadcast(stores), "store_id", "left"))
        halo = estimate_halo(lines, cells, promos, GROUP_COLS)
        cannibalization = estimate_cannibalization(lines, cells, promos, GROUP_COLS)
        dip = post_promo_dip(daily, baseline, GROUP_COLS)
        elasticity = average_elasticity(cells, latest_elasticity(self.load_elasticity()), GROUP_COLS)

        funding = promos.select("promo_id", "funding_supplier_id", "funding_pct")
        evaluated = (uplift
                     .join(halo, list(GROUP_COLS), "left")
                     .join(cannibalization, list(GROUP_COLS), "left")
                     .join(dip, list(GROUP_COLS), "left")
                     .join(elasticity, list(GROUP_COLS), "left")
                     .join(F.broadcast(funding), "promo_id", "left"))
        evaluated = compute_roi(evaluated, settings["default_funding_pct"])
        evaluated = classify_effectiveness(evaluated, settings["min_promo_units"])
        output = self.persist(assemble_output(evaluated, promos))

        metrics = self.summarize(output, baseline, promo_rows)
        metrics.update(self.data_warnings(cells, daily))
        self.check_output(metrics)
        self.log_rollup(output)
        merged = merge_with_existing(output, self.existing_rows(months))
        self.write_table(merged, Tables.MART_PROMO_EFFECTIVENESS)
        metrics["partitions_written"] = len(months)
        if metrics.get("groups_without_baseline"):
            metrics["status"] = STATUS_PARTIAL
            metrics["partial_reason"] = "%d promo x category x region group(s) without a baseline" \
                                        % metrics["groups_without_baseline"]
        return metrics

    def load_elasticity(self):
        """Elasticity features of the last 8 weeks (the latest week per SKU is used)."""
        start = self.run_date - datetime.timedelta(days=56)
        return self.read_table(Tables.FEAT_PRICE_ELASTICITY,
                               self.partition_range_filter("as_of_week", start, self.run_date),
                               columns=["sku_id", "elasticity_coef", "elasticity_band", "as_of_week"])

    # ---------------------------------------------------------------------------------- reporting
    def summarize(self, output, baseline, promo_rows):
        """Run metrics from the (small) output and baseline frames."""
        summary = output.agg(
            F.count(F.lit(1)).alias("rows"),
            F.countDistinct("promo_id").alias("promos"),
            F.sum("discount_cost_amt").alias("discount_cost"),
            F.sum("incremental_net_amt").alias("incremental_net"),
            F.sum(F.when(F.col("effectiveness_band") == "INSUFFICIENT_DATA", 1).otherwise(0)).alias("insufficient"),
            F.sum(F.when(F.col("effectiveness_band").isin("EFFECTIVE", "HIGHLY_EFFECTIVE"), 1).otherwise(0))
             .alias("effective"),
            F.sum(F.when(F.col("baseline_units").isNull(), 1).otherwise(0)).alias("no_baseline"),
        ).collect()[0]
        methods = dict((row["baseline_method"], row["count"])
                       for row in baseline.groupBy("baseline_method").count().collect())
        cost_by_promo = dict((row["promo_id"], float(row["cost"] or 0.0)) for row in
                             output.groupBy("promo_id").agg(F.sum("discount_cost_amt").alias("cost")).collect())
        over_budget = []
        for row in promo_rows:
            budget = float(row["budget_amt"]) if row["budget_amt"] is not None else None
            spent = cost_by_promo.get(row["promo_id"], 0.0)
            if budget and spent > budget * 1.1:
                over_budget.append(row["promo_id"])
                self.logger.warning("Promotion %s gave away %.2f against a budget of %.2f",
                                    row["promo_id"], spent, budget)
        return {
            "promos_selected": len(promo_rows),
            "promos_evaluated": int(summary["promos"] or 0),
            "rows_evaluated": int(summary["rows"] or 0),
            "discount_cost_amt": round(float(summary["discount_cost"] or 0.0), 2),
            "incremental_net_amt": round(float(summary["incremental_net"] or 0.0), 2),
            "groups_effective": int(summary["effective"] or 0),
            "groups_insufficient_data": int(summary["insufficient"] or 0),
            "groups_without_baseline": int(summary["no_baseline"] or 0),
            "baseline_clean_pre": int(methods.get("CLEAN_PRE", 0)),
            "baseline_pre_all": int(methods.get("PRE_ALL", 0)),
            "promos_over_budget": len(over_budget),
        }

    def data_warnings(self, cells, daily):
        """Counts of stacked-promotion cells and bridge rows with an implausible promo price."""
        overlaps = overlapping_promotions(cells).limit(1000).collect()
        for row in overlaps[:10]:
            self.logger.warning("%s at %s is part of %d promotions evaluated together: %s", row["sku_id"],
                                row["store_id"], row["promos"], ", ".join(row["promo_ids"]))
        anomalies = bridge_price_anomalies(daily).groupBy("promo_id").count().collect()
        for row in anomalies:
            self.logger.warning("%s: %d promo-day row(s) on promotion without a price reduction in the bridge",
                                row["promo_id"], row["count"])
        return {"overlapping_cells": len(overlaps),
                "price_anomaly_rows": int(sum(row["count"] for row in anomalies))}

    def log_rollup(self, output):
        for row in promo_rollup(output).collect():
            self.logger.info("%s %-8s units %s vs baseline %.1f (uplift %s%%), discount %.2f, incremental margin "
                             "%.2f, funding %.2f, %d region(s)", row["promo_id"], row["promo_type"], row["promo_units"],
                             row["baseline_units"] or 0.0,
                             "%.1f" % row["uplift_pct"] if row["uplift_pct"] is not None else "-",
                             row["discount_cost"] or 0.0, row["incremental_margin"] or 0.0, row["funding"] or 0.0,
                             row["regions"])

    def check_output(self, metrics):
        if metrics["rows_evaluated"] == 0:
            raise DataQualityError("none of the %d selected promotion(s) has a promoted cell in "
                                   "bridge_price_promo_daily -- is the bridge loaded for the window?"
                                   % metrics["promos_selected"], rule_id="PROMO_EFF_NO_CELLS")
        missing = metrics["promos_selected"] - metrics["promos_evaluated"]
        if missing:
            self.logger.warning("%d selected promotion(s) had no promoted cell in the bridge", missing)
            self.add_metric("promos_without_cells", missing)


def promo_end_month_for(end_date):
    """Partition value of a promotion ending on ``end_date``."""
    return month_id(parse_date(end_date))


if __name__ == "__main__":
    import sys
    sys.exit(PromoEffectivenessJob.main())
