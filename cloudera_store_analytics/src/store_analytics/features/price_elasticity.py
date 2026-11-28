"""
Own-price and cross-price elasticity per sku x store cluster.

Writes ``synth_features.price_elasticity_features`` (partition ``as_of_week``, the Sunday that
starts the last observation week).  Read by analytics/promo_effectiveness.py,
sql/marts/mart_promo_effectiveness.hql and scoring/demand_forecast_scoring.py (price
adjustment factor of the demand forecast).

Modes (``--param mode=...``)
----------------------------
``weekly`` (default, Sundays from wf_features_scoring_daily)
    One as_of_week: the last completed fiscal week before the run date.
``backfill`` (heavy_jobs.yaml ``price_elasticity_backfill``, after a bridge rebuild)
    Every as_of_week between ``start_date`` and ``end_date`` (both snapped to Sundays), in
    chunks of ``chunk_weeks`` (13).  Each chunk reads ``lookback_weeks`` of history before
    its first week once and fans the observations out to the chunk's as_of weeks, then
    writes its partitions before the next chunk starts.

Method (sql/marts/heavy_price_elasticity_backfill.hql is the Hive duplicate - keep in step)
--------------------------------------------------------------------------------------
* weekly observations per sku x store cluster: units from fact_sales_line (store channel,
  returns netted), price = store-day average effective price from bridge_price_promo_daily,
  promo / clearance shares = share of store-days on promo / clearance;
* dropped from the fit: weeks without sales or price, clearance-heavy weeks (> 50 % of
  store-days), weeks sold in fewer than 3 stores of the cluster, prices below 0.2x or above
  3x the sku-cluster median (keying errors, RDE-1940);
* y = ln(units / season_idx) with a category seasonality index (same week last year
  relative to the trailing 52 weeks, clamped to [0.5, 2.0], 1.0 without a full prior year),
  x = ln(price);
* ln(units) = a + b ln(price) by ordinary least squares from aggregated sums over the
  ``lookback_weeks`` observations ending at as_of_week:
  Sxx = sum(x2) - sum(x)^2/n, Syy = sum(y2) - sum(y)^2/n, Sxy = sum(xy) - sum(x)sum(y)/n,
  b = Sxy/Sxx, r2 = Sxy^2/(Sxx Syy), se(b) = sqrt((Syy - b Sxy)/(n-2)/Sxx).
  A coefficient needs ``min_weeks_observed`` (12) weeks and ``min_distinct_prices`` (3);
* promo_lift_pct = mean units of promo weeks / mean units of other weeks - 1 (percent);
* cross elasticity: ln(units_i) on ln(price_j) for the ``cross_candidates`` best selling skus j
  of the same subcategory; the largest positive coefficient (a substitute) is published;
* elasticity_band = business_rules.elasticity_band (BR-13), expressed as a column.

Production volume: bridge ~87B sku x store x day rows for 5 years (~48M per day), weekly
observations ~1.1B rows for 5 years, x52 after the as_of fan-out.  Weekly run 40-70 minutes
on the heavy profile; the 5-year backfill 14-20 h in 13-week chunks.

Change history
--------------
2020-10   RDE-951   PN  first version (per-sku numpy fit through a grouped pandas UDF)
2021-11   RDE-1430  PN  OLS from aggregated sums, 6x faster, no Arrow on the executors
2022-08   RDE-1735  KM  cross elasticity against the top-10 substitutes of the subcategory
2023-05   RDE-1940  PN  clearance-heavy weeks and price outliers excluded, seasonality index
2024-01   RDE-2266  PN  bands from business_rules constants (ELASTIC up to 3.0)
"""
import collections
import datetime
import logging

from pyspark import StorageLevel
from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType, IntegerType, StringType, StructField, StructType

from store_analytics.common import business_rules
from store_analytics.common.constants import STATUS_PARTIAL
from store_analytics.common.dataframe_utils import add_audit_columns, assert_columns
from store_analytics.common.date_utils import (
    add_days,
    fiscal_period_id,
    format_date,
    is_week_end,
    week_start,
)
from store_analytics.common.exceptions import ConfigError, DataQualityError
from store_analytics.common.job_base import SparkJob
from store_analytics.common.logging_utils import Timer
from store_analytics.common.table_registry import Tables
from store_analytics.features.basket_affinity import UNCLUSTERED, resolve_store_clusters

LOG = logging.getLogger(__name__)

HEAVY_JOB_KEY = "price_elasticity_backfill"

DEFAULTS = collections.OrderedDict([
    ("mode", "weekly"),
    ("lookback_weeks", 52),
    ("min_weeks_observed", 12),
    ("min_distinct_prices", 3),
    ("cross_candidates", 10),
    ("min_selling_stores", 3),
    ("max_clearance_share", 0.5),
    ("outlier_low", 0.2),
    ("outlier_high", 3.0),
    ("promo_week_share", 0.5),
    ("min_promo_weeks", 2),
    ("min_base_weeks", 4),
    ("use_seasonality", True),
    ("season_floor", 0.5),
    ("season_cap", 2.0),
    ("sales_channel", "STORE"),
    ("chunk_weeks", 13),
    ("max_backfill_weeks", 270),
    ("check_inputs", True),
    ("drift_report", True),
    ("max_band_change_pct", 15.0),
    ("validate_output", True),
    ("exclusion_report", True),
])

#: price_elasticity_features columns in table order (partition column last)
OUTPUT_COLUMNS = (
    "product_sk", "sku_id", "category_cd", "store_cluster_id", "weeks_observed", "avg_price", "price_cv",
    "elasticity_coef", "elasticity_std_err", "r_squared", "promo_lift_pct", "cross_elasticity_top_sku",
    "cross_elasticity_coef", "elasticity_band", "load_ts", "as_of_week",
)

SALES_COLUMNS = ("sale_dt", "sku_id", "store_id", "channel", "qty", "is_return", "net_amt_usd")
BRIDGE_COLUMNS = ("calendar_dt", "sku_id", "store_id", "regular_price", "effective_price", "is_on_promo",
                  "is_clearance", "best_promo_discount_pct")
PRODUCT_COLUMNS = ("product_sk", "sku_id", "category_cd", "subcategory_cd")
CLUSTER_COLUMNS = ("store_id", "store_cluster_id", "fiscal_period_id")

#: minimum centred sum of squares of ln(price): below it the price did not move
MIN_PRICE_VARIATION = 1e-9
#: negative residual sums of squares down to this size are rounding noise of a perfect fit
RESIDUAL_TOLERANCE = 1e-9

Chunk = collections.namedtuple("Chunk", "first_as_of last_as_of obs_start obs_end")


# =======================================================================================
# calendar
# =======================================================================================
def as_of_week_for(run_date):
    """Sunday starting the last *completed* fiscal week on or before ``run_date``.

    A run on Saturday evening (the week end) may use the week that ends that day; any other
    day uses the previous week.  2024-01-15 (Monday) -> 2024-01-07.
    """
    if is_week_end(run_date):
        return week_start(run_date)
    return week_start(run_date) - datetime.timedelta(days=7)


def as_of_weeks_between(start, end):
    """Sundays from the week of ``start`` to the week of ``end`` (inclusive)."""
    first, last = week_start(start), week_start(end)
    weeks = []
    current = first
    while current <= last:
        weeks.append(current)
        current += datetime.timedelta(days=7)
    return weeks


def chunk_as_of_weeks(weeks, chunk_weeks, lookback_weeks):
    """Group as_of weeks into chunks with the observation range each chunk must read."""
    size = max(1, int(chunk_weeks))
    chunks = []
    for index in range(0, len(weeks), size):
        group = weeks[index:index + size]
        obs_start = group[0] - datetime.timedelta(days=7 * (int(lookback_weeks) - 1))
        obs_end = group[-1] + datetime.timedelta(days=6)
        chunks.append(Chunk(group[0], group[-1], obs_start, obs_end))
    return chunks


def week_start_col(date_col):
    """Sunday of the week of a date / 'YYYY-MM-DD' column, as a 'YYYY-MM-DD' string."""
    column = F.to_date(F.col(date_col)) if isinstance(date_col, str) else F.to_date(date_col)
    return F.date_format(F.date_sub(F.next_day(column, "SUN"), 7), "yyyy-MM-dd")


def week_period_frame(spark, start, end):
    """(week_start_dt, fiscal_period_id) for every Sunday in ``[start, end]``."""
    rows = [(format_date(w), fiscal_period_id(w)) for w in as_of_weeks_between(start, end)]
    schema = StructType([StructField("week_start_dt", StringType(), False),
                         StructField("fiscal_period_id", StringType(), False)])
    return spark.createDataFrame(rows, schema)


def weekly_store_clusters(spark, assignments_df, start, end):
    """store_id x week_start_dt -> store_cluster_id (nearest period assignment of the store)."""
    weeks = week_period_frame(spark, start, end)
    period_ids = sorted(set(fiscal_period_id(w) for w in as_of_weeks_between(start, end)))
    by_period = resolve_store_clusters(spark, assignments_df, period_ids)
    return (by_period.join(F.broadcast(weeks), by_period["period_id"] == weeks["fiscal_period_id"], "inner")
                     .select("store_id", "week_start_dt", "store_cluster_id"))


# =======================================================================================
# weekly observations
# =======================================================================================
def _attach_cluster(df, store_week_clusters):
    joined = df.join(F.broadcast(store_week_clusters), ["store_id", "week_start_dt"], "left")
    return joined.withColumn("store_cluster_id",
                             F.coalesce(F.col("store_cluster_id"), F.lit(UNCLUSTERED)).cast(IntegerType()))


def weekly_units(sales_df, store_week_clusters, channel="STORE"):
    """Net weekly units per sku x cluster from sales lines (returns netted out)."""
    assert_columns(sales_df, SALES_COLUMNS)
    sales = sales_df
    if channel:
        sales = sales.where(F.col("channel") == channel)
    sales = sales.withColumn("week_start_dt", week_start_col("sale_dt"))
    sales = _attach_cluster(sales, store_week_clusters)
    signed_qty = F.when(F.coalesce(F.col("is_return"), F.lit(False)), -F.abs(F.col("qty"))).otherwise(F.col("qty"))
    return (sales.groupBy("week_start_dt", "sku_id", "store_cluster_id")
                 .agg(F.sum(signed_qty).alias("units"),
                      F.sum("net_amt_usd").alias("net_amt_usd"),
                      F.countDistinct("store_id").alias("selling_stores")))


def weekly_prices(bridge_df, store_week_clusters):
    """Weekly shelf price per sku x cluster: store-day averages from the price/promo bridge."""
    assert_columns(bridge_df, BRIDGE_COLUMNS)
    bridge = bridge_df.where(F.col("effective_price") > 0)
    bridge = bridge.withColumn("week_start_dt", week_start_col("calendar_dt"))
    bridge = _attach_cluster(bridge, store_week_clusters)
    as_share = lambda flag: F.avg(F.when(F.coalesce(F.col(flag), F.lit(False)), F.lit(1.0)).otherwise(F.lit(0.0)))
    return (bridge.groupBy("week_start_dt", "sku_id", "store_cluster_id")
                  .agg(F.avg(F.col("effective_price").cast("double")).alias("avg_price"),
                       F.avg(F.col("regular_price").cast("double")).alias("avg_regular_price"),
                       as_share("is_on_promo").alias("promo_day_share"),
                       as_share("is_clearance").alias("clearance_day_share"),
                       F.avg(F.coalesce(F.col("best_promo_discount_pct").cast("double"), F.lit(0.0)))
                        .alias("avg_promo_discount_pct"),
                       F.count(F.lit(1)).alias("store_days")))


def build_weekly_price_qty(sales_df, bridge_df, store_week_clusters, channel="STORE"):
    """Weekly observations: week_start, sku_id, store_cluster_id, units, avg_price and shares.

    Inner join of units and prices: a week without a price cannot be fitted and a week
    without sales has no log.  ``week_start`` is a DATE (the notebook frames use the same
    name), ``week_start_dt`` the string form used for joins.
    """
    units = weekly_units(sales_df, store_week_clusters, channel)
    prices = weekly_prices(bridge_df, store_week_clusters)
    weekly = units.join(prices, ["week_start_dt", "sku_id", "store_cluster_id"], "inner")
    return weekly.withColumn("week_start", F.to_date(F.col("week_start_dt")))


def category_season_index(weekly_df, products_df, floor=0.5, cap=2.0):
    """Category seasonality per week x cluster: last year's relative level of the same week.

    level(w) = category units of week w / mean of the trailing 52 weeks; season_idx(w) =
    level(w - 52 weeks), clamped to [floor, cap].  1.0 when last year's week is missing,
    its trailing window is shorter than 52 weeks, or LAG(52) does not land on w - 364 days
    (a gap in the weekly series).
    """
    category_weeks = (weekly_df.where(F.col("units") > 0)
                               .join(F.broadcast(products_df.select("sku_id", "category_cd")), "sku_id", "inner")
                               .groupBy("week_start_dt", "category_cd", "store_cluster_id")
                               .agg(F.sum("units").cast("double").alias("category_units")))
    series = Window.partitionBy("category_cd", "store_cluster_id").orderBy("week_start_dt")
    trailing = series.rowsBetween(-51, 0)
    levels = (category_weeks.withColumn("level", F.col("category_units") / F.avg("category_units").over(trailing))
                            .withColumn("trailing_weeks", F.count(F.lit(1)).over(trailing)))
    lagged = (levels.withColumn("ly_level", F.lag("level", 52).over(series))
                    .withColumn("ly_trailing_weeks", F.lag("trailing_weeks", 52).over(series))
                    .withColumn("ly_week_start_dt", F.lag("week_start_dt", 52).over(series)))
    expected_ly = F.date_format(F.date_sub(F.to_date(F.col("week_start_dt")), 364), "yyyy-MM-dd")
    usable = (F.col("ly_level").isNotNull() & (F.col("ly_trailing_weeks") >= 52)
              & (F.col("ly_week_start_dt") == expected_ly))
    season = F.when(usable, F.greatest(F.lit(float(floor)), F.least(F.lit(float(cap)), F.col("ly_level")))) \
              .otherwise(F.lit(1.0))
    return lagged.select("week_start_dt", "category_cd", "store_cluster_id", season.alias("season_idx"))


def apply_seasonality(weekly_df, products_df, season_df):
    """Attach season_idx (1.0 where there is none) through the sku's category."""
    categories = F.broadcast(products_df.select("sku_id", "category_cd").dropDuplicates(["sku_id"]))
    with_category = weekly_df.join(categories, "sku_id", "left")
    joined = with_category.join(season_df, ["week_start_dt", "category_cd", "store_cluster_id"], "left")
    return joined.withColumn("season_idx", F.coalesce(F.col("season_idx"), F.lit(1.0)))


def filter_valid_observations(weekly_df, min_selling_stores=3, max_clearance_share=0.5, outlier_low=0.2,
                              outlier_high=3.0, promo_week_share=0.5):
    """Weekly observations usable for the log-log fit, with x/y columns.

    Accepts the job's weekly frame or notebook frames that carry ``clearance_week`` /
    ``promo_days`` instead of the shares and may lack ``selling_stores``.  Adds
    ``log_price`` and ``log_units`` (ln(units / season_idx) when a seasonality index is
    present) unless the frame already has them, and ``is_promo_week``.
    """
    assert_columns(weekly_df, ("sku_id", "store_cluster_id", "units", "avg_price"))
    obs = weekly_df.where((F.col("units") > 0) & (F.col("avg_price") > 0))
    if "clearance_day_share" in obs.columns:
        obs = obs.where(F.coalesce(F.col("clearance_day_share"), F.lit(0.0)) <= float(max_clearance_share))
    elif "clearance_week" in obs.columns:
        obs = obs.where(F.coalesce(F.col("clearance_week").cast("int"), F.lit(0)) == 0)
    if "selling_stores" in obs.columns and min_selling_stores:
        obs = obs.where(F.col("selling_stores") >= int(min_selling_stores))

    medians = (obs.groupBy("sku_id", "store_cluster_id")
                  .agg(F.expr("percentile_approx(CAST(avg_price AS DOUBLE), 0.5, 1000)").alias("_median_price")))
    obs = obs.join(medians, ["sku_id", "store_cluster_id"], "inner")
    price = F.col("avg_price").cast("double")
    obs = obs.where((price >= F.lit(float(outlier_low)) * F.col("_median_price"))
                    & (price <= F.lit(float(outlier_high)) * F.col("_median_price"))).drop("_median_price")

    if "log_price" not in obs.columns:
        obs = obs.withColumn("log_price", F.log(price))
    if "log_units" not in obs.columns:
        units = F.col("units").cast("double")
        if "season_idx" in obs.columns:
            units = units / F.coalesce(F.col("season_idx"), F.lit(1.0))
        obs = obs.withColumn("log_units", F.log(units))
    if "promo_day_share" in obs.columns:
        promo = F.coalesce(F.col("promo_day_share"), F.lit(0.0)) >= float(promo_week_share)
    elif "promo_days" in obs.columns:
        promo = F.coalesce(F.col("promo_days"), F.lit(0)) >= int(round(7 * float(promo_week_share)))
    else:
        promo = F.lit(False)
    return obs.withColumn("is_promo_week", promo)


def fan_out_to_as_of_weeks(obs_df, first_as_of, last_as_of, lookback_weeks):
    """Copy each observation to every as_of week of the chunk whose lookback window holds it.

    An observation of week w belongs to as_of weeks w, w+7, ..., w+7*(lookback-1); only the
    offsets landing in [first_as_of, last_as_of] are generated (``sequence`` with computed
    bounds instead of the Hive ``posexplode(split(space(n)))`` plus filter join).
    """
    week = F.to_date(F.col("week_start_dt"))
    first = F.to_date(F.lit(format_date(first_as_of)))
    last = F.to_date(F.lit(format_date(last_as_of)))
    lo = F.greatest(F.lit(0), F.ceil(F.datediff(first, week) / F.lit(7.0)).cast("int"))
    hi = F.least(F.lit(int(lookback_weeks) - 1), F.floor(F.datediff(last, week) / F.lit(7.0)).cast("int"))
    ranged = obs_df.withColumn("_lo", lo).withColumn("_hi", hi).where(F.col("_lo") <= F.col("_hi"))
    exploded = ranged.withColumn("_offset", F.explode(F.expr("sequence(_lo, _hi)")))
    as_of = F.date_format(F.expr("date_add(to_date(week_start_dt), 7 * _offset)"), "yyyy-MM-dd")
    return exploded.withColumn("as_of_week", as_of).drop("_lo", "_hi", "_offset")


# =======================================================================================
# fitting
# =======================================================================================
def fit_log_log_elasticity(obs_df, group_cols=("sku_id", "store_cluster_id"), x_col="log_price",
                           y_col="log_units", min_weeks=12, min_distinct_prices=3):
    """Closed-form OLS of ``y_col`` on ``x_col`` per group from aggregated sums.

    Returns the group columns plus weeks_observed, avg_price, price_cv, distinct_prices,
    elasticity_coef, elasticity_intercept, elasticity_std_err and r_squared.  The fit is
    NULL when the group has fewer than ``min_weeks`` observations, fewer than
    ``min_distinct_prices`` distinct (cent-rounded) prices or no variation in x; the standard
    error additionally needs n > 2 and r_squared variation in y.  Numerically identical to a
    per-group least-squares solve at our price ranges (checked in the exploration notebook).
    """
    groups = list(group_cols)
    assert_columns(obs_df, groups + [x_col, y_col])
    x, y = F.col(x_col).cast("double"), F.col(y_col).cast("double")
    price = F.col("avg_price").cast("double") if "avg_price" in obs_df.columns else F.exp(x)
    sums = obs_df.groupBy(*groups).agg(
        F.count(F.lit(1)).alias("n"),
        F.sum(x).alias("sx"), F.sum(y).alias("sy"),
        F.sum(x * x).alias("sxx"), F.sum(y * y).alias("syy"), F.sum(x * y).alias("sxy"),
        F.sum(price).alias("sp"), F.sum(price * price).alias("spp"),
        F.countDistinct(F.round(price, 2)).alias("distinct_prices"),
    )
    n = F.col("n").cast("double")
    cxx = F.col("sxx") - F.col("sx") * F.col("sx") / n
    cyy = F.col("syy") - F.col("sy") * F.col("sy") / n
    cxy = F.col("sxy") - F.col("sx") * F.col("sy") / n
    centred = sums.withColumn("cxx", cxx).withColumn("cyy", cyy).withColumn("cxy", cxy)

    fittable = ((F.col("n") >= int(min_weeks)) & (F.col("distinct_prices") >= int(min_distinct_prices))
                & (F.col("cxx") > MIN_PRICE_VARIATION))
    coef = F.when(fittable, F.col("cxy") / F.col("cxx"))
    # an exact fit leaves a residual sum of a few -1e-15 from the cancellation in the centred
    # sums; anything within the tolerance is a zero residual, not a failed fit
    raw_residual_ss = F.col("cyy") - (F.col("cxy") / F.col("cxx")) * F.col("cxy")
    residual_ss = F.greatest(raw_residual_ss, F.lit(0.0))
    std_err = F.when(fittable & (F.col("n") > 2) & (raw_residual_ss >= -RESIDUAL_TOLERANCE),
                     F.sqrt(residual_ss / (n - F.lit(2.0)) / F.col("cxx")))
    r_squared = F.when(fittable & (F.col("cyy") > MIN_PRICE_VARIATION),
                       (F.col("cxy") * F.col("cxy")) / (F.col("cxx") * F.col("cyy")))
    mean_price = F.col("sp") / n
    variance = F.col("spp") / n - mean_price * mean_price
    price_cv = F.when((F.col("sp") > 0) & (variance > 0), F.sqrt(variance) / mean_price).otherwise(F.lit(0.0))
    intercept = F.when(fittable, (F.col("sy") - coef * F.col("sx")) / n)
    return centred.select(
        *(groups + [
            F.col("n").cast(IntegerType()).alias("weeks_observed"),
            mean_price.alias("avg_price"),
            price_cv.alias("price_cv"),
            F.col("distinct_prices").cast(IntegerType()).alias("distinct_prices"),
            coef.alias("elasticity_coef"),
            intercept.alias("elasticity_intercept"),
            std_err.alias("elasticity_std_err"),
            r_squared.alias("r_squared"),
        ]))


def estimate_promo_lift(obs_df, group_cols=("sku_id", "store_cluster_id"), min_promo_weeks=2, min_base_weeks=4):
    """promo_lift_pct per group: mean promo-week units over mean other-week units, minus 1, in percent."""
    groups = list(group_cols)
    assert_columns(obs_df, groups + ["units", "is_promo_week"])
    promo = F.coalesce(F.col("is_promo_week"), F.lit(False))
    units = F.col("units").cast("double")
    sums = obs_df.groupBy(*groups).agg(
        F.sum(F.when(promo, units).otherwise(F.lit(0.0))).alias("promo_units"),
        F.sum(F.when(promo, F.lit(1)).otherwise(F.lit(0))).alias("promo_weeks"),
        F.sum(F.when(promo, F.lit(0.0)).otherwise(units)).alias("base_units"),
        F.sum(F.when(promo, F.lit(0)).otherwise(F.lit(1))).alias("base_weeks"),
    )
    lift = F.when((F.col("promo_weeks") >= int(min_promo_weeks)) & (F.col("base_weeks") >= int(min_base_weeks))
                  & (F.col("base_units") > 0),
                  ((F.col("promo_units") / F.col("promo_weeks"))
                   / (F.col("base_units") / F.col("base_weeks")) - F.lit(1.0)) * F.lit(100.0))
    return sums.select(*(groups + [lift.alias("promo_lift_pct"), "promo_weeks", "base_weeks"]))


def select_cross_candidates(obs_df, products_df, n_candidates=10):
    """Top ``n_candidates`` skus by units per subcategory x cluster (potential substitutes)."""
    with_sub = obs_df.join(F.broadcast(products_df.select("sku_id", "subcategory_cd")), "sku_id", "inner")
    volume = with_sub.groupBy("subcategory_cd", "store_cluster_id", "sku_id").agg(F.sum("units").alias("total_units"))
    rank = F.row_number().over(Window.partitionBy("subcategory_cd", "store_cluster_id")
                               .orderBy(F.col("total_units").desc(), F.col("sku_id").asc()))
    return (volume.withColumn("_volume_rank", rank)
                  .where(F.col("_volume_rank") <= int(n_candidates))
                  .select("subcategory_cd", "store_cluster_id", F.col("sku_id").alias("substitute_sku")))


def cross_elasticity(obs_df, products_df, n_candidates=10, min_weeks=12, as_of_range=None, lookback_weeks=52):
    """Strongest positive cross-price coefficient per sku x cluster (optionally per as_of_week).

    The own demand of sku i (``log_units``) is aligned with the price of each candidate j of
    the same subcategory in the same week and cluster and regressed on ln(price_j).  With
    ``as_of_range=(first, last)`` the aligned rows are fanned out like the own-price fit.
    Returns keys + cross_elasticity_top_sku + cross_elasticity_coef.
    """
    assert_columns(obs_df, ("week_start_dt", "sku_id", "store_cluster_id", "log_units", "log_price", "units"))
    candidates = F.broadcast(select_cross_candidates(obs_df, products_df, n_candidates))
    own = obs_df.join(F.broadcast(products_df.select("sku_id", "subcategory_cd")), "sku_id", "inner") \
                .select("week_start_dt", "sku_id", "store_cluster_id", "subcategory_cd", F.col("log_units").alias("y_own"))
    sub_prices = obs_df.select("week_start_dt", F.col("sku_id").alias("substitute_sku"), "store_cluster_id",
                               F.col("log_price").alias("x_sub"))
    aligned = (own.join(candidates, ["subcategory_cd", "store_cluster_id"], "inner")
                  .where(F.col("sku_id") != F.col("substitute_sku"))
                  .join(sub_prices, ["week_start_dt", "substitute_sku", "store_cluster_id"], "inner"))
    keys = ["sku_id", "store_cluster_id"]
    if as_of_range is not None:
        aligned = fan_out_to_as_of_weeks(aligned, as_of_range[0], as_of_range[1], lookback_weeks)
        keys = ["as_of_week"] + keys
    x, y = F.col("x_sub"), F.col("y_own")
    sums = aligned.groupBy(*(keys + ["substitute_sku"])).agg(
        F.count(F.lit(1)).alias("n"), F.sum(x).alias("sx"), F.sum(y).alias("sy"),
        F.sum(x * x).alias("sxx"), F.sum(x * y).alias("sxy"))
    n = F.col("n").cast("double")
    cxx = F.col("sxx") - F.col("sx") * F.col("sx") / n
    cxy = F.col("sxy") - F.col("sx") * F.col("sy") / n
    fitted = (sums.where((F.col("n") >= int(min_weeks)) & (cxx > MIN_PRICE_VARIATION))
                  .withColumn("cross_coef", cxy / cxx)
                  .where(F.col("cross_coef") > 0))
    best = F.row_number().over(Window.partitionBy(*keys).orderBy(F.col("cross_coef").desc(),
                                                                F.col("substitute_sku").asc()))
    return (fitted.withColumn("_coef_rank", best)
                  .where(F.col("_coef_rank") == 1)
                  .select(*(keys + [F.col("substitute_sku").alias("cross_elasticity_top_sku"),
                                    F.col("cross_coef").alias("cross_elasticity_coef")])))


def elasticity_band_col(coef_col="elasticity_coef", r2_col="r_squared"):
    """business_rules.elasticity_band (BR-13) as a column expression.

    Built from the business_rules thresholds so the Spark output, the reference function
    and the CASE in heavy_price_elasticity_backfill.hql cannot drift apart silently; the
    unit test compares the three on boundary values.
    """
    coef = F.col(coef_col).cast("double")
    r2 = F.col(r2_col).cast("double")
    magnitude = F.abs(coef)
    return (F.when(coef.isNull() | F.isnan(coef), F.lit("INVALID"))
             .when(r2.isNotNull() & ~F.isnan(r2) & (r2 < business_rules.ELASTICITY_MIN_R_SQUARED), F.lit("INVALID"))
             .when(coef > business_rules.ELASTICITY_POSITIVE_TOLERANCE, F.lit("INVALID"))
             .when(magnitude > business_rules.ELASTICITY_PLAUSIBLE_MAX, F.lit("INVALID"))
             .when(magnitude < business_rules.ELASTICITY_INELASTIC_MAX, F.lit("INELASTIC"))
             .when(magnitude <= business_rules.ELASTICITY_UNIT_MAX, F.lit("UNIT_ELASTIC"))
             .when(magnitude <= business_rules.ELASTICITY_ELASTIC_MAX, F.lit("ELASTIC"))
             .otherwise(F.lit("HIGHLY_ELASTIC")))


def assemble_output(fits_df, promo_df, cross_df, products_df, load_ts=None):
    """Join fit, promo lift, cross elasticity and product keys into the table layout."""
    keys = ["as_of_week", "sku_id", "store_cluster_id"]
    frame = (fits_df.join(promo_df.select(*(keys + ["promo_lift_pct"])), keys, "left")
                    .join(cross_df, keys, "left")
                    .join(F.broadcast(products_df.select("sku_id", "product_sk", "category_cd")
                                                 .dropDuplicates(["sku_id"])), "sku_id", "inner"))
    frame = frame.withColumn("elasticity_band", elasticity_band_col())
    frame = add_audit_columns(frame, load_ts)
    return frame.select(
        F.col("product_sk").cast("bigint").alias("product_sk"),
        "sku_id", "category_cd",
        F.col("store_cluster_id").cast(IntegerType()).alias("store_cluster_id"),
        F.col("weeks_observed").cast(IntegerType()).alias("weeks_observed"),
        F.round(F.col("avg_price"), 2).cast(DecimalType(18, 2)).alias("avg_price"),
        F.round(F.col("price_cv"), 6).cast(DecimalType(12, 6)).alias("price_cv"),
        F.col("elasticity_coef").cast("double").alias("elasticity_coef"),
        F.col("elasticity_std_err").cast("double").alias("elasticity_std_err"),
        F.col("r_squared").cast("double").alias("r_squared"),
        F.col("promo_lift_pct").cast("double").alias("promo_lift_pct"),
        "cross_elasticity_top_sku",
        F.col("cross_elasticity_coef").cast("double").alias("cross_elasticity_coef"),
        "elasticity_band", "load_ts", "as_of_week",
    )


# =======================================================================================
# summaries
# =======================================================================================
def summarize_bands(output_df):
    """{as_of_week: {"rows", "invalid", band counts..., "median_valid_coef"}} for metrics/logs."""
    rows = (output_df.groupBy("as_of_week", "elasticity_band").agg(F.count(F.lit(1)).alias("rows"))
                     .collect())
    medians = (output_df.where(F.col("elasticity_band") != "INVALID")
                        .groupBy("as_of_week")
                        .agg(F.expr("percentile_approx(elasticity_coef, 0.5)").alias("median_coef"))
                        .collect())
    summary = collections.OrderedDict()
    for row in sorted(rows, key=lambda r: (r["as_of_week"], r["elasticity_band"])):
        week = summary.setdefault(row["as_of_week"], collections.OrderedDict([("rows", 0)]))
        week["rows"] += int(row["rows"])
        week[row["elasticity_band"].lower()] = int(row["rows"])
    for row in medians:
        if row["as_of_week"] in summary and row["median_coef"] is not None:
            summary[row["as_of_week"]]["median_valid_coef"] = round(float(row["median_coef"]), 4)
    return summary


def band_drift(new_df, prior_df):
    """Band changes and coefficient shift of a rebuild against the published rows.

    Returns {"matched", "new", "dropped", "band_changed", "band_changed_pct",
    "median_abs_coef_shift"}; computed before the overwrite (afterwards the prior rows are
    gone).
    """
    keys = ["as_of_week", "sku_id", "store_cluster_id"]
    new = new_df.select(*(keys + [F.col("elasticity_band").alias("new_band"),
                                  F.col("elasticity_coef").alias("new_coef")]))
    prior = prior_df.select(*(keys + [F.col("elasticity_band").alias("old_band"),
                                      F.col("elasticity_coef").alias("old_coef")]))
    joined = new.join(prior, keys, "full_outer")
    matched = F.col("new_band").isNotNull() & F.col("old_band").isNotNull()
    row = joined.agg(
        F.sum(F.when(matched, 1).otherwise(0)).alias("matched"),
        F.sum(F.when(F.col("old_band").isNull(), 1).otherwise(0)).alias("new"),
        F.sum(F.when(F.col("new_band").isNull(), 1).otherwise(0)).alias("dropped"),
        F.sum(F.when(matched & (F.col("new_band") != F.col("old_band")), 1).otherwise(0)).alias("band_changed"),
        F.expr("percentile_approx(abs(new_coef - old_coef), 0.5)").alias("median_abs_coef_shift"),
    ).collect()[0]
    matched_rows = int(row["matched"] or 0)
    changed = int(row["band_changed"] or 0)
    return collections.OrderedDict([
        ("matched", matched_rows),
        ("new", int(row["new"] or 0)),
        ("dropped", int(row["dropped"] or 0)),
        ("band_changed", changed),
        ("band_changed_pct", round(100.0 * changed / matched_rows, 2) if matched_rows else None),
        ("median_abs_coef_shift", round(float(row["median_abs_coef_shift"]), 4)
            if row["median_abs_coef_shift"] is not None else None),
    ])


#: exclusion reason -> condition on the weekly frame, evaluated in this order (first match wins)
EXCLUSION_REASONS = collections.OrderedDict([
    ("no_sales", "units IS NULL OR units <= 0"),
    ("no_price", "avg_price IS NULL OR avg_price <= 0"),
    ("clearance", "coalesce(clearance_day_share, 0.0) > {max_clearance_share}"),
    ("thin_week", "selling_stores < {min_selling_stores}"),
])


def exclusion_report(weekly_df, valid_df, max_clearance_share=0.5, min_selling_stores=3):
    """Weekly rows per exclusion reason (first matching reason) plus price outliers and kept rows.

    One aggregate over the weekly frame and one count of the valid frame; outliers are what
    remains unexplained, because the median filter needs the per-sku join.
    """
    labels = []
    reason = None
    for name, template in EXCLUSION_REASONS.items():
        condition = F.expr(template.format(max_clearance_share=float(max_clearance_share),
                                           min_selling_stores=int(min_selling_stores)))
        reason = F.when(condition, F.lit(name)) if reason is None else reason.when(condition, F.lit(name))
        labels.append(name)
    reason = reason.otherwise(F.lit("candidate"))
    counts = dict((row["reason"], int(row["rows"])) for row in
                  weekly_df.groupBy(reason.alias("reason")).agg(F.count(F.lit(1)).alias("rows")).collect())
    kept = valid_df.count()
    report = collections.OrderedDict((name, counts.get(name, 0)) for name in labels)
    report["price_outlier"] = max(0, counts.get("candidate", 0) - kept)
    report["kept"] = kept
    report["weekly_rows"] = sum(counts.values())
    return report


#: invariant name -> condition that must hold for every published elasticity row
ELASTICITY_INVARIANTS = collections.OrderedDict([
    ("r_squared_in_range", "r_squared IS NULL OR (r_squared >= -1e-9 AND r_squared <= 1 + 1e-9)"),
    ("std_err_non_negative", "elasticity_std_err IS NULL OR elasticity_std_err >= 0"),
    ("weeks_positive", "weeks_observed > 0"),
    ("price_positive", "avg_price > 0"),
    ("band_known", "elasticity_band IN ('INELASTIC', 'UNIT_ELASTIC', 'ELASTIC', 'HIGHLY_ELASTIC', 'INVALID')"),
    ("coef_has_band", "elasticity_coef IS NOT NULL OR elasticity_band = 'INVALID'"),
    ("cross_not_self", "cross_elasticity_top_sku IS NULL OR cross_elasticity_top_sku <> sku_id"),
])


def validate_elasticity_frame(df):
    """Violations per invariant plus duplicate (as_of_week, sku_id, store_cluster_id) keys."""
    aggregates = [F.sum(F.when(F.coalesce(F.expr(condition), F.lit(False)), F.lit(0)).otherwise(F.lit(1)))
                  .alias(name) for name, condition in ELASTICITY_INVARIANTS.items()]
    aggregates += [F.count(F.lit(1)).alias("_rows"),
                   F.countDistinct("as_of_week", "sku_id", "store_cluster_id").alias("_keys")]
    row = df.agg(*aggregates).collect()[0]
    result = collections.OrderedDict((name, int(row[name] or 0)) for name in ELASTICITY_INVARIANTS)
    result["duplicate_keys"] = int(row["_rows"] or 0) - int(row["_keys"] or 0)
    return result


def restrict_to_categories(products_df, categories):
    """Products of the given category codes only (targeted reruns requested by Pricing)."""
    wanted = [c.strip() for c in (categories or ()) if c and c.strip()]
    if not wanted:
        return products_df
    return products_df.where(F.col("category_cd").isin(*wanted))


def _as_bool(value):
    if isinstance(value, bool):
        return value
    return str(value).strip().lower() in ("1", "true", "yes", "y", "on")


# =======================================================================================
# job
# =======================================================================================
class PriceElasticityJob(SparkJob):
    """Weekly price elasticity features per sku x store cluster (weekly or backfill)."""

    job_name = "feat_price_elasticity"
    pipeline = "promo_pricing"
    input_tables = (
        Tables.BRIDGE_PRICE_PROMO_DAILY,
        Tables.FACT_SALES_LINE,
        Tables.V_PRODUCT_CURRENT,
        Tables.FEAT_STORE_PERFORMANCE,
        Tables.FEAT_PRICE_ELASTICITY,
    )
    output_tables = (Tables.FEAT_PRICE_ELASTICITY,)
    spark_profile = "heavy"

    MODES = ("weekly", "backfill")

    def __init__(self, spark, config, run_date, dry_run=False, params=None):
        super(PriceElasticityJob, self).__init__(spark, config, run_date, dry_run=dry_run, params=params)
        self._heavy_params = self.config.get("heavy_jobs.%s.params" % HEAVY_JOB_KEY) or {}
        self.week_metrics = collections.OrderedDict()

    # ---------------------------------------------------------------------------------
    # settings
    # ---------------------------------------------------------------------------------
    def setting(self, name, cast=None):
        """--param > heavy_jobs.price_elasticity_backfill.params > DEFAULTS."""
        value = self.param(name)
        if value is None:
            value = self._heavy_params.get(name)
        if value is None:
            value = DEFAULTS.get(name)
        if value is None or cast is None:
            return value
        try:
            return _as_bool(value) if cast is bool else cast(value)
        except (TypeError, ValueError) as exc:
            raise ConfigError("invalid value %r for price elasticity setting %s: %s" % (value, name, exc), key=name)

    @property
    def mode(self):
        mode = str(self.setting("mode") or "weekly").strip().lower()
        if mode not in self.MODES:
            raise ConfigError("unknown mode %r for %s (expected one of %s)" % (mode, self.job_name, self.MODES),
                              key="mode")
        return mode

    def as_of_weeks(self):
        if self.mode == "weekly":
            explicit = self.param("as_of_week", cast="date")
            return [week_start(explicit) if explicit else as_of_week_for(self.run_date)]
        start = self.param("start_date", cast="date")
        end = self.param("end_date", cast="date")
        weeks = as_of_weeks_between(start, end)
        if weeks and (weeks[0] != start or weeks[-1] != end):
            self.logger.info("Backfill %s..%s snapped to as_of weeks %s..%s", start, end, weeks[0], weeks[-1])
        limit = self.setting("max_backfill_weeks", int)
        if len(weeks) > limit:
            raise ConfigError("backfill of %d as_of weeks exceeds max_backfill_weeks=%d" % (len(weeks), limit),
                              key="max_backfill_weeks")
        return weeks

    def pre_checks(self):
        super(PriceElasticityJob, self).pre_checks()
        if self.mode == "backfill" and not (self.param("start_date") and self.param("end_date")):
            raise ConfigError("backfill mode needs --start-date and --end-date", key="start_date")
        lookback = self.setting("lookback_weeks", int)
        if lookback < self.setting("min_weeks_observed", int):
            raise ConfigError("lookback_weeks (%d) is shorter than min_weeks_observed" % lookback,
                              key="lookback_weeks")
        if self.setting("check_inputs", bool):
            last_week = self.as_of_weeks()[-1]
            last_day = add_days(last_week, 6)
            # the bridge is the late input (built after the facts); without its last day the
            # newest week would be fitted on six days of prices
            self.assert_partition_has_data(Tables.BRIDGE_PRICE_PROMO_DAILY, "calendar_dt", last_day)

    # ---------------------------------------------------------------------------------
    # inputs
    # ---------------------------------------------------------------------------------
    def load_products(self):
        products = self.read_table(Tables.V_PRODUCT_CURRENT, columns=list(PRODUCT_COLUMNS)).dropDuplicates(["sku_id"])
        categories = self.param("categories", cast=list)
        if categories:
            # a partial rerun overwrites the as_of partitions with these categories only; the
            # other categories of those weeks must be rebuilt in the same run or restored
            self.logger.warning("Restricting the run to categories %s - the as_of_week partitions written will "
                                "contain only these categories", ", ".join(categories))
            products = restrict_to_categories(products, categories)
            self.add_metric("categories", ",".join(categories))
        return products

    def load_chunk_inputs(self, chunk):
        sales = self.read_table(Tables.FACT_SALES_LINE,
                                self.partition_range_filter("sale_dt", chunk.obs_start, chunk.obs_end),
                                columns=list(SALES_COLUMNS))
        bridge = self.read_table(Tables.BRIDGE_PRICE_PROMO_DAILY,
                                 self.partition_range_filter("calendar_dt", chunk.obs_start, chunk.obs_end),
                                 columns=list(BRIDGE_COLUMNS))
        assignments = self.read_table(Tables.FEAT_STORE_PERFORMANCE,
                                      "fiscal_period_id <= '%s'" % fiscal_period_id(chunk.obs_end),
                                      columns=list(CLUSTER_COLUMNS))
        clusters = weekly_store_clusters(self.spark, assignments, chunk.obs_start, chunk.obs_end)
        return sales, bridge, clusters

    # ---------------------------------------------------------------------------------
    # one chunk of as_of weeks
    # ---------------------------------------------------------------------------------
    def build_observations(self, chunk, products):
        sales, bridge, clusters = self.load_chunk_inputs(chunk)
        clusters = clusters.persist(StorageLevel.MEMORY_AND_DISK)
        weekly = build_weekly_price_qty(sales, bridge, clusters, channel=self.setting("sales_channel"))
        if self.setting("use_seasonality", bool):
            season = category_season_index(weekly, products, self.setting("season_floor", float),
                                           self.setting("season_cap", float))
            weekly = apply_seasonality(weekly, products, season)
        obs = filter_valid_observations(weekly,
                                        min_selling_stores=self.setting("min_selling_stores", int),
                                        max_clearance_share=self.setting("max_clearance_share", float),
                                        outlier_low=self.setting("outlier_low", float),
                                        outlier_high=self.setting("outlier_high", float),
                                        promo_week_share=self.setting("promo_week_share", float))
        if products is not None and self.param("categories"):
            obs = obs.join(F.broadcast(products.select("sku_id")), "sku_id", "left_semi")
        if self.setting("exclusion_report", bool):
            report = exclusion_report(weekly, obs, self.setting("max_clearance_share", float),
                                      self.setting("min_selling_stores", int))
            self.logger.info("Chunk %s..%s observation filter: %s", chunk.first_as_of, chunk.last_as_of,
                             ", ".join("%s=%d" % item for item in report.items()))
            for name, value in report.items():
                if name not in ("kept", "weekly_rows"):
                    self.increment_metric("excluded.%s" % name, value)
        return obs, clusters

    def gate_observations(self, obs, chunk):
        """Fail minutes in, not hours in, when an upstream partition was missing."""
        row = obs.agg(F.count(F.lit(1)).alias("rows"),
                      F.sum(F.when(F.col("store_cluster_id") >= 0, 1).otherwise(0)).alias("clustered"),
                      F.countDistinct("sku_id").alias("skus"),
                      F.avg("season_idx").alias("avg_season_idx") if "season_idx" in obs.columns
                      else F.lit(None).alias("avg_season_idx")).collect()[0]
        rows, clustered = int(row["rows"] or 0), int(row["clustered"] or 0)
        self.logger.info("Chunk %s..%s: %d valid observations, %d skus, avg season idx %s", chunk.first_as_of,
                         chunk.last_as_of, rows, int(row["skus"] or 0), row["avg_season_idx"])
        if rows == 0:
            raise DataQualityError("no valid weekly observations for %s..%s - bridge or sales missing for the range"
                                   % (chunk.obs_start, chunk.obs_end), rule_id="ELASTICITY_OBSERVATIONS")
        if clustered == 0:
            raise DataQualityError("observations for %s..%s have no store cluster - store_performance_features "
                                   "not loaded" % (chunk.obs_start, chunk.obs_end), rule_id="ELASTICITY_CLUSTERS")
        return rows

    def compute_chunk(self, chunk, products):
        obs, clusters = self.build_observations(chunk, products)
        obs = obs.persist(StorageLevel.MEMORY_AND_DISK)
        cache = [clusters, obs]
        observation_rows = self.gate_observations(obs, chunk)
        lookback = self.setting("lookback_weeks", int)
        group_cols = ("as_of_week", "sku_id", "store_cluster_id")
        fanned = fan_out_to_as_of_weeks(obs, chunk.first_as_of, chunk.last_as_of, lookback)
        fits = fit_log_log_elasticity(fanned, group_cols=group_cols,
                                      min_weeks=self.setting("min_weeks_observed", int),
                                      min_distinct_prices=self.setting("min_distinct_prices", int))
        promo = estimate_promo_lift(fanned, group_cols=group_cols,
                                    min_promo_weeks=self.setting("min_promo_weeks", int),
                                    min_base_weeks=self.setting("min_base_weeks", int))
        cross = cross_elasticity(obs, products, n_candidates=self.setting("cross_candidates", int),
                                 min_weeks=self.setting("min_weeks_observed", int),
                                 as_of_range=(chunk.first_as_of, chunk.last_as_of), lookback_weeks=lookback)
        output = assemble_output(fits, promo, cross, products)
        return output, observation_rows, cache

    def drift_against_published(self, output, chunk):
        weeks = [format_date(w) for w in as_of_weeks_between(chunk.first_as_of, chunk.last_as_of)]
        clause = "as_of_week IN (%s)" % ", ".join("'%s'" % w for w in weeks)
        prior = self.read_table(Tables.FEAT_PRICE_ELASTICITY, clause,
                                columns=["as_of_week", "sku_id", "store_cluster_id", "elasticity_band",
                                         "elasticity_coef"])
        drift = band_drift(output, prior)
        if drift["matched"]:
            self.logger.info("Drift vs published %s..%s: %s", chunk.first_as_of, chunk.last_as_of,
                             ", ".join("%s=%s" % item for item in drift.items()))
            if drift["band_changed_pct"] is not None and \
                    drift["band_changed_pct"] > self.setting("max_band_change_pct", float):
                self.logger.warning("%.1f%% of rows change elasticity band - usually a bridge rebuilt with a "
                                    "different price rule; review before announcing the backfill",
                                    drift["band_changed_pct"])
        return drift

    def validate_chunk(self, output, label):
        """Refuse to publish rows that break the fit invariants (usually a bad bridge price)."""
        violations = validate_elasticity_frame(output)
        failed = dict((name, count) for name, count in violations.items() if count)
        if failed:
            raise DataQualityError("price elasticity output %s failed checks: %s - not published" % (
                label, ", ".join("%s=%d" % item for item in sorted(failed.items()))),
                rule_id="ELASTICITY_INVARIANTS", details=failed)
        return violations

    def process_chunk(self, chunk, products, index, total):
        label = "%s..%s" % (chunk.first_as_of, chunk.last_as_of)
        self.logger.info("Chunk %d/%d: as_of %s, observations %s..%s", index, total, label, chunk.obs_start,
                         chunk.obs_end)
        cache = []
        try:
            with Timer() as timer:
                output, observation_rows, cache = self.compute_chunk(chunk, products)
                output = output.persist(StorageLevel.MEMORY_AND_DISK)
                cache.append(output)
                if self.setting("validate_output", bool):
                    self.validate_chunk(output, label)
                drift = self.drift_against_published(output, chunk) if self.setting("drift_report", bool) else {}
                self.write_table(output, Tables.FEAT_PRICE_ELASTICITY, mode="overwrite", partition_cols=["as_of_week"])
                summary = summarize_bands(output)
        finally:
            for frame in reversed(cache):
                try:
                    frame.unpersist()
                except Exception:  # pylint: disable=broad-except
                    self.logger.debug("unpersist failed", exc_info=True)
        for week, stats in summary.items():
            self.week_metrics[week] = stats
            self.logger.info("  as_of %s: %s", week, ", ".join("%s=%s" % item for item in stats.items()))
        self.increment_metric("observation_rows", observation_rows)
        self.increment_metric("rows_written", sum(stats["rows"] for stats in summary.values()))
        if drift.get("band_changed") is not None:
            self.increment_metric("band_changed_rows", drift["band_changed"])
        self.logger.info("Chunk %s done in %.1f min", label, timer.elapsed / 60.0)
        return len(summary)

    # ---------------------------------------------------------------------------------
    # execute
    # ---------------------------------------------------------------------------------
    def execute(self):
        mode = self.mode
        weeks = self.as_of_weeks()
        if not weeks:
            return self.skip("no as_of week in the requested range", mode=mode)
        chunk_size = self.setting("chunk_weeks", int) if mode == "backfill" else len(weeks)
        chunks = chunk_as_of_weeks(weeks, chunk_size, self.setting("lookback_weeks", int))
        products = self.load_products().persist(StorageLevel.MEMORY_AND_DISK)
        fail_fast = self.param("fail_fast", True, cast=bool)
        written, failed = 0, []
        try:
            for index, chunk in enumerate(chunks, start=1):
                try:
                    written += self.process_chunk(chunk, products, index, len(chunks))
                except DataQualityError:
                    raise
                except Exception as exc:  # pylint: disable=broad-except
                    if fail_fast or mode != "backfill":
                        raise
                    self.logger.exception("Chunk %s..%s failed (fail_fast=false), continuing", chunk.first_as_of,
                                          chunk.last_as_of)
                    failed.append("%s..%s" % (chunk.first_as_of, chunk.last_as_of))
                    self.add_metric("error.%s" % chunk.first_as_of, str(exc)[:200])
        finally:
            products.unpersist()

        metrics = collections.OrderedDict([
            ("mode", mode),
            ("as_of_weeks", len(weeks)),
            ("first_as_of_week", format_date(weeks[0])),
            ("last_as_of_week", format_date(weeks[-1])),
            ("chunks", len(chunks)),
            ("weeks_written", written),
        ])
        for week, stats in self.week_metrics.items():
            for key in ("rows", "invalid", "median_valid_coef"):
                if stats.get(key) is not None:
                    metrics["%s.%s" % (week, key)] = stats[key]
        if failed:
            metrics["status"] = STATUS_PARTIAL
            metrics["partial_reason"] = "chunks failed: %s" % ", ".join(failed)
        return metrics


def main(argv=None):
    return PriceElasticityJob.main(argv)


if __name__ == "__main__":
    import sys
    sys.exit(main())
