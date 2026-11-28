"""
Seasonality helpers for the demand features and the forecast experiments.

* :func:`fourier_terms` - sin/cos pairs of the fiscal week of year, used as regressors by the
  demand GBT (scoring/demand_forecast_scoring.py) and the modeling notebooks.
* :func:`compute_seasonality_indices` - multiplicative week-of-year index per group
  (category, category x region ...) from weekly history: the average of the week over the
  last ``years`` years divided by the group's average week.  Indices are shrunk towards 1.0
  when a week was observed in few years and clamped to [0.2, 5.0] so one freak week (the
  2021 port strike) cannot zero out a forecast.

Week of year is the *fiscal* week (1..53, weeks start on Sunday, see common.date_utils);
week 53 only exists in 53-week years and is folded into week 52.
"""
import datetime
import logging
import math

from store_analytics.common.date_utils import fiscal_period_info, parse_date, week_start

LOG = logging.getLogger(__name__)

WEEKS_PER_YEAR = 52
MIN_INDEX = 0.2
MAX_INDEX = 5.0
#: pseudo-observations pulling sparse week indices towards 1.0
DEFAULT_SHRINKAGE = 1.0
SEASONALITY_STRONG_AMPLITUDE = 0.6
SEASONALITY_MODERATE_AMPLITUDE = 0.25


# ---------------------------------------------------------------------------------------
# pure python
# ---------------------------------------------------------------------------------------
def fourier_terms(week_of_year, k=3, period=float(WEEKS_PER_YEAR)):
    """``[sin_1, cos_1, ..., sin_k, cos_k]`` of ``2*pi*j*week/period`` for ``j = 1..k``.

    ``week_of_year`` may be a float (mid-week interpolation); week 53 behaves like week 1
    of the next cycle, which is what the forecaster wants.
    """
    if k is None or int(k) < 1:
        raise ValueError("k must be a positive integer, got %r" % (k,))
    if week_of_year is None:
        raise ValueError("week_of_year is required")
    week = float(week_of_year)
    if math.isnan(week):
        raise ValueError("week_of_year is NaN")
    terms = []
    for harmonic in range(1, int(k) + 1):
        angle = 2.0 * math.pi * harmonic * week / float(period)
        terms.append(math.sin(angle))
        terms.append(math.cos(angle))
    return terms


def fourier_term_names(k=3, prefix="fourier"):
    names = []
    for harmonic in range(1, int(k) + 1):
        names.extend(["%s_sin_%d" % (prefix, harmonic), "%s_cos_%d" % (prefix, harmonic)])
    return names


def fiscal_week_of_year(d, fold_week_53=True):
    """Fiscal week (1..52) of the date ``d``; week 53 folds into 52 unless told otherwise."""
    week = fiscal_period_info(parse_date(d)).fiscal_week
    if fold_week_53 and week > WEEKS_PER_YEAR:
        return WEEKS_PER_YEAR
    return week


def week_mapping_rows(start, end):
    """``[(week_start_date, fiscal_week_of_year, fiscal_year)]`` for every week overlapping the range."""
    current = week_start(start)
    last = parse_date(end)
    rows = []
    while current <= last:
        info = fiscal_period_info(current)
        rows.append((current, min(info.fiscal_week, WEEKS_PER_YEAR), info.fiscal_year))
        current += datetime.timedelta(days=7)
    return rows


def _days(n):
    return datetime.timedelta(days=n)


def shrink_index(raw_index, observations, shrinkage=DEFAULT_SHRINKAGE):
    """Pull ``raw_index`` towards 1.0 by ``shrinkage`` pseudo-observations, then clamp."""
    if raw_index is None:
        return 1.0
    n = max(0, int(observations or 0))
    value = 1.0 + (float(raw_index) - 1.0) * n / (n + float(shrinkage))
    return clamp_index(value)


def clamp_index(value, low=MIN_INDEX, high=MAX_INDEX):
    if value is None or (isinstance(value, float) and math.isnan(value)):
        return 1.0
    return max(low, min(high, float(value)))


def smooth_indices(indices, window=3):
    """Circular centred moving average of ``{week: index}`` (week 52 neighbours week 1)."""
    if window < 1 or window % 2 == 0:
        raise ValueError("window must be a positive odd number")
    if not indices:
        return {}
    weeks = sorted(indices)
    half = window // 2
    smoothed = {}
    for week in weeks:
        neighbours = []
        for offset in range(-half, half + 1):
            neighbour = (week - 1 + offset) % WEEKS_PER_YEAR + 1
            if neighbour in indices:
                neighbours.append(float(indices[neighbour]))
        smoothed[week] = sum(neighbours) / len(neighbours)
    return smoothed


def normalize_indices(indices):
    """Rescale so the indices average 1.0 over the weeks present."""
    if not indices:
        return {}
    mean = sum(float(v) for v in indices.values()) / len(indices)
    if mean <= 0:
        return dict((w, 1.0) for w in indices)
    return dict((w, float(v) / mean) for w, v in indices.items())


def seasonality_amplitude(indices):
    if not indices:
        return 0.0
    values = [float(v) for v in indices.values()]
    return max(values) - min(values)


def classify_seasonality(indices):
    """``STRONG`` / ``MODERATE`` / ``FLAT`` from the peak-to-trough amplitude of the indices."""
    amplitude = seasonality_amplitude(indices)
    if amplitude >= SEASONALITY_STRONG_AMPLITUDE:
        return "STRONG"
    if amplitude >= SEASONALITY_MODERATE_AMPLITUDE:
        return "MODERATE"
    return "FLAT"


def peak_weeks(indices, top_n=4):
    """Weeks with the highest index, highest first (ties by week number)."""
    return [w for w, _ in sorted(indices.items(), key=lambda item: (-float(item[1]), item[0]))[:int(top_n)]]


def seasonal_naive_forecast(history, horizon, season_length=WEEKS_PER_YEAR):
    """Repeat the value of the same week last season; falls back to the last value."""
    values = [float(v) if v is not None else 0.0 for v in history]
    if not values:
        return [0.0] * int(horizon)
    forecast = []
    for step in range(1, int(horizon) + 1):
        idx = len(values) - season_length + (step - 1) % season_length
        forecast.append(values[idx] if 0 <= idx < len(values) else values[-1])
    return forecast


# ---------------------------------------------------------------------------------------
# Spark
# ---------------------------------------------------------------------------------------
def _session_of(df):
    session = getattr(df, "sparkSession", None)
    if session is None:
        session = df.sql_ctx.sparkSession
    return session


def fourier_columns(week_col, k=3, prefix="fourier", period=float(WEEKS_PER_YEAR)):
    """Spark columns equivalent to :func:`fourier_terms` named per :func:`fourier_term_names`."""
    from pyspark.sql import functions as F
    week = F.col(week_col).cast("double") if isinstance(week_col, str) else week_col.cast("double")
    columns = []
    names = fourier_term_names(k, prefix)
    for harmonic in range(1, int(k) + 1):
        angle = week * F.lit(2.0 * math.pi * harmonic / float(period))
        columns.append(F.sin(angle).alias(names[2 * harmonic - 2]))
        columns.append(F.cos(angle).alias(names[2 * harmonic - 1]))
    return columns


def week_mapping_df(spark, start, end):
    """Small frame week_start_date DATE, fiscal_week_of_year INT, fiscal_year INT."""
    from pyspark.sql.types import DateType, IntegerType, StructField, StructType
    schema = StructType([StructField("week_start_date", DateType(), False),
                         StructField("fiscal_week_of_year", IntegerType(), False),
                         StructField("fiscal_year", IntegerType(), False)])
    return spark.createDataFrame(week_mapping_rows(start, end), schema)


def add_fiscal_week_of_year(df, week_col, out_col="fiscal_week_of_year", spark=None):
    """Attach the fiscal week of year of a week start column via a broadcast mapping frame.

    The mapping covers the min..max week of ``df`` (one small aggregate to find them); a
    Python UDF would call date_utils per row, which is far slower at 300M rows.
    """
    from pyspark.sql import functions as F
    bounds = df.agg(F.min(F.col(week_col).cast("date")).alias("lo"),
                    F.max(F.col(week_col).cast("date")).alias("hi")).collect()[0]
    if bounds["lo"] is None:
        return df.withColumn(out_col, F.lit(None).cast("int"))
    session = spark or _session_of(df)
    mapping = (week_mapping_df(session, bounds["lo"], bounds["hi"])
               .select(F.col("week_start_date").alias("_sa_week"), F.col("fiscal_week_of_year").alias(out_col)))
    joined = df.join(F.broadcast(mapping), F.col(week_col).cast("date") == F.col("_sa_week"), "left")
    return joined.drop("_sa_week")


def compute_seasonality_indices(df, group_cols, week_col, value_col, years=3, shrinkage=DEFAULT_SHRINKAGE,
                                min_weeks_per_group=26, as_of=None):
    """Week-of-year seasonality index per group.

    ``df`` holds weekly values (``week_col`` = week start date or ISO string).  Only the last
    ``years`` x 52 weeks up to ``as_of`` (default: latest week in ``df``) are used.  Groups with
    fewer than ``min_weeks_per_group`` observed weeks get a flat index of 1.0.

    Returns ``group_cols + [fiscal_week_of_year, week_of_year, seasonality_index, years_observed]``;
    ``week_of_year`` repeats the fiscal week for callers written against the 2021 output
    (analytics/promo_effectiveness.py).
    """
    from pyspark.sql import functions as F
    from pyspark.sql import Window

    groups = list(group_cols)
    if int(years) < 1:
        raise ValueError("years must be >= 1")
    frame = df.select(*([F.col(c) for c in groups] + [F.col(week_col).cast("date").alias("_week"),
                                                       F.col(value_col).cast("double").alias("_value")]))
    if as_of is None:
        latest = frame.agg(F.max("_week").alias("hi")).collect()[0]["hi"]
        if latest is None:
            LOG.warning("compute_seasonality_indices: empty input")
            return frame.select(*([F.col(c) for c in groups] + [F.lit(None).cast("int").alias("fiscal_week_of_year"),
                                                                F.lit(None).cast("int").alias("week_of_year"),
                                                                F.lit(None).cast("double").alias("seasonality_index"),
                                                                F.lit(None).cast("int").alias("years_observed")])
                                ).limit(0)
        as_of = latest
    as_of = parse_date(as_of)
    window_start = week_start(as_of) - _days(7 * (WEEKS_PER_YEAR * int(years) - 1))
    frame = frame.where((F.col("_week") >= F.lit(str(window_start)).cast("date")) &
                        (F.col("_week") <= F.lit(str(as_of)).cast("date")))
    # missing weeks are genuine zero-demand weeks, but a group's history starts with its first sale
    frame = frame.groupBy(*(groups + ["_week"])).agg(F.sum(F.coalesce("_value", F.lit(0.0))).alias("_value"))
    frame = add_fiscal_week_of_year(frame, "_week", "_woy")

    per_week = frame.groupBy(*(groups + ["_woy"])).agg(F.avg("_value").alias("_woy_avg"),
                                                      F.countDistinct("_week").alias("years_observed"))
    group_window = Window.partitionBy(*[F.col(c) for c in groups]) if groups else Window.partitionBy(F.lit(1))
    per_week = (per_week
                .withColumn("_group_avg", F.avg("_woy_avg").over(group_window))
                .withColumn("_weeks_in_group", F.count(F.lit(1)).over(group_window)))
    raw = F.when(F.col("_group_avg") > 0, F.col("_woy_avg") / F.col("_group_avg"))
    n = F.col("years_observed").cast("double")
    shrunk = F.lit(1.0) + (raw - F.lit(1.0)) * n / (n + F.lit(float(shrinkage)))
    clamped = F.greatest(F.lit(MIN_INDEX), F.least(F.lit(MAX_INDEX), F.coalesce(shrunk, F.lit(1.0))))
    index = F.when(F.col("_weeks_in_group") < int(min_weeks_per_group), F.lit(1.0)).otherwise(clamped)
    return per_week.select(*([F.col(c) for c in groups] + [
        F.col("_woy").cast("int").alias("fiscal_week_of_year"),
        F.col("_woy").cast("int").alias("week_of_year"),
        index.alias("seasonality_index"),
        F.col("years_observed").cast("int").alias("years_observed")]))
