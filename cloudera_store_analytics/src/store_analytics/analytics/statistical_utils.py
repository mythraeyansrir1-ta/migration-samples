"""
Small statistics toolkit for the analytics jobs and the notebooks.

Two kinds of helpers live here:

* pure-Python functions over short sequences (lists, tuples, pandas Series, numpy arrays):
  descriptive statistics, robust outlier bounds, trend fits, proportion tests and the
  forecast accuracy measures.  They run on the driver or inside UDFs, never import pyspark
  and treat ``None`` / NaN as missing instead of raising - the same convention as
  ``common.business_rules``.
* Spark helpers (imported lazily) that compute the same measures per group without
  collecting row-level data: ``forecast_accuracy_by_group``, ``add_group_stats``,
  ``approx_quantiles`` and ``winsorize``.

Forecast accuracy conventions (agreed with the demand planning team, RDE-1877)
---------------------------------------------------------------------------------
* **WAPE** = sum(|actual - forecast|) / sum(actual) * 100.  This is the headline number in
  the exec KPI dashboard (``forecast_mape_pct`` target, the name is historical).
* **MAPE** = mean(|actual - forecast| / actual) * 100 over observations with
  ``actual > min_actual`` - zero-sale weeks are excluded, otherwise one zero week makes
  the measure infinite.
* **bias_pct** = (sum(forecast) / sum(actual) - 1) * 100; positive means over-forecasting.
* Accuracy is evaluated over a trailing window of ``eval_window_days`` days (28 by default,
  i.e. the four weekly forecast horizons the replenishment process uses).
"""
import collections
import datetime
import logging
import math

LOG = logging.getLogger(__name__)

#: trailing window used when forecast accuracy is evaluated per group
DEFAULT_EVAL_WINDOW_DAYS = 28
#: fewer paired observations than this and accuracy measures are reported as None
MIN_OBSERVATIONS = 3
Z_95 = 1.959964
#: scale that makes the MAD a consistent estimator of the standard deviation (normal data)
MAD_SCALE = 1.4826

TrendFit = collections.namedtuple("TrendFit", "slope intercept r_squared n")


# ---------------------------------------------------------------------------------------
# input handling
# ---------------------------------------------------------------------------------------
def _is_number(value):
    if value is None or isinstance(value, bool):
        return False
    try:
        number = float(value)
    except (TypeError, ValueError):
        return False
    return not (math.isnan(number) or math.isinf(number))


def clean_values(values):
    """Finite floats of ``values`` in order; ``None``, NaN, inf and non-numbers are dropped."""
    if values is None:
        return []
    return [float(v) for v in list(values) if _is_number(v)]


def paired_values(actuals, forecasts):
    """``[(actual, forecast)]`` for positions where both sides are finite numbers.

    The two sequences must have the same length - a silent zip of a 52-week actual series
    against an 8-week forecast produced nonsense accuracy figures once (RDE-1902).
    """
    a_list = list(actuals) if actuals is not None else []
    f_list = list(forecasts) if forecasts is not None else []
    if len(a_list) != len(f_list):
        raise ValueError("actuals and forecasts differ in length (%d vs %d)" % (len(a_list), len(f_list)))
    return [(float(a), float(f)) for a, f in zip(a_list, f_list) if _is_number(a) and _is_number(f)]


def _round(value, digits):
    if value is None or digits is None:
        return value
    return round(value, digits)


# ---------------------------------------------------------------------------------------
# descriptive statistics
# ---------------------------------------------------------------------------------------
def mean(values):
    data = clean_values(values)
    if not data:
        return None
    return math.fsum(data) / len(data)


def variance(values, ddof=1):
    data = clean_values(values)
    if len(data) - ddof <= 0:
        return None
    mu = math.fsum(data) / len(data)
    return math.fsum((x - mu) ** 2 for x in data) / (len(data) - ddof)


def stddev(values, ddof=1):
    var = variance(values, ddof=ddof)
    return math.sqrt(var) if var is not None else None


def coefficient_of_variation(values, ddof=1):
    """Standard deviation / mean (a fraction, used by the XYZ classification, BR-20).

    ``None`` for fewer than two observations or a non-positive mean.
    """
    mu = mean(values)
    sigma = stddev(values, ddof=ddof)
    if mu is None or sigma is None or mu <= 0:
        return None
    return sigma / mu


def quantile(values, q):
    """``q``-quantile with linear interpolation between order statistics (numpy's default)."""
    if not 0.0 <= float(q) <= 1.0:
        raise ValueError("quantile must be within [0, 1], got %r" % (q,))
    data = sorted(clean_values(values))
    if not data:
        return None
    if len(data) == 1:
        return data[0]
    position = (len(data) - 1) * float(q)
    lower = int(math.floor(position))
    upper = int(math.ceil(position))
    if lower == upper:
        return data[lower]
    weight = position - lower
    return data[lower] * (1.0 - weight) + data[upper] * weight


def median(values):
    return quantile(values, 0.5)


def iqr_bounds(values, k=1.5):
    """Tukey fences ``(q1 - k*IQR, q3 + k*IQR)``; ``(None, None)`` without data."""
    q1 = quantile(values, 0.25)
    q3 = quantile(values, 0.75)
    if q1 is None or q3 is None:
        return None, None
    spread = q3 - q1
    return q1 - k * spread, q3 + k * spread


def median_absolute_deviation(values, scale=MAD_SCALE):
    """Scaled median absolute deviation from the median (robust standard deviation)."""
    data = clean_values(values)
    if not data:
        return None
    centre = median(data)
    return scale * median([abs(x - centre) for x in data])


def zscore(value, mu, sigma):
    """``(value - mu) / sigma``; ``None`` when any input is missing or sigma is zero."""
    if not (_is_number(value) and _is_number(mu) and _is_number(sigma)) or float(sigma) == 0.0:
        return None
    return (float(value) - float(mu)) / float(sigma)


def robust_zscore(value, values):
    """z-score of ``value`` against the median / MAD of ``values``."""
    return zscore(value, median(values), median_absolute_deviation(values))


def ewma(values, alpha=0.3):
    """Exponentially weighted moving average; missing values carry the previous level."""
    if not 0.0 < float(alpha) <= 1.0:
        raise ValueError("alpha must be within (0, 1], got %r" % (alpha,))
    smoothed, level = [], None
    for value in list(values or []):
        if _is_number(value):
            level = float(value) if level is None else alpha * float(value) + (1.0 - alpha) * level
        smoothed.append(level)
    return smoothed


def linear_trend(values, xs=None):
    """Least-squares line through ``(x, value)``; x defaults to 0, 1, 2, ...

    Returns :data:`TrendFit` (slope per x unit, intercept, r-squared, n) or ``None`` with
    fewer than two usable points.  Used for the 13-week trend slope in the demand features
    and the category trend panel of the weekly review.
    """
    ys = list(values or [])
    xs = list(range(len(ys))) if xs is None else list(xs)
    if len(xs) != len(ys):
        raise ValueError("xs and values differ in length")
    points = [(float(x), float(y)) for x, y in zip(xs, ys) if _is_number(x) and _is_number(y)]
    n = len(points)
    if n < 2:
        return None
    mean_x = math.fsum(p[0] for p in points) / n
    mean_y = math.fsum(p[1] for p in points) / n
    sxx = math.fsum((p[0] - mean_x) ** 2 for p in points)
    if sxx == 0:
        return None
    sxy = math.fsum((p[0] - mean_x) * (p[1] - mean_y) for p in points)
    syy = math.fsum((p[1] - mean_y) ** 2 for p in points)
    slope = sxy / sxx
    intercept = mean_y - slope * mean_x
    r_squared = (sxy * sxy) / (sxx * syy) if syy > 0 else 1.0
    return TrendFit(slope, intercept, r_squared, n)


def pearson_correlation(xs, ys):
    pairs = paired_values(xs, ys)
    if len(pairs) < 2:
        return None
    mean_x = math.fsum(p[0] for p in pairs) / len(pairs)
    mean_y = math.fsum(p[1] for p in pairs) / len(pairs)
    cov = math.fsum((p[0] - mean_x) * (p[1] - mean_y) for p in pairs)
    var_x = math.fsum((p[0] - mean_x) ** 2 for p in pairs)
    var_y = math.fsum((p[1] - mean_y) ** 2 for p in pairs)
    if var_x == 0 or var_y == 0:
        return None
    return cov / math.sqrt(var_x * var_y)


# ---------------------------------------------------------------------------------------
# proportions
# ---------------------------------------------------------------------------------------
def normal_cdf(x):
    return 0.5 * (1.0 + math.erf(float(x) / math.sqrt(2.0)))


def wilson_interval(successes, trials, z=Z_95):
    """Wilson score interval for a rate (return rates of low-volume SKUs, late shipment rates)."""
    if not trials or trials <= 0:
        return None, None
    p = float(successes) / trials
    denominator = 1.0 + z * z / trials
    centre = (p + z * z / (2.0 * trials)) / denominator
    margin = z * math.sqrt(p * (1.0 - p) / trials + z * z / (4.0 * trials * trials)) / denominator
    return max(0.0, centre - margin), min(1.0, centre + margin)


def binomial_zscore(successes, trials, expected_rate):
    """How many standard errors an observed rate is above ``expected_rate``.

    ``None`` without trials or for a degenerate expected rate (0 or 1).
    """
    if not trials or trials <= 0 or not _is_number(expected_rate):
        return None
    p0 = float(expected_rate)
    if p0 <= 0.0 or p0 >= 1.0:
        return None
    observed = float(successes) / trials
    return (observed - p0) / math.sqrt(p0 * (1.0 - p0) / trials)


def two_proportion_ztest(successes_a, trials_a, successes_b, trials_b):
    """Pooled two-proportion z-test; returns ``(z, two_sided_p_value)`` or ``(None, None)``."""
    if not trials_a or not trials_b:
        return None, None
    pooled = float(successes_a + successes_b) / (trials_a + trials_b)
    if pooled <= 0.0 or pooled >= 1.0:
        return None, None
    se = math.sqrt(pooled * (1.0 - pooled) * (1.0 / trials_a + 1.0 / trials_b))
    z = (float(successes_a) / trials_a - float(successes_b) / trials_b) / se
    return z, 2.0 * (1.0 - normal_cdf(abs(z)))


# ---------------------------------------------------------------------------------------
# forecast accuracy (pure Python)
# ---------------------------------------------------------------------------------------
def mean_absolute_error(actuals, forecasts):
    pairs = paired_values(actuals, forecasts)
    if not pairs:
        return None
    return math.fsum(abs(a - f) for a, f in pairs) / len(pairs)


def root_mean_squared_error(actuals, forecasts):
    pairs = paired_values(actuals, forecasts)
    if not pairs:
        return None
    return math.sqrt(math.fsum((a - f) ** 2 for a, f in pairs) / len(pairs))


def mape(actuals, forecasts, min_actual=0.0):
    """Mean absolute percentage error in percent over observations with actual > min_actual."""
    pairs = [(a, f) for a, f in paired_values(actuals, forecasts) if a > min_actual]
    if not pairs:
        return None
    return 100.0 * math.fsum(abs(a - f) / a for a, f in pairs) / len(pairs)


def wape(actuals, forecasts):
    """Weighted absolute percentage error in percent; ``None`` when total actuals are 0."""
    pairs = paired_values(actuals, forecasts)
    total = math.fsum(a for a, _ in pairs)
    if not pairs or total <= 0:
        return None
    return 100.0 * math.fsum(abs(a - f) for a, f in pairs) / total


def forecast_bias_pct(actuals, forecasts):
    pairs = paired_values(actuals, forecasts)
    total = math.fsum(a for a, _ in pairs)
    if not pairs or total <= 0:
        return None
    return 100.0 * (math.fsum(f for _, f in pairs) / total - 1.0)


def evaluate_forecast_accuracy(actuals, forecasts, min_actual=0.0, extended=False, digits=2):
    """Headline accuracy measures of a forecast against actuals.

    Returns ``{"wape", "mape", "bias_pct", "n_obs"}`` (percent units, rounded to ``digits``);
    ``extended=True`` adds ``mae`` and ``rmse`` in units.  With fewer than
    :data:`MIN_OBSERVATIONS` paired observations every measure is ``None`` - a three-week
    old SKU has no meaningful accuracy yet.
    """
    pairs = paired_values(actuals, forecasts)
    result = collections.OrderedDict([("wape", None), ("mape", None), ("bias_pct", None), ("n_obs", len(pairs))])
    if extended:
        result["mae"] = None
        result["rmse"] = None
    if len(pairs) < MIN_OBSERVATIONS:
        LOG.debug("only %d paired observations; accuracy not evaluated", len(pairs))
        return dict(result)
    a_values = [a for a, _ in pairs]
    f_values = [f for _, f in pairs]
    result["wape"] = _round(wape(a_values, f_values), digits)
    result["mape"] = _round(mape(a_values, f_values, min_actual=min_actual), digits)
    result["bias_pct"] = _round(forecast_bias_pct(a_values, f_values), digits)
    if extended:
        result["mae"] = _round(mean_absolute_error(a_values, f_values), digits)
        result["rmse"] = _round(root_mean_squared_error(a_values, f_values), digits)
    return dict(result)


def accuracy_status(wape_pct, target_pct, amber_tolerance=0.1):
    """RAG of a WAPE against the ``forecast_mape_pct`` KPI target (lower is better)."""
    from store_analytics.common.business_rules import rag_status
    return rag_status(wape_pct, target_pct, higher_is_better=False, amber_tolerance=amber_tolerance)


# ---------------------------------------------------------------------------------------
# Spark helpers
# ---------------------------------------------------------------------------------------
def forecast_accuracy_by_group(df, actual_col, forecast_col, group_cols, date_col=None, as_of=None,
                               eval_window_days=DEFAULT_EVAL_WINDOW_DAYS, min_actual=0.0):
    """WAPE / MAPE / bias per group over the trailing evaluation window.

    ``df`` holds one row per forecast observation with the realised ``actual_col``.  When
    ``date_col`` and ``as_of`` are given only rows with ``as_of - eval_window_days <
    date_col <= as_of`` are evaluated.  Output: ``group_cols`` + ``n_obs``,
    ``actual_total``, ``forecast_total``, ``wape``, ``mape``, ``bias_pct``,
    ``eval_window_days``.  Groups below :data:`MIN_OBSERVATIONS` get NULL measures.
    """
    from pyspark.sql import functions as F
    from store_analytics.common.date_utils import format_date, parse_date

    if eval_window_days is None or int(eval_window_days) <= 0:
        raise ValueError("eval_window_days must be a positive number of days")
    frame = df
    if date_col is not None and as_of is not None:
        end = parse_date(as_of)
        start = end - datetime.timedelta(days=int(eval_window_days) - 1)
        frame = frame.where(F.to_date(F.col(date_col)).between(F.lit(format_date(start)).cast("date"),
                                                               F.lit(format_date(end)).cast("date")))
    actual = F.col(actual_col).cast("double")
    forecast = F.col(forecast_col).cast("double")
    frame = frame.where(actual.isNotNull() & forecast.isNotNull())
    grouped = frame.groupBy(*list(group_cols)).agg(
        F.count(F.lit(1)).alias("n_obs"),
        F.sum(actual).alias("actual_total"),
        F.sum(forecast).alias("forecast_total"),
        F.sum(F.abs(actual - forecast)).alias("_abs_err"),
        F.avg(F.when(actual > F.lit(float(min_actual)), F.abs(actual - forecast) / actual)).alias("_ape"),
    )
    enough = F.col("n_obs") >= F.lit(MIN_OBSERVATIONS)
    positive = F.col("actual_total") > 0
    return (grouped
            .withColumn("wape", F.when(enough & positive, F.round(F.col("_abs_err") / F.col("actual_total") * 100, 2)))
            .withColumn("mape", F.when(enough, F.round(F.col("_ape") * 100, 2)))
            .withColumn("bias_pct", F.when(enough & positive,
                                           F.round((F.col("forecast_total") / F.col("actual_total") - 1) * 100, 2)))
            .withColumn("eval_window_days", F.lit(int(eval_window_days)))
            .drop("_abs_err", "_ape"))


def add_group_stats(df, value_col, group_cols, prefix=None):
    """Add ``<prefix>_mean``, ``_std``, ``_cv`` and ``_n`` of ``value_col`` per group (window, no join)."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    prefix = prefix or value_col
    window = Window.partitionBy(*list(group_cols))
    value = F.col(value_col).cast("double")
    # stddev_samp of a single value is NaN under the legacy statistical aggregate setting
    frame = (df.withColumn(prefix + "_mean", F.avg(value).over(window))
               .withColumn(prefix + "_n", F.count(value).over(window))
               .withColumn(prefix + "_std", F.when(F.col(prefix + "_n") > 1, F.stddev_samp(value).over(window))))
    return frame.withColumn(prefix + "_cv", F.when(F.col(prefix + "_mean") > 0,
                                                   F.col(prefix + "_std") / F.col(prefix + "_mean")))


def approx_quantiles(df, column, probabilities, relative_error=0.01):
    """``{probability: value}`` from ``DataFrame.approxQuantile`` (NULLs ignored); {} when empty."""
    probs = [float(p) for p in probabilities]
    values = df.where(df[column].isNotNull()).approxQuantile(column, probs, float(relative_error))
    if not values:
        return {}
    return dict(zip(probs, values))


def winsorize(df, column, lower=0.01, upper=0.99, relative_error=0.001, out_col=None):
    """Clip ``column`` to its approximate ``lower`` / ``upper`` quantiles.

    Used before the store clustering and the elasticity fits so a single store with a
    one-off bulk order does not drag a centroid.  The frame is returned unchanged when the
    quantiles cannot be computed (empty input).
    """
    from pyspark.sql import functions as F

    if not 0.0 <= lower < upper <= 1.0:
        raise ValueError("need 0 <= lower < upper <= 1, got %r / %r" % (lower, upper))
    bounds = approx_quantiles(df, column, (lower, upper), relative_error)
    target = out_col or column
    if len(bounds) < 2:
        LOG.warning("winsorize(%s): no quantiles (empty frame?); column left as is", column)
        return df if target == column else df.withColumn(target, F.col(column))
    low, high = bounds[float(lower)], bounds[float(upper)]
    value = F.col(column).cast("double")
    clipped = F.when(value < F.lit(low), F.lit(low)).when(value > F.lit(high), F.lit(high)).otherwise(value)
    return df.withColumn(target, clipped)
