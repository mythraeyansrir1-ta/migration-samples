"""
Rolling-window anomaly detection on time series held in DataFrames.

``detect_anomalies`` scores every row of a (group, time) series against the history that
precedes it - the ``window`` previous observations of the same group, never the row itself
or anything later - so a value cannot hide its own spike, and a backfilled day is scored
exactly as it would have been on the day.  Used by:

* the category review and weekly category report (daily net sales / margin rate per
  category x region),
* ops notebooks on synth_audit.job_run_log runtimes,
* the return rate analysis (daily return rate per store).

Methods (``method=``)
---------------------
``zscore``      (x - mean) / std of the window; ``threshold`` in standard deviations.
``mad``         (x - median) / (1.4826 * MAD) of the window - robust to earlier spikes
                inside the window (use for promo-heavy series); ``threshold`` in robust SDs.
``iqr``         distance beyond the Tukey fences in IQR units (0 inside the fences);
                ``threshold`` is the fence multiplier k.
``pct_change``  percent deviation from the window mean; ``threshold`` in percent.

Rows with fewer than ``min_periods`` history observations are never flagged
(``anomaly_score`` NULL, ``is_anomaly`` false).  ``seasonal_period=7`` compares a day only
with the same weekday of earlier weeks (``order_col`` must then be a date / date string).

The ``mad`` and ``iqr`` methods collect the window into a sorted array
(``collect_list`` over the window frame) and read order statistics with ``element_at`` /
``transform`` - percentile_approx cannot be used as a window function on Spark 2.4.  Fine
for windows of a few dozen rows; do not use them with window > 400.
"""
import logging

from store_analytics.analytics import statistical_utils as stats

LOG = logging.getLogger(__name__)

METHODS = ("zscore", "mad", "iqr", "pct_change")
DIRECTIONS = ("both", "high", "low")
DEFAULT_THRESHOLD = 3.0
DEFAULT_WINDOW = 28
DEFAULT_MIN_PERIODS = 7
#: floor for the window standard deviation, relative to the window mean; keeps a perfectly
#: flat history (e.g. a job that always took 12 minutes) from producing infinite scores
MIN_RELATIVE_STD = 0.01
MAX_ARRAY_WINDOW = 400

OUTPUT_COLUMNS = ("baseline_value", "history_count", "anomaly_score", "anomaly_direction", "is_anomaly")

_VALUE = "_ad_value"
_HIST = "_ad_hist"
_MEDIAN = "_ad_median"
_DEVS = "_ad_devs"
_SPREAD = "_ad_spread"
_Q1 = "_ad_q1"
_Q3 = "_ad_q3"
_SEASON = "_ad_season"
_TEMP_COLUMNS = (_VALUE, _HIST, _MEDIAN, _DEVS, _SPREAD, _Q1, _Q3, _SEASON)


def _validate(method, threshold, window, min_periods, direction):
    if method not in METHODS:
        raise ValueError("unknown anomaly method %r (expected one of %s)" % (method, ", ".join(METHODS)))
    if direction not in DIRECTIONS:
        raise ValueError("direction must be one of %s, got %r" % (", ".join(DIRECTIONS), direction))
    if threshold is None or float(threshold) <= 0:
        raise ValueError("threshold must be positive, got %r" % (threshold,))
    if int(window) < 2:
        raise ValueError("window must be at least 2 observations, got %r" % (window,))
    if int(min_periods) < 2 or int(min_periods) > int(window):
        raise ValueError("min_periods must be between 2 and window (%s), got %r" % (window, min_periods))
    if method in ("mad", "iqr") and int(window) > MAX_ARRAY_WINDOW:
        raise ValueError("method %s collects the window into an array; window %s exceeds %d"
                         % (method, window, MAX_ARRAY_WINDOW))


def _array_quantile_sql(array_col, fraction):
    """SQL for the lower-interpolated order statistic of a sorted, non-empty array column."""
    return ("CASE WHEN size({a}) = 0 THEN NULL "
            "ELSE element_at({a}, cast(floor((size({a}) - 1) * {p}) as int) + 1) END"
            .format(a=array_col, p=float(fraction)))


def _array_median_sql(array_col):
    return ("CASE WHEN size({a}) = 0 THEN NULL "
            "WHEN size({a}) % 2 = 1 THEN element_at({a}, cast((size({a}) + 1) / 2 as int)) "
            "ELSE (element_at({a}, cast(size({a}) / 2 as int)) + element_at({a}, cast(size({a}) / 2 as int) + 1)) / 2 "
            "END").format(a=array_col)


def detect_anomalies(df, metric_col, group_cols, order_col, method="zscore", threshold=3.0, window=28,
                     min_periods=DEFAULT_MIN_PERIODS, seasonal_period=None, direction="both"):
    """Flag anomalous values of ``metric_col`` per ``group_cols`` ordered by ``order_col``.

    Adds ``baseline_value`` (window mean, or median for mad/iqr), ``history_count``,
    ``anomaly_score`` (signed, method specific), ``anomaly_direction`` (HIGH / LOW / NULL)
    and ``is_anomaly`` (never NULL).  All input columns are kept.  ``direction="low"``
    flags drops only (e.g. sales), ``"high"`` spikes only (e.g. runtimes, return rates).
    """
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    window = int(window)
    min_periods = min(int(min_periods), window)
    _validate(method, threshold, window, min_periods, direction)
    threshold = float(threshold)
    clashes = [c for c in OUTPUT_COLUMNS if c in df.columns]
    if clashes:
        LOG.warning("detect_anomalies: replacing existing column(s) %s", ", ".join(clashes))
        df = df.drop(*clashes)

    partition = [F.col(c) for c in (group_cols or [])]
    frame = df.withColumn(_VALUE, F.col(metric_col).cast("double"))
    if seasonal_period:
        frame = frame.withColumn(_SEASON, F.expr("pmod(datediff(to_date({o}), to_date('1970-01-04')), {p})"
                                                 .format(o=order_col, p=int(seasonal_period))))
        partition.append(F.col(_SEASON))
    history = Window.partitionBy(*partition).orderBy(F.col(order_col)).rowsBetween(-window, -1)
    value = F.col(_VALUE)
    count = F.count(value).over(history)
    frame = frame.withColumn("history_count", count.cast("int"))

    if method in ("zscore", "pct_change"):
        frame = frame.withColumn("baseline_value", F.avg(value).over(history))
        baseline = F.col("baseline_value")
        if method == "zscore":
            frame = frame.withColumn(_SPREAD, F.when(F.col("history_count") > 1,
                                                     F.stddev_samp(value).over(history)))
            spread = F.greatest(F.coalesce(F.col(_SPREAD), F.lit(0.0)), F.abs(baseline) * F.lit(MIN_RELATIVE_STD))
            score = F.when(spread > 0, (value - baseline) / spread)
        else:
            score = F.when(F.abs(baseline) > 0, (value - baseline) / F.abs(baseline) * 100.0)
    else:
        frame = frame.withColumn(_HIST, F.sort_array(F.collect_list(value).over(history)))
        if method == "mad":
            frame = frame.withColumn(_MEDIAN, F.expr(_array_median_sql(_HIST)))
            frame = frame.withColumn(_DEVS, F.expr("sort_array(transform({h}, v -> abs(v - {m})))"
                                                   .format(h=_HIST, m=_MEDIAN)))
            frame = frame.withColumn(_SPREAD, F.expr(_array_median_sql(_DEVS)) * F.lit(stats.MAD_SCALE))
            frame = frame.withColumn("baseline_value", F.col(_MEDIAN))
            spread = F.greatest(F.col(_SPREAD), F.abs(F.col(_MEDIAN)) * F.lit(MIN_RELATIVE_STD))
            score = F.when(spread > 0, (value - F.col(_MEDIAN)) / spread)
        else:
            frame = (frame.withColumn(_Q1, F.expr(_array_quantile_sql(_HIST, 0.25)))
                          .withColumn(_Q3, F.expr(_array_quantile_sql(_HIST, 0.75)))
                          .withColumn("baseline_value", F.expr(_array_median_sql(_HIST))))
            iqr = F.col(_Q3) - F.col(_Q1)
            spread = F.greatest(iqr, F.abs(F.col("baseline_value")) * F.lit(MIN_RELATIVE_STD))
            score = (F.when(spread <= 0, F.lit(None))
                     .when(value > F.col(_Q3), (value - F.col(_Q3)) / spread)
                     .when(value < F.col(_Q1), (value - F.col(_Q1)) / spread)
                     .otherwise(F.lit(0.0)))

    eligible = value.isNotNull() & (F.col("history_count") >= F.lit(min_periods))
    frame = frame.withColumn("anomaly_score", F.when(eligible, score).cast("double"))
    s = F.col("anomaly_score")
    if direction == "high":
        flagged = s >= F.lit(threshold)
    elif direction == "low":
        flagged = s <= F.lit(-threshold)
    else:
        flagged = F.abs(s) >= F.lit(threshold)
    frame = frame.withColumn("is_anomaly", F.coalesce(flagged, F.lit(False)))
    frame = frame.withColumn("anomaly_direction",
                             F.when(F.col("is_anomaly") & (s > 0), F.lit("HIGH"))
                              .when(F.col("is_anomaly") & (s < 0), F.lit("LOW")))
    return frame.drop(*[c for c in _TEMP_COLUMNS if c in frame.columns])


# ---------------------------------------------------------------------------------------
# pure-Python reference (driver side, notebooks, tests)
# ---------------------------------------------------------------------------------------
def _local_score(value, history, method):
    if method == "zscore":
        mu = stats.mean(history)
        sigma = stats.stddev(history) or 0.0
        sigma = max(sigma, abs(mu) * MIN_RELATIVE_STD)
        return mu, (stats.zscore(value, mu, sigma) if sigma > 0 else None)
    if method == "pct_change":
        mu = stats.mean(history)
        return mu, ((value - mu) / abs(mu) * 100.0 if mu else None)
    ordered = sorted(history)
    centre = stats.median(ordered)
    if method == "mad":
        spread = max(stats.median_absolute_deviation(ordered) or 0.0, abs(centre) * MIN_RELATIVE_STD)
        return centre, ((value - centre) / spread if spread > 0 else None)
    q1 = ordered[int((len(ordered) - 1) * 0.25)]
    q3 = ordered[int((len(ordered) - 1) * 0.75)]
    spread = max(q3 - q1, abs(centre) * MIN_RELATIVE_STD)
    if spread <= 0:
        return centre, None
    if value > q3:
        return centre, (value - q3) / spread
    if value < q1:
        return centre, (value - q1) / spread
    return centre, 0.0


def score_series(values, method="zscore", threshold=3.0, window=28, min_periods=DEFAULT_MIN_PERIODS,
                 direction="both"):
    """Score a plain sequence the way :func:`detect_anomalies` scores one group.

    Returns ``[{"value", "baseline_value", "anomaly_score", "is_anomaly"}]`` in input order.
    Missing values are kept in the output (unscored) and skipped in later histories, which
    mirrors ``collect_list`` / ``avg`` ignoring NULLs over the window frame.
    """
    window = int(window)
    min_periods = min(int(min_periods), window)
    _validate(method, threshold, window, min_periods, direction)
    values = list(values or [])
    results = []
    for index, raw in enumerate(values):
        history = stats.clean_values(values[max(0, index - window):index])
        entry = {"value": raw, "baseline_value": None, "anomaly_score": None, "is_anomaly": False}
        if history:
            entry["baseline_value"] = stats.mean(history) if method in ("zscore", "pct_change") else stats.median(history)
        if stats.clean_values([raw]) and len(history) >= min_periods:
            _, score = _local_score(float(raw), history, method)
            entry["anomaly_score"] = score
            if score is not None:
                if direction == "high":
                    entry["is_anomaly"] = score >= threshold
                elif direction == "low":
                    entry["is_anomaly"] = score <= -threshold
                else:
                    entry["is_anomaly"] = abs(score) >= threshold
        results.append(entry)
    return results


# ---------------------------------------------------------------------------------------
# summaries for reports and alerts
# ---------------------------------------------------------------------------------------
def summarize_anomalies(flagged_df, group_cols, order_col):
    """Per group: observations, anomalies, share, largest absolute score, first/last anomaly."""
    from pyspark.sql import functions as F

    anomaly = F.col("is_anomaly")
    return (flagged_df.groupBy(*list(group_cols))
            .agg(F.count(F.lit(1)).alias("observations"),
                 F.sum(anomaly.cast("int")).alias("anomaly_count"),
                 F.max(F.when(anomaly, F.abs(F.col("anomaly_score")))).alias("max_abs_score"),
                 F.min(F.when(anomaly, F.col(order_col))).alias("first_anomaly"),
                 F.max(F.when(anomaly, F.col(order_col))).alias("last_anomaly"))
            .withColumn("anomaly_pct", F.round(F.col("anomaly_count") / F.col("observations") * 100, 2))
            .orderBy(F.col("anomaly_count").desc(), *[F.col(c) for c in group_cols]))


def recent_anomalies(flagged_df, order_col, since, limit=50):
    """Anomalous rows with ``order_col >= since``, strongest first (small; safe to collect)."""
    from pyspark.sql import functions as F

    return (flagged_df.where(F.col("is_anomaly") & (F.col(order_col) >= F.lit(str(since))))
            .orderBy(F.abs(F.col("anomaly_score")).desc(), F.col(order_col))
            .limit(int(limit)))


def format_anomaly_lines(rows, metric_col, group_cols, order_col, digits=2):
    """Plain-text lines for alert e-mails / webhook messages from collected anomaly rows."""
    lines = []
    for row in rows:
        data = row.asDict() if hasattr(row, "asDict") else dict(row)
        group = " / ".join(str(data.get(c)) for c in group_cols) or "all"
        score = data.get("anomaly_score")
        baseline = data.get("baseline_value")
        lines.append("%s %s: %s=%s (baseline %s, score %s, %s)" % (
            data.get(order_col), group, metric_col, _fmt(data.get(metric_col), digits), _fmt(baseline, digits),
            _fmt(score, digits), data.get("anomaly_direction") or "-"))
    return lines


def _fmt(value, digits):
    if value is None:
        return "n/a"
    try:
        return ("%." + str(int(digits)) + "f") % float(value)
    except (TypeError, ValueError):
        return str(value)
