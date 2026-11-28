"""
Window specifications and window-based column helpers shared by the feature jobs.

Time windows are expressed as *range* frames over an integer day or week index rather than
row frames: a customer or SKU/store series has gaps (no purchase, no sale), and
``rowsBetween(-3, 0)`` over a gappy series silently spans months.  ``day_index`` /
``week_index`` turn a date into a dense integer (days since 1970-01-01, Sunday weeks since
1970-01-04) so ``rangeBetween`` means calendar days or weeks.

The rolling helpers treat missing periods as zero (``sum / window length``) because a week
without a sale row *is* a zero-demand week for a stocked SKU; use ``rolling_mean_present``
for averages over the observed periods only.
"""
from pyspark.sql import Window
from pyspark.sql import functions as F

EPOCH = "1970-01-01"
#: first Sunday after the epoch; weeks are Sunday..Saturday like the fiscal calendar
EPOCH_SUNDAY = "1970-01-04"


def _cols(names):
    return [F.col(n) if isinstance(n, str) else n for n in (names or [])]


def _as_col(column):
    return F.col(column) if isinstance(column, str) else column


# ---------------------------------------------------------------------------------------
# index columns
# ---------------------------------------------------------------------------------------
def day_index(date_col):
    """Days since 1970-01-01 of a date/timestamp/ISO-string column."""
    return F.datediff(F.to_date(_as_col(date_col)), F.lit(EPOCH).cast("date"))


def week_index(date_col):
    """Sunday-based week number (0 = week of 1970-01-04) of a date column."""
    return F.floor(F.datediff(F.to_date(_as_col(date_col)), F.lit(EPOCH_SUNDAY).cast("date")) / F.lit(7)) \
        .cast("int")


def week_start_col(date_col):
    """Sunday on or before the date (``next_day`` returns the *following* Sunday, hence -7)."""
    return F.date_sub(F.next_day(F.to_date(_as_col(date_col)), "Sun"), 7)


def week_start_from_index(index_col):
    return F.date_add(F.lit(EPOCH_SUNDAY).cast("date"), (_as_col(index_col) * F.lit(7)).cast("int"))


# ---------------------------------------------------------------------------------------
# window specs
# ---------------------------------------------------------------------------------------
def partition_window(partition_cols):
    if not partition_cols:
        return Window.partitionBy(F.lit(1))
    return Window.partitionBy(*_cols(partition_cols))


def ordered_window(partition_cols, order_cols):
    return partition_window(partition_cols).orderBy(*_cols(order_cols))


def latest_first_window(partition_cols, order_cols):
    """Rows of a key ordered newest first (for ``row_number() == 1`` latest-record picks)."""
    orders = [_as_col(c).desc_nulls_last() for c in order_cols]
    return partition_window(partition_cols).orderBy(*orders)


def trailing_range_window(partition_cols, index_col, size, include_current=True):
    """Range frame over the ``size`` index units ending at the current row (or before it)."""
    if int(size) < 1:
        raise ValueError("window size must be >= 1")
    end = 0 if include_current else -1
    start = -(int(size) - 1) if include_current else -int(size)
    return ordered_window(partition_cols, [index_col]).rangeBetween(start, end)


def exact_offset_window(partition_cols, index_col, offset):
    """Frame holding only the row exactly ``offset`` index units before the current row."""
    return ordered_window(partition_cols, [index_col]).rangeBetween(-int(offset), -int(offset))


def cumulative_window(partition_cols, order_cols):
    return ordered_window(partition_cols, order_cols).rowsBetween(Window.unboundedPreceding, Window.currentRow)


def whole_partition_window(partition_cols, order_cols=None):
    window = partition_window(partition_cols)
    if order_cols:
        window = window.orderBy(*_cols(order_cols))
    return window.rowsBetween(Window.unboundedPreceding, Window.unboundedFollowing)


# ---------------------------------------------------------------------------------------
# column helpers
# ---------------------------------------------------------------------------------------
def exact_lag(value_col, partition_cols, index_col, offset):
    """Value exactly ``offset`` periods earlier, NULL when that period has no row.

    ``F.lag`` would return the previous *row*, which is the wrong week whenever the series
    has a gap.
    """
    return F.max(_as_col(value_col)).over(exact_offset_window(partition_cols, index_col, offset))


def add_exact_lags(df, value_col, partition_cols, index_col, lags, name_pattern):
    """Add one column per lag, e.g. ``name_pattern="units_lag_{}w"`` -> units_lag_1w ..."""
    for lag in lags:
        df = df.withColumn(name_pattern.format(lag), exact_lag(value_col, partition_cols, index_col, lag))
    return df


def rolling_sum(value_col, partition_cols, index_col, size, include_current=True):
    window = trailing_range_window(partition_cols, index_col, size, include_current)
    return F.sum(F.coalesce(_as_col(value_col).cast("double"), F.lit(0.0))).over(window)


def rolling_mean_zero_filled(value_col, partition_cols, index_col, size, include_current=True):
    """Mean over ``size`` periods counting periods without a row as zero."""
    return rolling_sum(value_col, partition_cols, index_col, size, include_current) / F.lit(float(size))


def rolling_mean_present(value_col, partition_cols, index_col, size, include_current=True):
    window = trailing_range_window(partition_cols, index_col, size, include_current)
    return F.avg(_as_col(value_col).cast("double")).over(window)


def rolling_std_zero_filled(value_col, partition_cols, index_col, size, include_current=True):
    """Sample standard deviation over ``size`` periods, missing periods counted as zero.

    Computed from the running sum and sum of squares: ``var = (S2 - S1^2 / n) / (n - 1)``,
    floored at 0 against floating point noise.
    """
    n = float(size)
    if n < 2:
        raise ValueError("standard deviation needs a window of at least 2")
    window = trailing_range_window(partition_cols, index_col, size, include_current)
    value = F.coalesce(_as_col(value_col).cast("double"), F.lit(0.0))
    s1 = F.sum(value).over(window)
    s2 = F.sum(value * value).over(window)
    variance = (s2 - s1 * s1 / F.lit(n)) / F.lit(n - 1.0)
    return F.sqrt(F.greatest(variance, F.lit(0.0)))


def rolling_count(partition_cols, index_col, size, include_current=True):
    return F.count(F.lit(1)).over(trailing_range_window(partition_cols, index_col, size, include_current))


def rolling_ols_slope(value_col, partition_cols, index_col, size):
    """Least squares slope of the value on the period index over the trailing ``size`` periods.

    Missing periods are zeros, so x always covers the contiguous ``t-size+1 .. t`` and
    ``sum(x)``/``sum(x^2)`` reduce to closed forms; the denominator ``n * Sxx - Sx^2`` is the
    constant ``n^2 (n^2 - 1) / 12``.  x runs 0..n-1 from the oldest period of the window;
    week indices are ~3000, so ``sum(idx * y)`` stays well inside double precision.
    """
    n = float(size)
    if n < 2:
        raise ValueError("a slope needs a window of at least 2 periods")
    window = trailing_range_window(partition_cols, index_col, size, include_current=True)
    y = F.coalesce(_as_col(value_col).cast("double"), F.lit(0.0))
    index = _as_col(index_col).cast("double")
    sum_y = F.sum(y).over(window)
    # x relative to the window start: x = idx - (t - n + 1), so sum(x*y) = sum(idx*y) - (t - n + 1) * sum(y)
    sum_xy = F.sum(index * y).over(window) - (index - F.lit(n - 1.0)) * sum_y
    sum_x = n * (n - 1.0) / 2.0
    denominator = n * n * (n * n - 1.0) / 12.0
    return (F.lit(n) * sum_xy - F.lit(sum_x) * sum_y) / F.lit(denominator)


def running_total(value_col, partition_cols, order_cols):
    return F.sum(_as_col(value_col)).over(cumulative_window(partition_cols, order_cols))


def share_of_partition(value_col, partition_cols):
    """Value divided by the partition total (NULL when the total is 0 or NULL)."""
    total = F.sum(_as_col(value_col)).over(partition_window(partition_cols))
    return F.when(total.isNull() | (total == 0), F.lit(None)).otherwise(_as_col(value_col) / total)


def keep_latest(df, key_cols, order_cols, rank_col="_sa_rank"):
    """One row per key: the newest by ``order_cols`` (NULLs last)."""
    ranked = df.withColumn(rank_col, F.row_number().over(latest_first_window(key_cols, order_cols)))
    return ranked.where(F.col(rank_col) == 1).drop(rank_col)


def max_by(value_col, order_col):
    """Aggregate expression: ``value_col`` of the row with the highest ``order_col``.

    Spark 2.4 has no ``max_by``; the struct trick compares the order column first.
    """
    return F.max(F.struct(_as_col(order_col).alias("o"), _as_col(value_col).alias("v")))["v"]
