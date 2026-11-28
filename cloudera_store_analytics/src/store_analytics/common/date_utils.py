"""
Date helpers and the SynthMart 4-5-4 retail fiscal calendar.

Calendar rules (agreed with Finance in 2019, documented in docs/data_model.md):

* fiscal weeks run Sunday .. Saturday;
* fiscal year N starts on the Sunday closest to 1 February of calendar year N, so
  FY2023 runs 2023-01-29 .. 2024-02-03 and FY2024 starts 2024-02-04;
* every quarter has 13 weeks split 4-5-4 into three fiscal periods (P1..P12);
* most years have 52 weeks; when the closest-Sunday rule pushes the next year's start
  out by a week the year has 53 weeks and the extra week is appended to period 12
  (the NRF convention), giving P12 five weeks (FY2017, FY2023, FY2028, ...);
* comparable "same day last year" is date - 364 days (same weekday, same fiscal week).

``fiscal_period_id`` is formatted ``FY2023P12`` with a zero-padded period (``FY2024P01``)
so the partition directories of synth_features.store_performance_features and
synth_mart.margin_summary sort correctly.

Pure Python on purpose: used on the driver, inside UDFs, by the dim_date builder and by
the heavy-backfill chunking; nothing in here imports pyspark.
"""
import calendar
import datetime
import functools
import re
from collections import namedtuple

from store_analytics.common.constants import (
    COMPACT_DATE_FMT,
    COMPARABLE_DAY_OFFSET,
    DATE_FMT,
    DEFAULT_FISCAL_PATTERN,
    FISCAL_PATTERN_WEEKS,
    FISCAL_PERIODS_PER_YEAR,
    MONTH_ID_FMT,
)

ONE_DAY = datetime.timedelta(days=1)
ONE_WEEK = datetime.timedelta(days=7)

FiscalPeriod = namedtuple(
    "FiscalPeriod",
    "fiscal_year fiscal_quarter fiscal_period fiscal_week period_start period_end",
)

_DATE_FORMATS = (
    (re.compile(r"^\d{4}-\d{1,2}-\d{1,2}$"), "%Y-%m-%d"),
    (re.compile(r"^\d{8}$"), "%Y%m%d"),
    (re.compile(r"^\d{4}/\d{1,2}/\d{1,2}$"), "%Y/%m/%d"),
)
_TIMESTAMP_PREFIX = re.compile(r"^(\d{4}-\d{2}-\d{2})[ T]\d{2}:\d{2}(?::\d{2}(?:\.\d+)?)?(?:Z|[+-]\d{2}:?\d{2})?$")
_FISCAL_PERIOD_ID = re.compile(r"^FY(\d{4})P(\d{1,2})$", re.IGNORECASE)
_MONTH_ID = re.compile(r"^(\d{4})-(\d{2})$")


# ---------------------------------------------------------------------------------------
# Parsing / formatting
# ---------------------------------------------------------------------------------------
def parse_date(value):
    """Coerce ``value`` to a ``datetime.date``.

    Accepts ``date``/``datetime`` objects and the strings ``YYYY-MM-DD``, ``YYYYMMDD``,
    ``YYYY/MM/DD`` and timestamps such as ``2024-01-15 08:30:00`` (time is dropped).
    """
    if value is None:
        raise ValueError("a date value is required")
    if isinstance(value, datetime.datetime):
        return value.date()
    if isinstance(value, datetime.date):
        return value
    text = str(value).strip()
    if not text:
        raise ValueError("a date value is required (got an empty string)")
    ts_match = _TIMESTAMP_PREFIX.match(text)
    if ts_match:
        text = ts_match.group(1)
    for pattern, fmt in _DATE_FORMATS:
        if pattern.match(text):
            try:
                return datetime.datetime.strptime(text, fmt).date()
            except ValueError as exc:
                raise ValueError("invalid date %r: %s" % (value, exc))
    raise ValueError("unrecognised date %r (expected YYYY-MM-DD or YYYYMMDD)" % (value,))


def format_date(d, fmt=DATE_FMT):
    """Format a date (or anything :func:`parse_date` accepts); datetimes keep their time part."""
    if isinstance(d, datetime.datetime):
        return d.strftime(fmt)
    return parse_date(d).strftime(fmt)


def compact(d):
    """``2024-01-15`` -> ``"20240115"`` (landing directory / file-name format)."""
    return format_date(d, COMPACT_DATE_FMT)


def month_id(d):
    """``2024-01-15`` -> ``"2024-01"`` (snapshot_month partition format)."""
    return format_date(d, MONTH_ID_FMT)


def parse_month_id(value):
    """``"2024-01"`` -> ``date(2024, 1, 1)``."""
    match = _MONTH_ID.match(str(value).strip())
    if not match:
        raise ValueError("invalid month id %r (expected YYYY-MM)" % (value,))
    year, month = int(match.group(1)), int(match.group(2))
    if not 1 <= month <= 12:
        raise ValueError("invalid month in %r" % (value,))
    return datetime.date(year, month, 1)


def utc_now():
    """Naive UTC ``datetime`` (the cluster and all audit timestamps are UTC)."""
    return datetime.datetime.now(datetime.timezone.utc).replace(tzinfo=None)


def utc_today():
    return utc_now().date()


# ---------------------------------------------------------------------------------------
# Plain calendar arithmetic
# ---------------------------------------------------------------------------------------
def yesterday(today=None):
    """Default business date for daily jobs: the day before ``today`` (UTC)."""
    base = parse_date(today) if today is not None else utc_today()
    return base - ONE_DAY


def add_days(d, n):
    return parse_date(d) + datetime.timedelta(days=int(n))


def days_between(a, b):
    """Signed number of days from ``a`` to ``b``."""
    return (parse_date(b) - parse_date(a)).days


def date_range(start, end):
    """All dates from ``start`` to ``end`` inclusive (empty list when start > end)."""
    return list(iter_dates(start, end))


def iter_dates(start, end):
    current, last = parse_date(start), parse_date(end)
    while current <= last:
        yield current
        current += ONE_DAY


def week_start(d):
    """Sunday on or before ``d`` (fiscal weeks start on Sunday)."""
    d = parse_date(d)
    return d - datetime.timedelta(days=(d.weekday() + 1) % 7)


def week_end(d):
    """Saturday on or after ``d``."""
    return week_start(d) + datetime.timedelta(days=6)


def is_week_end(d):
    """True on Saturdays, the last day of a fiscal week."""
    return parse_date(d).weekday() == 5


def month_start(d):
    d = parse_date(d)
    return d.replace(day=1)


def month_end(d):
    d = parse_date(d)
    return d.replace(day=calendar.monthrange(d.year, d.month)[1])


def is_month_end(d):
    d = parse_date(d)
    return d == month_end(d)


def add_months(d, n):
    """Add ``n`` calendar months, clamping the day (``2024-01-31`` + 1 -> ``2024-02-29``)."""
    d = parse_date(d)
    month_index = d.month - 1 + int(n)
    year = d.year + month_index // 12
    month = month_index % 12 + 1
    day = min(d.day, calendar.monthrange(year, month)[1])
    return datetime.date(year, month, day)


def months_between(a, b):
    """Whole calendar months from ``a`` to ``b``, ignoring the day of month.

    Used for cohort ages (``months_since_first_purchase``); 2024-01-31 -> 2024-02-01 is 1.
    """
    a, b = parse_date(a), parse_date(b)
    return (b.year - a.year) * 12 + (b.month - a.month)


def month_ids_between(start, end):
    """``["2023-11", "2023-12", "2024-01"]`` for any dates inside those months (inclusive)."""
    first, last = month_start(start), month_start(end)
    months = []
    current = first
    while current <= last:
        months.append(month_id(current))
        current = add_months(current, 1)
    return months


def same_day_last_year(d):
    """Comparable day last year: ``d - 364`` days (same weekday and fiscal week)."""
    return parse_date(d) - datetime.timedelta(days=COMPARABLE_DAY_OFFSET)


# ---------------------------------------------------------------------------------------
# 4-5-4 fiscal calendar
# ---------------------------------------------------------------------------------------
@functools.lru_cache(maxsize=512)
def fiscal_year_start(year):
    """Sunday closest to 1 February of calendar ``year`` (start of fiscal year ``year``)."""
    year = int(year)
    if year < 1900 or year > 2200:
        raise ValueError("fiscal year out of supported range: %r" % (year,))
    feb_first = datetime.date(year, 2, 1)
    days_back = (feb_first.weekday() + 1) % 7  # distance to the Sunday on/before Feb 1
    previous_sunday = feb_first - datetime.timedelta(days=days_back)
    if days_back <= 3:
        return previous_sunday
    return previous_sunday + ONE_WEEK


def fiscal_year_end(year):
    """Saturday before the next fiscal year starts."""
    return fiscal_year_start(int(year) + 1) - ONE_DAY


def weeks_in_fiscal_year(year):
    return (fiscal_year_start(int(year) + 1) - fiscal_year_start(year)).days // 7


def is_53_week_year(year):
    return weeks_in_fiscal_year(year) == 53


def fiscal_year_of(d):
    """Fiscal year containing ``d`` (dates in January usually belong to the previous FY)."""
    d = parse_date(d)
    year = d.year
    if d < fiscal_year_start(year):
        year -= 1
    return year


def period_weeks(year, pattern=DEFAULT_FISCAL_PATTERN):
    """Number of weeks in each of the 12 periods of ``year`` (53rd week goes to P12)."""
    try:
        quarter = FISCAL_PATTERN_WEEKS[pattern]
    except KeyError:
        raise ValueError("unsupported fiscal calendar pattern %r (known: %s)"
                         % (pattern, ", ".join(sorted(FISCAL_PATTERN_WEEKS))))
    weeks = list(quarter) * 4
    if is_53_week_year(year):
        weeks[-1] += 1
    return weeks


def fiscal_period_bounds(year, period, pattern=DEFAULT_FISCAL_PATTERN):
    """``(start, end)`` dates of fiscal period ``period`` (1..12) of fiscal ``year``."""
    period = int(period)
    if not 1 <= period <= FISCAL_PERIODS_PER_YEAR:
        raise ValueError("fiscal period must be 1..12, got %r" % (period,))
    weeks = period_weeks(year, pattern)
    start = fiscal_year_start(year) + ONE_WEEK * sum(weeks[: period - 1])
    end = start + ONE_WEEK * weeks[period - 1] - ONE_DAY
    return start, end


def fiscal_quarter_bounds(year, quarter, pattern=DEFAULT_FISCAL_PATTERN):
    quarter = int(quarter)
    if not 1 <= quarter <= 4:
        raise ValueError("fiscal quarter must be 1..4, got %r" % (quarter,))
    start, _ = fiscal_period_bounds(year, quarter * 3 - 2, pattern)
    _, end = fiscal_period_bounds(year, quarter * 3, pattern)
    return start, end


def fiscal_week_bounds(year, week):
    """``(sunday, saturday)`` of fiscal week ``week`` (1..52/53) of fiscal ``year``."""
    week = int(week)
    if not 1 <= week <= weeks_in_fiscal_year(year):
        raise ValueError("fiscal week %r out of range for FY%s" % (week, year))
    start = fiscal_year_start(year) + ONE_WEEK * (week - 1)
    return start, start + datetime.timedelta(days=6)


def fiscal_period_info(d, pattern=DEFAULT_FISCAL_PATTERN):
    """Fiscal attributes of ``d`` as a :data:`FiscalPeriod`.

    Example: 2024-01-15 is FY2023, Q4, P12, fiscal week 51; P12 of FY2023 runs
    2023-12-31 .. 2024-02-03 (five weeks, because FY2023 is a 53-week year).
    """
    d = parse_date(d)
    year = fiscal_year_of(d)
    year_start = fiscal_year_start(year)
    week = (d - year_start).days // 7 + 1
    weeks = period_weeks(year, pattern)
    elapsed = 0
    period = len(weeks)
    for index, length in enumerate(weeks, 1):
        if week <= elapsed + length:
            period = index
            break
        elapsed += length
    period_start = year_start + ONE_WEEK * elapsed
    period_end = period_start + ONE_WEEK * weeks[period - 1] - ONE_DAY
    quarter = (period - 1) // 3 + 1
    return FiscalPeriod(year, quarter, period, week, period_start, period_end)


def format_fiscal_period_id(year, period):
    return "FY{:04d}P{:02d}".format(int(year), int(period))


def fiscal_period_id(d):
    """``2024-01-15`` -> ``"FY2023P12"``."""
    info = fiscal_period_info(d)
    return format_fiscal_period_id(info.fiscal_year, info.fiscal_period)


def parse_fiscal_period_id(value):
    """``"FY2023P12"`` (or ``"FY2024P1"``) -> ``(2023, 12)``."""
    match = _FISCAL_PERIOD_ID.match(str(value).strip())
    if not match:
        raise ValueError("invalid fiscal period id %r (expected FYyyyyPnn)" % (value,))
    year, period = int(match.group(1)), int(match.group(2))
    if not 1 <= period <= FISCAL_PERIODS_PER_YEAR:
        raise ValueError("invalid fiscal period in %r" % (value,))
    return year, period


def fiscal_period_from_id(value, pattern=DEFAULT_FISCAL_PATTERN):
    """:data:`FiscalPeriod` for a period id; ``fiscal_week`` is the first week of the period."""
    year, period = parse_fiscal_period_id(value)
    return fiscal_period_info(fiscal_period_bounds(year, period, pattern)[0], pattern)


def is_fiscal_period_end(d):
    """True on the last day (a Saturday) of a fiscal period."""
    d = parse_date(d)
    return d == fiscal_period_info(d).period_end


def is_fiscal_year_end(d):
    d = parse_date(d)
    return d == fiscal_year_end(fiscal_year_of(d))


def previous_fiscal_period(year, period):
    """``(year, period)`` of the period before; P1 rolls back to P12 of the previous year."""
    year, period = int(year), int(period)
    if period == 1:
        return year - 1, FISCAL_PERIODS_PER_YEAR
    return year, period - 1


def next_fiscal_period(year, period):
    year, period = int(year), int(period)
    if period == FISCAL_PERIODS_PER_YEAR:
        return year + 1, 1
    return year, period + 1


def fiscal_periods_in_year(year, pattern=DEFAULT_FISCAL_PATTERN):
    """The 12 :data:`FiscalPeriod` records of ``year`` (fiscal_week = first week of the period)."""
    return [fiscal_period_info(fiscal_period_bounds(year, p, pattern)[0], pattern)
            for p in range(1, FISCAL_PERIODS_PER_YEAR + 1)]


def fiscal_periods_between(start, end, pattern=DEFAULT_FISCAL_PATTERN):
    """Every fiscal period overlapping ``[start, end]``, oldest first.

    Each item's ``fiscal_week`` is the first fiscal week of that period.
    """
    start, end = parse_date(start), parse_date(end)
    if start > end:
        return []
    periods = []
    info = fiscal_period_info(start, pattern)
    while info.period_start <= end:
        first_day = info.period_start
        periods.append(fiscal_period_info(first_day, pattern))
        info = fiscal_period_info(info.period_end + ONE_DAY, pattern)
    return periods


def trailing_fiscal_periods(as_of, n, include_current=True, pattern=DEFAULT_FISCAL_PATTERN):
    """The ``n`` most recent fiscal periods ending with the one containing ``as_of``.

    With ``include_current=False`` the window ends with the last *completed* period
    before ``as_of`` -- that is what the rolling 13-period basket affinity uses when it
    runs mid-period.  Oldest first.
    """
    n = int(n)
    if n <= 0:
        return []
    info = fiscal_period_info(as_of, pattern)
    year, period = info.fiscal_year, info.fiscal_period
    if not include_current:
        year, period = previous_fiscal_period(year, period)
    periods = []
    for _ in range(n):
        periods.append(fiscal_period_info(fiscal_period_bounds(year, period, pattern)[0], pattern))
        year, period = previous_fiscal_period(year, period)
    periods.reverse()
    return periods


# ---------------------------------------------------------------------------------------
# Chunking for backfills
# ---------------------------------------------------------------------------------------
def chunk_date_range(start, end, chunk_days):
    """Split ``[start, end]`` into consecutive inclusive ``(chunk_start, chunk_end)`` tuples."""
    chunk_days = int(chunk_days)
    if chunk_days <= 0:
        raise ValueError("chunk_days must be positive, got %r" % (chunk_days,))
    start, end = parse_date(start), parse_date(end)
    chunks = []
    current = start
    while current <= end:
        chunk_end = min(current + datetime.timedelta(days=chunk_days - 1), end)
        chunks.append((current, chunk_end))
        current = chunk_end + ONE_DAY
    return chunks


def _chunks_from_boundaries(start, end, boundaries, size):
    """Group consecutive ``(s, e)`` boundary pairs ``size`` at a time, clipped to [start, end]."""
    chunks = []
    for index in range(0, len(boundaries), size):
        group = boundaries[index:index + size]
        chunk_start = max(group[0][0], start)
        chunk_end = min(group[-1][1], end)
        if chunk_start <= chunk_end:
            chunks.append((chunk_start, chunk_end))
    return chunks


def chunk_by_unit(start, end, unit, size=1):
    """Chunk ``[start, end]`` by ``day``, ``week`` (Sun-Sat), ``month`` or ``fiscal_period``.

    Chunks are aligned to unit boundaries and clipped to the requested range; this is
    what jobs/run_heavy_backfill.py uses for ``chunk_unit`` / ``chunk_size`` from
    config/heavy_jobs.yaml.
    """
    start, end = parse_date(start), parse_date(end)
    size = int(size)
    if size <= 0:
        raise ValueError("chunk size must be positive, got %r" % (size,))
    if start > end:
        return []
    unit = (unit or "day").lower()
    if unit == "day":
        return chunk_date_range(start, end, size)
    if unit == "week":
        boundaries = []
        current = week_start(start)
        while current <= end:
            boundaries.append((current, current + datetime.timedelta(days=6)))
            current += ONE_WEEK
        return _chunks_from_boundaries(start, end, boundaries, size)
    if unit == "month":
        boundaries = []
        current = month_start(start)
        while current <= end:
            boundaries.append((current, month_end(current)))
            current = add_months(current, 1)
        return _chunks_from_boundaries(start, end, boundaries, size)
    if unit in ("fiscal_period", "period"):
        boundaries = [(p.period_start, p.period_end) for p in fiscal_periods_between(start, end)]
        return _chunks_from_boundaries(start, end, boundaries, size)
    raise ValueError("unsupported chunk unit %r (day, week, month, fiscal_period)" % (unit,))
