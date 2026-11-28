"""
synth_core.dim_date - one row per calendar day with the SynthMart 4-5-4 fiscal attributes.

The calendar rules live in ``common.date_utils`` (fiscal year = Sunday closest to Feb 1,
4-5-4 weeks per quarter, 53rd week in period 12); holidays come from
``features.holiday_calendar``.  ``sql/maintenance/rebuild_dim_date.hql`` is the old Hive
version of this job, kept as a DR path; it does not know the retail seasons nor the
holidays added after 2019, so prefer this job whenever Spark is available.

The table is small (16 years ~ 5,800 rows), so it is generated in plain Python on the
driver and written in one go: every run rebuilds the full range, which is how a calendar
correction (FY2017 period 12 in 2020, RDE-951) reaches every date.

Columns (DDL order): date_sk, calendar_date, day_of_week (1 = Sunday), day_name,
is_weekend, week_start_date (Sunday), month_start_date, fiscal_year, fiscal_quarter,
fiscal_period, fiscal_week, fiscal_period_id (FY2023P12), fiscal_period_start_date,
fiscal_period_end_date, is_fiscal_period_end, holiday_name, is_holiday, season_cd,
same_day_ly_date (date - 364), load_ts.
"""
import collections
import datetime
import importlib
import logging

from store_analytics.common.constants import FISCAL_PERIODS_PER_YEAR
from store_analytics.common.date_utils import (
    fiscal_period_info,
    format_date,
    format_fiscal_period_id,
    month_start,
    parse_date,
    same_day_last_year,
    utc_now,
    week_start,
    weeks_in_fiscal_year,
)
from store_analytics.common.exceptions import ConfigError, DataQualityError
from store_analytics.common.job_base import SparkJob
from store_analytics.common.table_registry import Tables

LOG = logging.getLogger(__name__)

HOLIDAY_CALENDAR_MODULE = "store_analytics.features.holiday_calendar"
DEFAULT_START_DATE = "2015-01-01"
DEFAULT_YEARS_AHEAD = 5
SUPPORTED_FISCAL_START_MONTH = 2
DAY_NAMES = ("Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday")

#: calendar season by month; retail overlays in season_for() take precedence
CALENDAR_SEASONS = {12: "WINTER", 1: "WINTER", 2: "WINTER", 3: "SPRING", 4: "SPRING", 5: "SPRING",
                    6: "SUMMER", 7: "SUMMER", 8: "SUMMER", 9: "FALL", 10: "FALL", 11: "FALL"}
SEASON_CODES = ("WINTER", "SPRING", "SUMMER", "FALL", "BACK_TO_SCHOOL", "HOLIDAY")
#: back-to-school window agreed with merchandising (MERCH-2021-14): Jul 15 .. Sep 7
BACK_TO_SCHOOL = ((7, 15), (9, 7))
#: the holiday season starts on Black Friday and ends on Dec 31
HOLIDAY_SEASON_START = "Black Friday"

DIM_DATE_COLUMNS = (
    "date_sk", "calendar_date", "day_of_week", "day_name", "is_weekend", "week_start_date", "month_start_date",
    "fiscal_year", "fiscal_quarter", "fiscal_period", "fiscal_week", "fiscal_period_id", "fiscal_period_start_date",
    "fiscal_period_end_date", "is_fiscal_period_end", "holiday_name", "is_holiday", "season_cd", "same_day_ly_date",
    "load_ts",
)

#: dates whose fiscal attributes are checked on every run (agreed with Finance)
CALENDAR_ANCHORS = (
    ("2024-01-15", 2023, 12, 51, "FY2023P12"),
    ("2023-01-29", 2023, 1, 1, "FY2023P01"),
    ("2024-02-03", 2023, 12, 53, "FY2023P12"),
    ("2024-02-04", 2024, 1, 1, "FY2024P01"),
)


def load_holiday_calendar():
    """The holiday module, or ``None`` when it is not deployed (edge node bootstraps)."""
    try:
        return importlib.import_module(HOLIDAY_CALENDAR_MODULE)
    except ImportError as exc:
        LOG.warning("%s not importable (%s); dim_date is built without holidays", HOLIDAY_CALENDAR_MODULE, exc)
        return None


def holidays_by_year(years, calendar_module=None):
    """``{year: {date: name}}`` for the calendar years in ``years``."""
    module = calendar_module if calendar_module is not None else load_holiday_calendar()
    result = {}
    for year in sorted(set(years)):
        if module is None:
            result[year] = {}
            continue
        try:
            result[year] = dict(module.holidays_for_year(year))
        except ValueError as exc:
            # the holiday rules only cover 1990..2100
            LOG.warning("No holidays for %s: %s", year, exc)
            result[year] = {}
    return result


def season_for(d, holidays=None):
    """Season code of ``d``: the retail overlays first, then the calendar season.

    ``HOLIDAY`` from Black Friday (taken from ``holidays`` = ``{date: name}`` of the year, or
    the day after the 4th Thursday of November) to Dec 31; ``BACK_TO_SCHOOL`` Jul 15 - Sep 7;
    otherwise WINTER/SPRING/SUMMER/FALL by month.
    """
    d = parse_date(d)
    black_friday = None
    if holidays:
        for day, name in holidays.items():
            if name == HOLIDAY_SEASON_START and day.year == d.year:
                black_friday = day
                break
    if black_friday is None:
        first_nov = datetime.date(d.year, 11, 1)
        thanksgiving = first_nov + datetime.timedelta(days=(3 - first_nov.weekday()) % 7 + 21)
        black_friday = thanksgiving + datetime.timedelta(days=1)
    if black_friday <= d <= datetime.date(d.year, 12, 31):
        return "HOLIDAY"
    (start_month, start_day), (end_month, end_day) = BACK_TO_SCHOOL
    if datetime.date(d.year, start_month, start_day) <= d <= datetime.date(d.year, end_month, end_day):
        return "BACK_TO_SCHOOL"
    return CALENDAR_SEASONS[d.month]


def date_row(d, holidays=None, load_ts=None):
    """The DIM_DATE row of one day as an ordered dict."""
    info = fiscal_period_info(d)
    holiday = (holidays or {}).get(d)
    weekday = d.weekday()
    return collections.OrderedDict([
        ("date_sk", int(d.strftime("%Y%m%d"))),
        ("calendar_date", d),
        ("day_of_week", (weekday + 1) % 7 + 1),
        ("day_name", DAY_NAMES[weekday]),
        ("is_weekend", weekday >= 5),
        ("week_start_date", week_start(d)),
        ("month_start_date", month_start(d)),
        ("fiscal_year", info.fiscal_year),
        ("fiscal_quarter", info.fiscal_quarter),
        ("fiscal_period", info.fiscal_period),
        ("fiscal_week", info.fiscal_week),
        ("fiscal_period_id", format_fiscal_period_id(info.fiscal_year, info.fiscal_period)),
        ("fiscal_period_start_date", info.period_start),
        ("fiscal_period_end_date", info.period_end),
        ("is_fiscal_period_end", d == info.period_end),
        ("holiday_name", holiday),
        ("is_holiday", holiday is not None),
        ("season_cd", season_for(d, holidays)),
        ("same_day_ly_date", same_day_last_year(d)),
        ("load_ts", load_ts),
    ])


def build_date_rows(start, end, fiscal_start_month=2, calendar_module=None, load_ts=None):
    """DIM_DATE rows for ``start``..``end`` inclusive (pure Python, no Spark).

    ``fiscal_start_month`` is kept for the 2019 call sites; the calendar code only supports
    the February start of the 4-5-4 calendar and anything else is a configuration error.
    """
    start, end = parse_date(start), parse_date(end)
    if end < start:
        raise ValueError("dim_date range end %s is before start %s" % (end, start))
    if int(fiscal_start_month) != SUPPORTED_FISCAL_START_MONTH:
        raise ConfigError("business.fiscal_year_start_month=%s is not supported; the 4-5-4 calendar starts on the "
                          "Sunday closest to February 1" % fiscal_start_month,
                          key="business.fiscal_year_start_month")
    holidays = holidays_by_year(range(start.year, end.year + 1), calendar_module)
    rows = []
    day = start
    while day <= end:
        rows.append(date_row(day, holidays.get(day.year), load_ts=load_ts))
        day += datetime.timedelta(days=1)
    return rows


def validate_date_rows(rows):
    """Calendar consistency checks; returns a list of problems (empty when fine).

    * contiguous dates and unique ``date_sk``;
    * fiscal weeks run 1..52/53 without gaps inside a complete fiscal year;
    * every fiscal period of a complete year has 4 or 5 weeks and periods are 1..12;
    * the anchor dates in :data:`CALENDAR_ANCHORS` have the agreed attributes.
    """
    problems = []
    if not rows:
        return ["no rows generated"]
    seen = set()
    previous = None
    weeks_per_year = collections.defaultdict(set)
    days_per_period = collections.Counter()
    by_date = {}
    for row in rows:
        d = row["calendar_date"]
        by_date[format_date(d)] = row
        if row["date_sk"] in seen:
            problems.append("duplicate date_sk %s" % row["date_sk"])
        seen.add(row["date_sk"])
        if previous is not None and (d - previous).days != 1:
            problems.append("gap between %s and %s" % (previous, d))
        previous = d
        weeks_per_year[row["fiscal_year"]].add(row["fiscal_week"])
        days_per_period[(row["fiscal_year"], row["fiscal_period"])] += 1
        if not 1 <= row["fiscal_period"] <= FISCAL_PERIODS_PER_YEAR:
            problems.append("fiscal_period %s out of range on %s" % (row["fiscal_period"], d))
    first, last = rows[0]["calendar_date"], rows[-1]["calendar_date"]
    for year, weeks in sorted(weeks_per_year.items()):
        expected = weeks_in_fiscal_year(year)
        complete = fiscal_period_info(first).fiscal_year < year < fiscal_period_info(last).fiscal_year
        if complete and weeks != set(range(1, expected + 1)):
            problems.append("FY%s has weeks %s..%s (%d distinct), expected 1..%d"
                            % (year, min(weeks), max(weeks), len(weeks), expected))
    for (year, period), days in sorted(days_per_period.items()):
        complete = fiscal_period_info(first).fiscal_year < year < fiscal_period_info(last).fiscal_year
        if complete and days not in (28, 35):
            problems.append("%s has %d days" % (format_fiscal_period_id(year, period), days))
    for anchor, year, period, week, period_id in CALENDAR_ANCHORS:
        row = by_date.get(anchor)
        if row is None:
            continue
        actual = (row["fiscal_year"], row["fiscal_period"], row["fiscal_week"], row["fiscal_period_id"])
        if actual != (year, period, week, period_id):
            problems.append("anchor %s is %s, expected %s" % (anchor, actual, (year, period, week, period_id)))
    return problems


def default_range(run_date, config=None):
    """``(start, end)``: ``dim_date.start_date`` (2015-01-01) to Dec 31 of run year + 5."""
    start = DEFAULT_START_DATE
    years_ahead = DEFAULT_YEARS_AHEAD
    if config is not None:
        start = config.get("dim_date.start_date", start) or start
        years_ahead = int(config.get("dim_date.years_ahead", years_ahead) or years_ahead)
    run = parse_date(run_date)
    return parse_date(start), datetime.date(run.year + years_ahead, 12, 31)


class DimDateBuildJob(SparkJob):
    """Rebuild synth_core.dim_date (4-5-4 fiscal calendar, holidays, seasons)."""

    job_name = "build_dim_date"
    pipeline = "reference_data"
    input_tables = (Tables.DIM_DATE,)
    output_tables = (Tables.DIM_DATE,)
    spark_profile = "small"

    def resolve_range(self):
        start, end = default_range(self.run_date, self.config)
        start = self.param("start_date", None, cast=datetime.date) or start
        end = self.param("end_date", None, cast=datetime.date) or end
        if end < start:
            raise ConfigError("dim_date end %s before start %s" % (end, start), key="end_date")
        if end < self.run_date:
            raise ConfigError("dim_date must cover the run date %s (end_date=%s)" % (self.run_date, end),
                              key="end_date")
        return start, end

    def existing_summary(self):
        """Row count and date range of the current table (``None`` values when empty)."""
        from pyspark.sql import functions as F
        current = self.read_table(Tables.DIM_DATE, columns=["date_sk", "calendar_date"])
        row = current.agg(F.count(F.lit(1)).alias("rows"), F.min("calendar_date").alias("first"),
                          F.max("calendar_date").alias("last")).collect()[0]
        return {"rows": int(row["rows"] or 0), "first": row["first"], "last": row["last"]}

    def build_frame(self, start, end):
        from store_analytics.common.schema_registry import get_table_schema
        load_ts = utc_now().replace(microsecond=0)
        fiscal_month = self.config.get_int("business.fiscal_year_start_month", SUPPORTED_FISCAL_START_MONTH)
        rows = build_date_rows(start, end, fiscal_start_month=fiscal_month, load_ts=load_ts)
        problems = validate_date_rows(rows)
        if problems:
            raise DataQualityError("dim_date calendar checks failed: %s" % "; ".join(problems[:10]),
                                   rule_id="DIM_DATE_CALENDAR", details={"problems": problems[:50]})
        schema = get_table_schema(Tables.DIM_DATE)
        ordered = [tuple(row[name] for name in schema.names) for row in rows]
        frame = self.spark.createDataFrame(ordered, schema)
        holidays = sum(1 for row in rows if row["is_holiday"])
        period_ends = sum(1 for row in rows if row["is_fiscal_period_end"])
        return frame, {"rows": len(rows), "holidays": holidays, "fiscal_period_ends": period_ends}

    def execute(self):
        start, end = self.resolve_range()
        existing = self.existing_summary()
        force = self.param("force", False, cast=bool)
        if (not force and existing["rows"] and existing["first"] is not None
                and existing["first"] <= start and existing["last"] >= end
                and existing["rows"] == (end - start).days + 1):
            return self.skip("dim_date already covers %s..%s (%d rows); pass --param force=true to rebuild"
                             % (start, end, existing["rows"]), existing_rows=existing["rows"])
        frame, stats = self.build_frame(start, end)
        self.logger.info("dim_date %s..%s: %d rows, %d holidays, %d fiscal period ends (was %d rows)", start, end,
                         stats["rows"], stats["holidays"], stats["fiscal_period_ends"], existing["rows"])
        self.write_table(frame.coalesce(1), Tables.DIM_DATE, mode="overwrite")
        metrics = collections.OrderedDict([
            ("start_date", format_date(start)),
            ("end_date", format_date(end)),
            ("previous_rows", existing["rows"]),
        ])
        metrics.update(stats)
        return metrics


if __name__ == "__main__":
    import sys
    sys.exit(DimDateBuildJob.main())
