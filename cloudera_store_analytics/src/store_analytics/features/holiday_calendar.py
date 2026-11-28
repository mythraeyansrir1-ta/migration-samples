"""
SynthMart trading holiday calendar.

Rule-based so it never needs a reference table refresh: each holiday is a fixed date, the
n-th weekday of a month, or an offset from another holiday.  The calendar feeds
``synth_core.dim_date.holiday_name`` / ``is_holiday`` (engineering/core/dim_date_builder.py),
the ``holiday_flag`` of product_demand_features and the promo baseline exclusions.

Two lists are kept apart on purpose:

* ``HOLIDAY_RULES`` - the eight company holidays published in dim_date.  Changing this list
  changes ``dim_date`` and therefore every LY comparison; agree it with Merch Planning first
  (RDE-1187).
* ``RETAIL_EVENT_RULES`` - trading events that move demand but are not holidays (Cyber
  Monday, Back to School ...).  Used by the demand features only.  ``regions`` restricts an
  event to some regions (Boxing Day is a Coastal/Canada event).

Dates are the actual dates, not the observed weekday.  ``observed_date`` gives the
Friday/Monday substitute used by Finance for the store-closure calendar.
"""
import collections
import datetime
import functools
import logging

LOG = logging.getLogger(__name__)

MONDAY, TUESDAY, WEDNESDAY, THURSDAY, FRIDAY, SATURDAY, SUNDAY = range(7)
LAST = -1

#: rule_type is FIXED (month/day), NTH_WEEKDAY (month/weekday/nth, nth=-1 is the last one)
#: or OFFSET (offset_days from the holiday named in ``anchor``)
HolidayRule = collections.namedtuple(
    "HolidayRule", "name rule_type month day weekday nth anchor offset_days category store_closed regions")


def _fixed(name, month, day, category="NATIONAL", store_closed=False, regions=None):
    return HolidayRule(name, "FIXED", month, day, None, None, None, None, category, store_closed, regions)


def _nth(name, month, weekday, nth, category="NATIONAL", store_closed=False, regions=None):
    return HolidayRule(name, "NTH_WEEKDAY", month, None, weekday, nth, None, None, category, store_closed, regions)


def _offset(name, anchor, offset_days, category="RETAIL", store_closed=False, regions=None):
    return HolidayRule(name, "OFFSET", None, None, None, None, anchor, offset_days, category, store_closed, regions)


HOLIDAY_RULES = (
    _fixed("New Year's Day", 1, 1),
    _fixed("Founders Day", 3, 1, category="COMPANY"),          # SynthMart founded 1 March 1987
    _fixed("Independence Day", 7, 4),
    _nth("Harvest Day", 10, MONDAY, 2, category="COMPANY"),
    _nth("Thanksgiving Day", 11, THURSDAY, 4, store_closed=True),
    _offset("Black Friday", "Thanksgiving Day", 1),
    _fixed("Christmas Eve", 12, 24),
    _fixed("Christmas Day", 12, 25, store_closed=True),
)

RETAIL_EVENT_RULES = (
    _fixed("Valentine's Day", 2, 14, category="EVENT"),
    _nth("Mother's Day", 5, SUNDAY, 2, category="EVENT"),
    _nth("Back to School Kickoff", 8, SATURDAY, 1, category="EVENT"),
    _fixed("Halloween", 10, 31, category="EVENT"),
    _offset("Cyber Monday", "Thanksgiving Day", 4, category="EVENT"),
    _offset("Super Saturday", "Christmas Eve", 0, category="EVENT"),   # resolved to the Saturday before
    _fixed("Boxing Day", 12, 26, category="EVENT", regions=("R04",)),
)

#: weeks around these holidays are excluded from promo baselines (analytics/promo_effectiveness.py)
BASELINE_EXCLUSION_HOLIDAYS = ("Thanksgiving Day", "Black Friday", "Christmas Eve", "Christmas Day")

#: Black Friday .. 31 December is the peak trading season
PEAK_SEASON_START_HOLIDAY = "Black Friday"

MIN_YEAR = 1990
MAX_YEAR = 2100


def _as_date(value):
    if isinstance(value, datetime.datetime):
        return value.date()
    if isinstance(value, datetime.date):
        return value
    text = str(value).strip()[:10]
    try:
        return datetime.datetime.strptime(text, "%Y-%m-%d").date()
    except ValueError:
        return datetime.datetime.strptime(text.replace("-", "")[:8], "%Y%m%d").date()


def _check_year(year):
    year = int(year)
    if year < MIN_YEAR or year > MAX_YEAR:
        raise ValueError("holiday calendar supports %d..%d, got %d" % (MIN_YEAR, MAX_YEAR, year))
    return year


def nth_weekday(year, month, weekday, nth):
    """Date of the ``nth`` ``weekday`` (0=Monday) of ``month``; ``nth=-1`` is the last one."""
    if nth == 0:
        raise ValueError("nth must be 1..5 or -1")
    if nth > 0:
        first = datetime.date(year, month, 1)
        offset = (weekday - first.weekday()) % 7
        result = first + datetime.timedelta(days=offset + 7 * (nth - 1))
        if result.month != month:
            raise ValueError("month %d/%d has no %d. weekday %d" % (year, month, nth, weekday))
        return result
    if month == 12:
        last = datetime.date(year, 12, 31)
    else:
        last = datetime.date(year, month + 1, 1) - datetime.timedelta(days=1)
    return last - datetime.timedelta(days=(last.weekday() - weekday) % 7)


def resolve_rule(rule, year, resolved=None):
    """Date of ``rule`` in ``year``; ``resolved`` maps already resolved names (for OFFSET rules)."""
    if rule.rule_type == "FIXED":
        return datetime.date(year, rule.month, rule.day)
    if rule.rule_type == "NTH_WEEKDAY":
        return nth_weekday(year, rule.month, rule.weekday, rule.nth)
    if rule.rule_type == "OFFSET":
        lookup = dict(resolved or {})
        if rule.anchor not in lookup:
            anchor_rule = _rule_by_name(rule.anchor)
            lookup[rule.anchor] = resolve_rule(anchor_rule, year, lookup)
        anchor_date = lookup[rule.anchor]
        if rule.name == "Super Saturday":
            # last Saturday strictly before Christmas Eve
            return anchor_date - datetime.timedelta(days=(anchor_date.weekday() - SATURDAY) % 7 or 7)
        return anchor_date + datetime.timedelta(days=rule.offset_days)
    raise ValueError("unknown holiday rule type %r for %s" % (rule.rule_type, rule.name))


def _rule_by_name(name):
    for rule in HOLIDAY_RULES + RETAIL_EVENT_RULES:
        if rule.name == name:
            return rule
    raise KeyError("no holiday rule named %r" % name)


def observed_date(d):
    """Weekday a fixed-date holiday is observed on: Saturday -> Friday, Sunday -> Monday."""
    d = _as_date(d)
    if d.weekday() == SATURDAY:
        return d - datetime.timedelta(days=1)
    if d.weekday() == SUNDAY:
        return d + datetime.timedelta(days=1)
    return d


@functools.lru_cache(maxsize=256)
def _holidays_cached(year, observed):
    resolved = collections.OrderedDict()
    for rule in HOLIDAY_RULES:
        actual = resolve_rule(rule, year, resolved)
        resolved[rule.name] = actual
    result = {}
    for name, actual in resolved.items():
        rule = _rule_by_name(name)
        day = observed_date(actual) if observed and rule.rule_type == "FIXED" else actual
        if day in result:
            LOG.debug("Holiday collision on %s: %s / %s", day, result[day], name)
            continue
        result[day] = name
    return tuple(sorted(result.items()))


def holidays_for_year(year, observed=False):
    """``{date: holiday_name}`` of the company holidays in calendar ``year``.

    The returned dict is a fresh copy; callers may modify it.
    """
    return dict(_holidays_cached(_check_year(year), bool(observed)))


def is_holiday(d):
    d = _as_date(d)
    return d in holidays_for_year(d.year)


def holiday_name(d):
    """Holiday name of ``d`` or ``None``."""
    d = _as_date(d)
    return holidays_for_year(d.year).get(d)


def is_store_closed(d):
    """Stores close on Thanksgiving and Christmas Day (the online DC keeps shipping)."""
    name = holiday_name(d)
    return bool(name) and _rule_by_name(name).store_closed


def holidays_between(start, end):
    """``[(date, name)]`` of the holidays from ``start`` to ``end`` inclusive, in date order."""
    start, end = _as_date(start), _as_date(end)
    if end < start:
        return []
    found = []
    for year in range(start.year, end.year + 1):
        for day, name in sorted(holidays_for_year(year).items()):
            if start <= day <= end:
                found.append((day, name))
    return found


def retail_events_for_year(year, region_cd=None):
    """``{date: event_name}`` of the trading events of ``year`` (optionally for one region)."""
    year = _check_year(year)
    resolved = dict((name, day) for day, name in holidays_for_year(year).items())
    events = {}
    for rule in RETAIL_EVENT_RULES:
        if rule.regions and region_cd is not None and region_cd not in rule.regions:
            continue
        if rule.regions and region_cd is None:
            continue
        day = resolve_rule(rule, year, resolved)
        events.setdefault(day, rule.name)
    return events


def event_name(d, region_cd=None):
    """Holiday name, else the trading event name, else ``None``."""
    d = _as_date(d)
    return holiday_name(d) or retail_events_for_year(d.year, region_cd).get(d)


def next_holiday(d, max_days=400):
    """``(date, name)`` of the first holiday on or after ``d``."""
    d = _as_date(d)
    for day, name in holidays_between(d, d + datetime.timedelta(days=max_days)):
        return day, name
    return None


def days_to_next_holiday(d, max_days=400):
    upcoming = next_holiday(d, max_days)
    if upcoming is None:
        return None
    return (upcoming[0] - _as_date(d)).days


def week_start_sunday(d):
    d = _as_date(d)
    return d - datetime.timedelta(days=(d.weekday() + 1) % 7)


def holiday_week_starts(start, end, include_events=False, region_cd=None):
    """Sundays starting a week (Sunday..Saturday) that contains a holiday, between the dates.

    ``include_events`` also flags weeks with a trading event (Cyber Monday ...).
    """
    start, end = _as_date(start), _as_date(end)
    weeks = set()
    for day, _ in holidays_between(start - datetime.timedelta(days=6), end + datetime.timedelta(days=6)):
        weeks.add(week_start_sunday(day))
    if include_events:
        for year in range(start.year, end.year + 1):
            for day in retail_events_for_year(year, region_cd):
                weeks.add(week_start_sunday(day))
    first_week = week_start_sunday(start)
    return sorted(w for w in weeks if first_week <= w <= end)


def is_holiday_week(week_start):
    """True when the Sunday..Saturday week starting ``week_start`` contains a holiday."""
    start = week_start_sunday(week_start)
    return bool(holidays_between(start, start + datetime.timedelta(days=6)))


def is_peak_season(d):
    """Black Friday through 31 December."""
    d = _as_date(d)
    peak_start = dict((name, day) for day, name in holidays_for_year(d.year).items())[PEAK_SEASON_START_HOLIDAY]
    return peak_start <= d <= datetime.date(d.year, 12, 31)


def baseline_exclusion_dates(start, end, buffer_days=3):
    """Dates to drop from promo baselines: the big holidays plus ``buffer_days`` either side."""
    excluded = set()
    for day, name in holidays_between(_as_date(start) - datetime.timedelta(days=buffer_days),
                                      _as_date(end) + datetime.timedelta(days=buffer_days)):
        if name not in BASELINE_EXCLUSION_HOLIDAYS:
            continue
        for offset in range(-buffer_days, buffer_days + 1):
            candidate = day + datetime.timedelta(days=offset)
            if _as_date(start) <= candidate <= _as_date(end):
                excluded.add(candidate)
    return sorted(excluded)


def calendar_rows(start, end, region_cd=None):
    """One dict per date with holiday/event attributes (small reference frames for Spark joins)."""
    start, end = _as_date(start), _as_date(end)
    rows = []
    day = start
    while day <= end:
        name = holiday_name(day)
        rows.append({
            "calendar_date": day,
            "holiday_name": name,
            "is_holiday": name is not None,
            "event_name": retail_events_for_year(day.year, region_cd).get(day),
            "is_store_closed": is_store_closed(day),
            "is_peak_season": is_peak_season(day),
            "week_start_date": week_start_sunday(day),
        })
        day += datetime.timedelta(days=1)
    return rows
