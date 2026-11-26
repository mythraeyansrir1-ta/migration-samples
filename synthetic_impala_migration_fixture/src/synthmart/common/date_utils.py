"""Date helpers for partition values. Partitions use ISO strings (YYYY-MM-DD)."""

import calendar
import datetime as dt

ISO = "%Y-%m-%d"


def parse_date(value):
    if isinstance(value, dt.datetime):
        return value.date()
    if isinstance(value, dt.date):
        return value
    return dt.datetime.strptime(str(value), ISO).date()


def to_date_str(value):
    return parse_date(value).strftime(ISO)


def date_range(start, end):
    """Inclusive list of ISO date strings."""
    start, end = parse_date(start), parse_date(end)
    if end < start:
        raise ValueError("end %s before start %s" % (end, start))
    return [to_date_str(start + dt.timedelta(days=i)) for i in range((end - start).days + 1)]


def lookback(value, days):
    return to_date_str(parse_date(value) - dt.timedelta(days=days))


def month_key(value):
    d = parse_date(value)
    return "%04d-%02d" % (d.year, d.month)


def first_day_of_month(value):
    d = parse_date(value)
    return to_date_str(d.replace(day=1))


def last_day_of_month(value):
    d = parse_date(value)
    return to_date_str(d.replace(day=calendar.monthrange(d.year, d.month)[1]))


def is_month_end(value):
    return to_date_str(value) == last_day_of_month(value)


def previous_business_day(value):
    d = parse_date(value) - dt.timedelta(days=1)
    while d.weekday() >= 5:
        d -= dt.timedelta(days=1)
    return to_date_str(d)


def months_between(start, end):
    s, e = parse_date(start), parse_date(end)
    return (e.year - s.year) * 12 + (e.month - s.month)
