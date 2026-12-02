import datetime
import calendar


def to_period(run_date):
    # "2025-07-27" -> "202507"
    return run_date.replace("-", "")[:6]


def prior_period(period, n=1):
    y, m = int(period[:4]), int(period[4:6])
    for _ in range(n):
        m -= 1
        if m == 0:
            y -= 1
            m = 12
    return "%04d%02d" % (y, m)


def periods_back(period, n):
    # newest first, includes the given period
    return [prior_period(period, i) for i in range(n)]


def month_end(period):
    y, m = int(period[:4]), int(period[4:6])
    last = calendar.monthrange(y, m)[1]
    return datetime.date(y, m, last).strftime("%Y-%m-%d")


def last_sunday(period):
    # month-end run dates are the last Sunday of the month
    d = datetime.datetime.strptime(month_end(period), "%Y-%m-%d").date()
    while d.weekday() != 6:
        d -= datetime.timedelta(days=1)
    return d.strftime("%Y-%m-%d")


def run_dates_for(periods):
    return [last_sunday(p) for p in periods]


def is_valid_run_date(s):
    try:
        datetime.datetime.strptime(s, "%Y-%m-%d")
        return True
    except (TypeError, ValueError):
        return False
