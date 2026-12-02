import datetime

DATE_FMT = "%Y-%m-%d"


def today_str():
    return datetime.date.today().strftime(DATE_FMT)


def add_months(period, n):
    # "202507", -2 -> "202505"
    y, m = int(period[:4]), int(period[4:6])
    total = y * 12 + (m - 1) + n
    return "%04d%02d" % (total // 12, total % 12 + 1)


def period_range(start, end):
    # inclusive, oldest first
    out, p = [], start
    while p <= end:
        out.append(p)
        p = add_months(p, 1)
    return out


def to_date(s, fmt=DATE_FMT):
    return datetime.datetime.strptime(s, fmt).date()


def days_between(a, b):
    return (to_date(b) - to_date(a)).days
