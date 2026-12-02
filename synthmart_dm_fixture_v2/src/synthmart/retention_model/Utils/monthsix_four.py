import datetime
import calendar



def _month_end(d):
    return datetime.date(d.year, d.month, calendar.monthrange(d.year, d.month)[1])


def _add_months(d, n):
    # first-of-month arithmetic only (d is always day 1 here)
    m = d.month - 1 + n
    return datetime.date(d.year + m // 12, m % 12 + 1, 1)


def monthsix_four(date, prefix):
    """Last 6 month-end dates before the run month plus 4 forward month-ends (run month first).

    Args:
        date (str): run date yyyy-mm-dd
        prefix (str): e.g. "rev_"

    Returns:
        dict: {month_end: prefix + index}, sorted ascending, rev_1 = oldest, rev_6 = most recent complete month,
              rev_7..rev_10 = forward months (training label only)
    """
    run = datetime.datetime.strptime(str(date)[:10], "%Y-%m-%d").date()
    first = run.replace(day=1)
    dates = []
    for i in range(1, 7):
        dates.append(_month_end(_add_months(first, -i)).strftime("%Y-%m-%d"))
    for i in range(0, 4):
        dates.append(_month_end(_add_months(first, i)).strftime("%Y-%m-%d"))
    dates.sort()
    months_back = {}
    counter = 1
    for d in dates:
        months_back[d] = prefix + str(counter)
        counter += 1
    return months_back


def monthsix(date, flag):
    """12 boundaries for the last 6 complete months: first day / last day of each month, ascending.

    index 0 = first day of the oldest month, 1 = its last day, ... 10 = first day of the most recent complete
    month, 11 = its last day. Callers use tw_mon = list(monthsix(var, "none").keys()).

    Args:
        date (str): run date yyyy-mm-dd
        flag (str): value stored against every boundary ("none" everywhere in this repo)

    Returns:
        dict
    """
    run = datetime.datetime.strptime(str(date)[:10], "%Y-%m-%d").date()
    first = run.replace(day=1)
    tw = []
    for i in range(1, 7):
        prev_end = _add_months(first, -(i - 1)) - datetime.timedelta(days=1)
        tw.append(prev_end.strftime("%Y-%m-%d"))
        tw.append(prev_end.replace(day=1).strftime("%Y-%m-%d"))

    tw.sort()
    result = {}
    for d in tw:
        result[d] = flag
    return result


if __name__ == "__main__":
    print(monthsix_four("2023-05-31", "rev_"))
    print(list(monthsix("2023-05-31", "none").keys()))
