from datetime import datetime, date, timedelta
def parse_legacy_date(value):
    if value in (None, "", "00000000"): return None
    for fmt in ("%Y%m%d", "%Y-%m-%d", "%m/%d/%Y"):
        try: return datetime.strptime(str(value), fmt).date()
        except ValueError: continue
    raise ValueError("unsupported date: %s" % value)
def month_end(day):
    nxt = (day.replace(day=28) + timedelta(days=4)).replace(day=1)
    return nxt - timedelta(days=1)
def days_between(start, end):
    return (end-start).days if start and end else None
