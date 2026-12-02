import datetime
import calendar


class _LoadDateLog:
    # plain python helper, nothing to do with Spark: remembers the dates a run touched
    def __init__(self):
        self._dates = []

    def add(self, d):
        self._dates.append(str(d))

    def collect(self):
        return sorted(set(self._dates))


def last_day_prev_month(date=None):
    d = datetime.datetime.strptime(date, "%Y-%m-%d").date() if date else datetime.date.today()
    return (d.replace(day=1) - datetime.timedelta(days=1)).strftime("%Y-%m-%d")


def first_day_of_month(date):
    return datetime.datetime.strptime(date, "%Y-%m-%d").date().replace(day=1).strftime("%Y-%m-%d")


def month_end(date):
    d = datetime.datetime.strptime(date, "%Y-%m-%d").date()
    return d.replace(day=calendar.monthrange(d.year, d.month)[1]).strftime("%Y-%m-%d")


def data_load_date(spark, table, col="load_date"):
    return spark.sql(f"select max({col}) from {table}").collect()[0][0]


if __name__ == "__main__":
    log = _LoadDateLog()
    log.add(last_day_prev_month("2025-01-01"))
    print(log.collect())
