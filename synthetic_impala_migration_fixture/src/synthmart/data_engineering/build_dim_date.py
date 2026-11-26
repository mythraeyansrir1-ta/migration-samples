"""Generate the calendar dimension synth_core.dim_date."""

import datetime as dt

from synthmart.common import table_names as tn
from synthmart.common.catalog_columns import column_names
from synthmart.common.date_utils import date_range, is_month_end, month_key, parse_date
from synthmart.common.hive_utils import insert_overwrite
from synthmart.common.job_base import run_job

JOB_NAME = "build_dim_date"
INPUTS = []
OUTPUTS = [tn.CORE_DIM_DATE]

CALENDAR_START = "2015-01-01"
YEARS_AHEAD = 2


def calendar_row(value):
    d = parse_date(value)
    return (int(d.strftime("%Y%m%d")), d, d.year, (d.month - 1) // 3 + 1, d.month, month_key(d),
            d.isoweekday(), d.isoweekday() >= 6, is_month_end(d))


def calendar_rows(start, end):
    return [calendar_row(d) for d in date_range(start, end)]


def calendar_end(run_date):
    d = parse_date(run_date)
    return dt.date(d.year + YEARS_AHEAD, 12, 31)


def transform(spark, start, end):
    return spark.createDataFrame(calendar_rows(start, end), column_names(tn.CORE_DIM_DATE))


def run(spark, run_date, dry_run=False):
    result = transform(spark, CALENDAR_START, calendar_end(run_date)).coalesce(1)
    insert_overwrite(spark, result, tn.CORE_DIM_DATE, dry_run=dry_run)
    return None if dry_run else result.count()


if __name__ == "__main__":
    run_job(JOB_NAME, run, __doc__)
