"""Re-run selected core builders over a date range.

    spark-submit ... backfill_runner.py --start 2024-03-01 --end 2024-03-31 \
        --builders build_fact_transaction,build_snap_account_daily
"""

import importlib

from synthmart.common.cli import build_parser
from synthmart.common.date_utils import date_range, parse_date
from synthmart.common.logging_utils import get_logger
from synthmart.common.spark_session import get_spark, stop_quietly
from synthmart.data_engineering.run_core_build import DEPENDENCIES, PACKAGE, dependency_order

JOB_NAME = "backfill_runner"
INPUTS = []
OUTPUTS = []

LOG = get_logger(__name__)


def plan_backfill(start, end, builders, skip_weekends=False):
    unknown = [b for b in builders if b not in DEPENDENCIES]
    if unknown:
        raise ValueError("unknown builders: %s" % ", ".join(unknown))
    ordered = [b for b in dependency_order() if b in builders]
    days = [d for d in date_range(start, end) if not (skip_weekends and parse_date(d).weekday() >= 5)]
    return [(d, b) for d in days for b in ordered]


def run(spark, run_date, dry_run=False, start=None, end=None, builders=(), skip_weekends=False):
    steps = plan_backfill(start or run_date, end or run_date, list(builders) or dependency_order(),
                          skip_weekends=skip_weekends)
    for day, builder in steps:
        LOG.info("backfill %s %s", day, builder)
        importlib.import_module(PACKAGE + builder).run(spark, day, dry_run=dry_run)
    return len(steps)


def main(argv=None):
    parser = build_parser(__doc__)
    parser.add_argument("--start", required=True)
    parser.add_argument("--end", required=True)
    parser.add_argument("--builders", default="")
    parser.add_argument("--skip-weekends", action="store_true")
    args = parser.parse_args(argv)
    builders = [b for b in args.builders.split(",") if b]
    spark = get_spark(JOB_NAME)
    try:
        return run(spark, args.run_date, args.dry_run, args.start, args.end, builders, args.skip_weekends)
    finally:
        stop_quietly(spark)


if __name__ == "__main__":
    main()
