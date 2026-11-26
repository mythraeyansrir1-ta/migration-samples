"""Re-run the feature jobs for a historical date range.

    spark-submit src/synthmart/features/feature_backfill.py --run-date 2024-03-31 --start 2024-01-01
"""

import argparse

from synthmart.common.date_utils import date_range
from synthmart.common.logging_utils import get_logger
from synthmart.common.spark_session import get_spark, stop_quietly
from synthmart.features import (application_profile, balance_trend, customer_risk_features,
                                feature_store_writer, interaction_signals, txn_velocity)

LOG = get_logger(__name__)
JOB_NAME = "feature_backfill"

STEPS = [txn_velocity, balance_trend, interaction_signals, application_profile,
         customer_risk_features, feature_store_writer]


def plan_backfill(start, end, step_days=1, month_ends_only=False):
    from synthmart.common.date_utils import is_month_end
    dates = date_range(start, end)[::step_days]
    if month_ends_only:
        dates = [d for d in dates if is_month_end(d)]
    return dates


def backfill(spark, dates, steps=STEPS, dry_run=False):
    done = []
    for day in dates:
        for step in steps:
            LOG.info("backfill %s for %s", step.JOB_NAME, day)
            step.run(spark, day, dry_run=dry_run)
        done.append(day)
    return done


def main(argv=None):
    parser = argparse.ArgumentParser(description="Backfill feature tables")
    parser.add_argument("--start", required=True)
    parser.add_argument("--run-date", required=True, help="last date to backfill")
    parser.add_argument("--step-days", type=int, default=1)
    parser.add_argument("--month-ends-only", action="store_true")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args(argv)
    spark = get_spark(JOB_NAME)
    try:
        backfill(spark, plan_backfill(args.start, args.run_date, args.step_days, args.month_ends_only),
                 dry_run=args.dry_run)
    finally:
        stop_quietly(spark)


if __name__ == "__main__":
    main()
