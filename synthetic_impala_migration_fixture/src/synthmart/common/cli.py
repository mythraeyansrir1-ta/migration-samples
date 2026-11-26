"""Common command-line arguments for spark-submit entry points."""

import argparse
import datetime as dt

from synthmart.common.date_utils import to_date_str


def _run_date(value):
    try:
        return to_date_str(value)
    except ValueError:
        raise argparse.ArgumentTypeError("run date must be YYYY-MM-DD, got %r" % value)


def build_parser(description=None):
    parser = argparse.ArgumentParser(description=(description or "").strip().splitlines()[0] if description else None)
    parser.add_argument("--run-date", type=_run_date,
                        default=to_date_str(dt.date.today() - dt.timedelta(days=1)),
                        help="business date to process (default: yesterday)")
    parser.add_argument("--env", default="dev", choices=("dev", "test", "prod"))
    parser.add_argument("--batch-id", default=None, help="ingestion batch identifier")
    parser.add_argument("--dry-run", action="store_true",
                        help="build plans and SQL but do not write anything")
    return parser
