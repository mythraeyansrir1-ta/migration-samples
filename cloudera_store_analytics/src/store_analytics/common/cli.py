"""
Command-line helpers shared by ``SparkJob.main`` and the ``jobs/run_*.py`` runners.

Every spark2-submit entry point builds its parser with :func:`build_job_arg_parser` so the
Oozie workflows pass the same flags everywhere, e.g.::

    spark2-submit ... /apps/synthmart/python/jobs/run_core_build.py \\
        --env prod --run-date ${runDate} --step dim_store,dim_product --param late_window_days=10

Dates are accepted as ``YYYY-MM-DD`` or ``YYYYMMDD`` (Oozie's coord:formatTime output is
usually the compact form) plus the operator shortcuts ``today`` and ``yesterday``.
Without ``--run-date`` daily jobs process yesterday (UTC).
"""
import argparse
import datetime
import re

from store_analytics.common.constants import VALID_ENVS

LOG_LEVELS = ("DEBUG", "INFO", "WARN", "WARNING", "ERROR")
ALL_STEPS = "all"

_ISO_DATE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_COMPACT_DATE = re.compile(r"^\d{8}$")
_PARAM_KEY = re.compile(r"^[A-Za-z_][A-Za-z0-9_.\-]*$")


class InvalidDateArgument(argparse.ArgumentTypeError, ValueError):
    """Raised for unparseable dates; usable both as an argparse type error and a ValueError."""


def _utc_today():
    return datetime.datetime.now(datetime.timezone.utc).date()


def parse_date(value):
    """Parse ``YYYY-MM-DD`` / ``YYYYMMDD`` (or ``today`` / ``yesterday``) into a ``date``."""
    if isinstance(value, datetime.datetime):
        return value.date()
    if isinstance(value, datetime.date):
        return value
    text = str(value or "").strip()
    lowered = text.lower()
    if lowered == "today":
        return _utc_today()
    if lowered == "yesterday":
        return _utc_today() - datetime.timedelta(days=1)
    if _ISO_DATE.match(text):
        fmt = "%Y-%m-%d"
    elif _COMPACT_DATE.match(text):
        fmt = "%Y%m%d"
    else:
        raise InvalidDateArgument("invalid date %r: expected YYYY-MM-DD or YYYYMMDD" % (value,))
    try:
        return datetime.datetime.strptime(text, fmt).date()
    except ValueError as exc:
        raise InvalidDateArgument("invalid date %r: %s" % (value, exc))


def _upper(value):
    return str(value).strip().upper()


def build_job_arg_parser(description, require_run_date=False):
    """ArgumentParser with the standard job flags (see module docstring)."""
    parser = argparse.ArgumentParser(
        description=description,
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument("--run-date", dest="run_date", type=parse_date, required=require_run_date,
                        default=None, help="business date to process (default: yesterday UTC)")
    parser.add_argument("--env", dest="env", choices=VALID_ENVS, default=None,
                        help="environment; defaults to $SA_ENV or dev")
    parser.add_argument("--config-dir", dest="config_dir", default=None,
                        help="configuration directory; defaults to $SA_CONFIG_DIR or the repo config/")
    parser.add_argument("--dry-run", dest="dry_run", action="store_true", default=False,
                        help="compute and log but do not write tables, files or send anything")
    parser.add_argument("--start-date", dest="start_date", type=parse_date, default=None,
                        help="first business date of a backfill window (inclusive)")
    parser.add_argument("--end-date", dest="end_date", type=parse_date, default=None,
                        help="last business date of a backfill window (inclusive)")
    parser.add_argument("--step", dest="step", default=None,
                        help="comma separated steps, 'all', or 'all,-step' to exclude")
    parser.add_argument("--feed", dest="feed", default=None,
                        help="comma separated feed names or 'all' (ingestion runner)")
    parser.add_argument("--param", dest="param", action="append", default=None, metavar="KEY=VALUE",
                        help="job parameter, repeatable (e.g. --param backfill_gaps=true)")
    parser.add_argument("--spark-profile", dest="spark_profile", default=None,
                        help="spark profile from config/spark/job_profiles.yaml (small|medium|large|heavy)")
    parser.add_argument("--log-level", dest="log_level", type=_upper, choices=LOG_LEVELS, default=None,
                        help="python log level for store_analytics loggers")
    fail_fast = parser.add_mutually_exclusive_group()
    fail_fast.add_argument("--fail-fast", dest="fail_fast", action="store_true",
                           help="stop a multi-step run at the first failed step (default)")
    fail_fast.add_argument("--no-fail-fast", dest="fail_fast", action="store_false",
                           help="run the remaining steps after a failure and report all failures")
    parser.set_defaults(fail_fast=True)
    return parser


def _get(args, name, default=None):
    if isinstance(args, dict):
        return args.get(name, default)
    return getattr(args, name, default)


def resolve_run_date(args, today=None):
    """``--run-date`` if given, otherwise the day before ``today`` (UTC by default)."""
    value = _get(args, "run_date")
    if value:
        return parse_date(value)
    base = parse_date(today) if today is not None else _utc_today()
    return base - datetime.timedelta(days=1)


def parse_params(values):
    """``["a=1", "b = x=y"]`` -> ``{"a": "1", "b": "x=y"}`` (values stay strings, last wins)."""
    params = {}
    for item in values or []:
        if item is None:
            continue
        text = str(item)
        if "=" not in text:
            raise argparse.ArgumentTypeError("invalid --param %r: expected KEY=VALUE" % (text,))
        key, value = text.split("=", 1)
        key = key.strip()
        if not _PARAM_KEY.match(key):
            raise argparse.ArgumentTypeError("invalid --param key %r" % (key,))
        params[key] = value.strip()
    return params


def split_steps(value):
    """``"a, b,,a"`` -> ``["a", "b"]`` (order kept, duplicates and blanks dropped)."""
    if value is None:
        return []
    items = value if isinstance(value, (list, tuple)) else str(value).split(",")
    steps = []
    for item in items:
        step = str(item).strip()
        if step and step not in steps:
            steps.append(step)
    return steps


def expand_steps(value, available, keep_requested_order=False):
    """Resolve ``--step`` against the known steps of a group.

    ``None``/``all`` -> every step; ``all,-price_promo_bridge`` -> every step but one;
    explicit lists are validated and returned in canonical (dependency) order unless
    ``keep_requested_order`` is set.
    """
    available = list(available)
    requested = split_steps(value)
    excluded = [step[1:] for step in requested if step.startswith("-")]
    included = [step for step in requested if not step.startswith("-")]
    unknown = [step for step in included + excluded if step != ALL_STEPS and step not in available]
    if unknown:
        raise ValueError("unknown step(s): %s (valid: %s)" % (", ".join(unknown), ", ".join(available)))
    if not included or ALL_STEPS in included:
        selected = list(available)
    elif keep_requested_order:
        selected = included
    else:
        selected = [step for step in available if step in included]
    return [step for step in selected if step not in excluded]


def validate_date_window(args):
    """Return ``(start, end)``; raises ValueError if only one bound is given or start > end."""
    start, end = _get(args, "start_date"), _get(args, "end_date")
    if start is None and end is None:
        return None, None
    if start is None or end is None:
        raise ValueError("--start-date and --end-date must be given together")
    start, end = parse_date(start), parse_date(end)
    if start > end:
        raise ValueError("--start-date %s is after --end-date %s" % (start, end))
    return start, end


def params_from_args(args):
    """Merge ``--param`` values with the generic flags jobs read through ``SparkJob.param``.

    Explicit ``--param`` entries win over the derived ``feed``/``step``/``start_date``/
    ``end_date``/``fail_fast`` keys.
    """
    params = parse_params(_get(args, "param"))
    derived = {}
    if _get(args, "feed"):
        derived["feed"] = _get(args, "feed")
    if _get(args, "step"):
        derived["step"] = _get(args, "step")
    for name in ("start_date", "end_date"):
        value = _get(args, name)
        if value is not None:
            derived[name] = parse_date(value).isoformat()
    derived["fail_fast"] = "true" if _get(args, "fail_fast", True) else "false"
    for key, value in derived.items():
        params.setdefault(key, value)
    return params


def parse_job_args(argv=None, description="store_analytics job", require_run_date=False, parser=None):
    """Parse ``argv`` and attach ``params`` (dict) and ``steps`` (list); exits on usage errors."""
    parser = parser or build_job_arg_parser(description, require_run_date=require_run_date)
    args = parser.parse_args(argv)
    try:
        validate_date_window(args)
        args.params = params_from_args(args)
    except (ValueError, argparse.ArgumentTypeError) as exc:
        parser.error(str(exc))
    args.steps = split_steps(args.step)
    return args
