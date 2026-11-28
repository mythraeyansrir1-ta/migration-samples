#!/usr/bin/env python
"""
Feature runner: synth_core -> synth_features.

wf_features_scoring_daily calls it once for the daily customer features and, behind the
calendar decisions, for the weekly and period-end features::

    spark2-submit ... run_features.py --env prod --run-date 2024-01-15 --step customer_rfm,customer_behavior
    spark2-submit ... run_features.py --env prod --run-date 2024-01-20 --step product_demand
    spark2-submit ... run_features.py --env prod --run-date 2024-02-03 --step store_performance,basket_affinity

Cadence
    Each feature table has a cadence (``FEATURE_CADENCE``).  ``--step all`` only runs the
    features that are due for the run date; a feature named explicitly that is not due is
    still skipped unless ``--param force=true`` (the jobs apply the same rule themselves,
    the runner just avoids loading them).  ``--ignore-cadence`` disables the runner-side
    check for operators replaying a specific week.

Dependencies
    ``customer_behavior`` reuses the RFM snapshot of the day, ``basket_affinity`` and
    ``price_elasticity`` read the store clusters written by ``store_performance``; a failed
    upstream feature skips its dependants.

The rolling (13-period / 52-week) mode of basket_affinity and price_elasticity runs here;
their multi-year backfills belong to run_heavy_backfill.py.
"""
import collections
import sys

from store_analytics.common.config_loader import parse_bool
from store_analytics.common.constants import STATUS_FAILED
from store_analytics.common.date_utils import fiscal_period_id, format_date, is_fiscal_period_end, is_month_end, \
    is_week_end, week_start
from store_analytics.jobs.step_registry import GroupRunner, unusable_steps

CADENCE_DAILY = "daily"
CADENCE_WEEKLY = "weekly"
CADENCE_PERIOD_END = "period_end"
CADENCE_MONTH_END = "month_end"

FEATURE_CADENCE = collections.OrderedDict([
    ("customer_rfm", CADENCE_DAILY),
    ("customer_behavior", CADENCE_DAILY),
    ("customer_ltv_history", CADENCE_MONTH_END),
    ("product_demand", CADENCE_WEEKLY),
    ("store_performance", CADENCE_PERIOD_END),
    ("basket_affinity", CADENCE_PERIOD_END),
    ("price_elasticity", CADENCE_WEEKLY),
])
STEP_DEPENDENCIES = {
    "customer_behavior": ("customer_rfm",),
    "basket_affinity": ("store_performance",),
    "price_elasticity": ("store_performance",),
}


def cadence_due(cadence, run_date):
    """True when a feature of ``cadence`` is due for business date ``run_date``."""
    if cadence == CADENCE_DAILY:
        return True
    if cadence == CADENCE_WEEKLY:
        return is_week_end(run_date)
    if cadence == CADENCE_PERIOD_END:
        return is_fiscal_period_end(run_date)
    if cadence == CADENCE_MONTH_END:
        return is_month_end(run_date)
    raise ValueError("unknown feature cadence %r" % (cadence,))


def calendar_flags(run_date):
    """Calendar facts the workflows branch on (also printed by ``--print-calendar``)."""
    return collections.OrderedDict([
        ("run_date", format_date(run_date)),
        ("is_week_end", str(is_week_end(run_date)).lower()),
        ("is_month_end", str(is_month_end(run_date)).lower()),
        ("is_period_end", str(is_fiscal_period_end(run_date)).lower()),
        ("week_start_dt", format_date(week_start(run_date))),
        ("fiscal_period_id", fiscal_period_id(run_date)),
    ])


class FeaturesRunner(GroupRunner):
    """Build the feature tables due for one business date."""

    runner_name = "run_features"
    group = "features"
    description = "Build SynthMart feature tables (daily, weekly and period-end cadence)"
    include_heavy_by_default = True

    @classmethod
    def configure_parser(cls, parser):
        parser.add_argument("--ignore-cadence", dest="ignore_cadence", action="store_true", default=False,
                            help="do not skip features that are not due for the run date")
        parser.add_argument("--print-calendar", dest="print_calendar", action="store_true", default=False,
                            help="print the calendar flags of --run-date as key=value lines and exit")
        return parser

    def forced(self):
        return parse_bool(self.params.get("force", "false"))

    def gate(self, step):
        if self.forced() or getattr(self.args, "ignore_cadence", False):
            return None
        cadence = self.config.get("features.cadence.%s" % step) or FEATURE_CADENCE.get(step, CADENCE_DAILY)
        if cadence_due(cadence, self.run_date):
            return None
        return "%s feature, not due on %s" % (cadence.replace("_", "-"), format_date(self.run_date))

    def blockers(self, step, outcomes):
        failed = unusable_steps(outcomes)
        for dependency in STEP_DEPENDENCIES.get(step, ()):
            if dependency in failed:
                return "dependency %s failed" % dependency
        return None

    def step_params(self, step):
        params = {}
        if step == "customer_rfm":
            params["lookback_days"] = str(self.config.get("business.rfm_lookback_days", 365))
        if step in ("store_performance", "basket_affinity"):
            params.setdefault("fiscal_period_id", fiscal_period_id(self.run_date))
        if step in ("basket_affinity", "price_elasticity") and "mode" not in self.params:
            params["mode"] = "rolling"
        return params

    def spark_profile(self, steps):
        # a daily customer run must not grab the heavy queue because store_performance was due
        rolling = [step for step in steps if self.gate(step) is None]
        return super(FeaturesRunner, self).spark_profile(rolling or steps)

    def run(self):
        if getattr(self.args, "print_calendar", False):
            for key, value in calendar_flags(self.run_date).items():
                sys.stdout.write("%s=%s\n" % (key, value))
            return 0
        return super(FeaturesRunner, self).run()


def main(argv=None):
    return FeaturesRunner.main(argv)


if __name__ == "__main__":
    sys.exit(main())
