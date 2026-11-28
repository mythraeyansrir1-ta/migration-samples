#!/usr/bin/env python
"""
Core build runner: dimensions, facts, sessionization and the price/promo bridge.

wf_stage_core_daily runs it twice, dimensions first and facts second::

    spark2-submit ... run_core_build.py --env prod --run-date 2024-01-15 \\
        --step dim_store,dim_product,dim_customer,dim_supplier,dim_promotion
    spark2-submit ... run_core_build.py --env prod --run-date 2024-01-15 \\
        --step fact_sales,fact_returns,fact_inventory,fact_loyalty_ledger,web_sessions

Ordering and dependencies
    Steps always execute in registry order (dimensions before facts).  A fact whose
    dimension or upstream fact failed in the same invocation is skipped rather than built
    against yesterday's dimension: unknown surrogate keys are much more expensive to
    repair than a late fact.  With ``--param check_upstream=true`` dependencies that are
    not part of the invocation are looked up in synth_audit.job_run_log (they must have
    succeeded for the run date).

Heavy steps
    ``price_promo_bridge`` builds the daily SKU x store price grid (~48M rows per day) and
    is excluded from ``--step all``; name it or pass ``--include-heavy``.  Multi-month
    rebuilds go through run_heavy_backfill.py instead.

Replays
    ``--start-date/--end-date`` repeats the selected steps for every date of the window,
    oldest first (used by scripts/replay_failed_partitions.py after an outage).  Windows
    longer than ``core.max_replay_days`` (31) are refused: use the heavy backfill runner.
"""
import sys

from store_analytics.common.audit import AuditLogger
from store_analytics.common.constants import STATUS_FAILED
from store_analytics.common.date_utils import date_range, format_date, is_week_end
from store_analytics.jobs.step_registry import GroupRunner, job_name_for, unusable_steps

CORE_DIMENSIONS = ("dim_date", "dim_store", "dim_product", "dim_customer", "dim_supplier", "dim_promotion")
CORE_FACTS = ("fact_sales", "fact_returns", "fact_inventory", "fact_loyalty_ledger", "web_sessions",
              "price_promo_bridge")

STEP_DEPENDENCIES = {
    "fact_sales": ("dim_date", "dim_store", "dim_product", "dim_customer", "dim_promotion"),
    "fact_returns": ("fact_sales", "dim_store", "dim_product", "dim_customer"),
    "fact_inventory": ("fact_sales", "dim_store", "dim_product"),
    "fact_loyalty_ledger": ("dim_customer", "dim_store"),
    "web_sessions": ("dim_customer",),
    "price_promo_bridge": ("dim_product", "dim_store", "dim_promotion"),
}
LATE_ARRIVAL_STEPS = ("fact_sales", "fact_returns")
DEFAULT_MAX_REPLAY_DAYS = 31


class CoreBuildRunner(GroupRunner):
    """Build the synth_core dimensions and facts for one business date (or a short replay window)."""

    runner_name = "run_core_build"
    group = "core"
    description = "Build SynthMart core dimensions and facts"

    @classmethod
    def configure_parser(cls, parser):
        parser.add_argument("--include-heavy", dest="include_heavy", action="store_true", default=False,
                            help="include price_promo_bridge in --step all")
        parser.add_argument("--phase", dest="phase", choices=("dims", "facts", "all"), default="all",
                            help="restrict --step all to dimensions or facts")
        return parser

    def __init__(self, *args, **kwargs):
        super(CoreBuildRunner, self).__init__(*args, **kwargs)
        self._audit = None
        self._upstream_cache = {}

    # -- selection ------------------------------------------------------------------------
    def select_steps(self):
        steps = super(CoreBuildRunner, self).select_steps()
        phase = getattr(self.args, "phase", "all") or "all"
        if phase == "dims":
            steps = [step for step in steps if step in CORE_DIMENSIONS]
        elif phase == "facts":
            steps = [step for step in steps if step in CORE_FACTS]
        self.replay_dates()  # validate the window before Spark starts
        return steps

    def replay_dates(self):
        start, end = getattr(self.args, "start_date", None), getattr(self.args, "end_date", None)
        if start is None:
            return [self.run_date]
        dates = date_range(start, end)
        limit = self.config.get_int("core.max_replay_days", DEFAULT_MAX_REPLAY_DAYS)
        if len(dates) > limit:
            raise ValueError("replay window of %d days exceeds core.max_replay_days=%d; use run_heavy_backfill.py"
                             % (len(dates), limit))
        return dates

    def explicitly_requested(self, step):
        return step in [s.strip() for s in str(getattr(self.args, "step", "") or "").split(",")]

    def gate(self, step):
        # the date dimension only changes when the holiday calendar does; refreshed on week ends
        if step == "dim_date" and not self.explicitly_requested(step) and not is_week_end(self.current_date):
            return "dim_date is refreshed on week ends only"
        return None

    # -- dependencies ---------------------------------------------------------------------
    @property
    def audit(self):
        if self._audit is None:
            self._audit = AuditLogger(self.spark, self.config, dry_run=self.dry_run)
        return self._audit

    def upstream_succeeded(self, step):
        """True when ``step``'s job has a successful run for the current date in the audit log."""
        key = (step, self.current_date)
        if key not in self._upstream_cache:
            job_name = job_name_for(self.group, step)
            try:
                last = self.audit.last_successful_run(job_name)
            except Exception as exc:  # pylint: disable=broad-except
                self.logger.warning("Audit lookup for %s failed (%s); assuming it ran", job_name, exc)
                last = {"run_date": format_date(self.current_date)}
            self._upstream_cache[key] = bool(last and str(last.get("run_date")) >= format_date(self.current_date))
        return self._upstream_cache[key]

    def blockers(self, step, outcomes):
        selected = set(o.step for o in outcomes) | set(self._selected)
        failed = unusable_steps(outcomes)
        for dependency in STEP_DEPENDENCIES.get(step, ()):
            if dependency in failed:
                return "dependency %s failed" % dependency
            if dependency not in selected and self.params.get("check_upstream", "false").lower() == "true":
                if not self.upstream_succeeded(dependency):
                    return "dependency %s has not succeeded for %s" % (dependency, self.current_date)
        return None

    def step_params(self, step):
        params = {}
        if step in LATE_ARRIVAL_STEPS:
            window = self.params.get("late_window_days") or self.config.get("business.late_arrival_window_days", 7)
            params["late_window_days"] = str(window)
        if step == "web_sessions":
            params.setdefault("session_timeout_minutes",
                              str(self.config.get("business.session_timeout_minutes", 30)))
        # a replay rebuilds one day at a time; the job must not widen the window again
        if getattr(self.args, "start_date", None) is not None:
            params["start_date"] = format_date(self.current_date)
            params["end_date"] = format_date(self.current_date)
            params["replay"] = "true"
        return params

    # -- execution ------------------------------------------------------------------------
    def execute(self, spark, steps):
        self.spark = spark
        self._selected = list(steps)
        outcomes = []
        for current in self.replay_dates():
            self.current_date = current
            self.run_date = current
            if len(outcomes) or getattr(self.args, "start_date", None) is not None:
                self.logger.info("Core build for %s: %s", format_date(current), ", ".join(steps))
            day = super(CoreBuildRunner, self).execute(spark, steps)
            outcomes.extend(day)
            if self.fail_fast and any(o.status == STATUS_FAILED for o in day):
                self.logger.error("Core build failed for %s; later dates of the window are not built",
                                  format_date(current))
                break
        return outcomes

    def run(self):
        self.current_date = self.run_date
        self._selected = []
        self.spark = None
        return super(CoreBuildRunner, self).run()


def main(argv=None):
    return CoreBuildRunner.main(argv)


if __name__ == "__main__":
    sys.exit(main())
