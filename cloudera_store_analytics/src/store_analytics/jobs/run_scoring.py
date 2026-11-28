#!/usr/bin/env python
"""
Batch scoring driver: customer and demand models over the feature tables.

wf_features_scoring_daily runs it after the feature actions::

    spark2-submit ... run_scoring.py --env prod --run-date 2024-01-15 --step churn,propensity,publish_scores
    spark2-submit ... run_scoring.py --env prod --run-date 2024-01-20 --step demand_forecast,champion_challenger

What the driver adds on top of the step registry

Freshness checks
    Scoring stale features silently is the failure mode the CRM team noticed last
    (RDE-1734: two days of churn scores computed from the same RFM snapshot).  Before a
    step runs, the newest partition of each of its inputs (``SCORING_INPUTS``) is compared
    with the run date; ``sla.freshness.<table>.max_lag_days`` overrides the built-in lag.
    When an input is stale the driver polls for up to ``--param freshness_wait_minutes``
    (default ``scoring.freshness_wait_minutes``) before giving up on that step.  Stale
    inputs FAIL the step unless ``--param allow_stale=true`` (then a warning).

Retries
    Model scoring hits transient executor losses on the shared queue (pandas UDF workers
    killed for memory); a failed step is retried ``scoring.max_attempts`` times with an
    exponential back-off.  Configuration, model-loading and schema errors are not retried.

Dependencies
    ``publish_scores`` only publishes when the churn and propensity scoring of the run
    succeeded (a partial publish leaves CRM with mixed score dates);
    ``champion_challenger`` needs churn scores of the day.

Legacy MLlib scoring runs only when ``scoring.legacy_mllib_enabled`` is true (it feeds
one remaining campaign tool and needs the MLlib model on HDFS).
"""
import collections
import sys
import time

from store_analytics.common.config_loader import parse_bool
from store_analytics.common.constants import STATUS_FAILED, STATUS_PARTIAL, STATUS_SKIPPED, STATUS_SUCCESS
from store_analytics.common.date_utils import add_days, format_date, parse_date, week_start
from store_analytics.common.exceptions import describe_exception
from store_analytics.common.table_registry import Tables
from store_analytics.jobs.step_registry import GroupRunner, StepOutcome, job_name_for

LAG_DAILY = "daily"
LAG_WEEKLY = "weekly"

# step -> [(table, partition column, lag rule, default max lag in days)]
SCORING_INPUTS = collections.OrderedDict([
    ("churn", [(Tables.FEAT_CUSTOMER_RFM_DAILY, "snapshot_dt", LAG_DAILY, 0),
               (Tables.FEAT_CUSTOMER_BEHAVIOR, "snapshot_dt", LAG_DAILY, 0)]),
    ("propensity", [(Tables.FEAT_CUSTOMER_RFM_DAILY, "snapshot_dt", LAG_DAILY, 0),
                    (Tables.FEAT_CUSTOMER_BEHAVIOR, "snapshot_dt", LAG_DAILY, 0)]),
    ("propensity_legacy", [(Tables.FEAT_CUSTOMER_RFM_DAILY, "snapshot_dt", LAG_DAILY, 1)]),
    ("demand_forecast", [(Tables.FEAT_PRODUCT_DEMAND, "week_start_dt", LAG_WEEKLY, 0)]),
    ("champion_challenger", [(Tables.MART_CUSTOMER_MODEL_SCORES, "score_dt", LAG_DAILY, 0)]),
    ("publish_scores", [(Tables.MART_CUSTOMER_MODEL_SCORES, "score_dt", LAG_DAILY, 0)]),
])
STEP_DEPENDENCIES = {
    "publish_scores": ("churn", "propensity"),
    "champion_challenger": ("churn",),
}
# errors a retry cannot fix
NON_RETRYABLE_ERRORS = ("ConfigError", "ModelLoadError", "SchemaMismatchError", "DataQualityError",
                        "AnalysisException", "ImportError", "cannot load")

FreshnessResult = collections.namedtuple("FreshnessResult", "ok stale checked")
StaleInput = collections.namedtuple("StaleInput", "table partition_column latest required")


def default_latest_partition(spark, table, column):
    from store_analytics.common.partition_utils import latest_partition
    return latest_partition(spark, table, column)


def required_partition(run_date, lag_rule, max_lag_days):
    """Oldest acceptable partition value for an input of ``lag_rule``."""
    run_date = parse_date(run_date)
    if lag_rule == LAG_WEEKLY:
        # weekly features are keyed by week start; the last completed week must be there
        current = week_start(run_date)
        last_complete = current if run_date == add_days(current, 6) else add_days(current, -7)
        return format_date(add_days(last_complete, -7 * int(max_lag_days)))
    return format_date(add_days(run_date, -int(max_lag_days)))


class FreshnessChecker(object):
    """Compare the newest input partitions of a scoring step with the run date."""

    def __init__(self, spark, config, run_date, latest_fn=None, sleep=None, clock=None, logger=None):
        self.spark = spark
        self.config = config
        self.run_date = parse_date(run_date)
        self.latest_fn = latest_fn or default_latest_partition
        self.sleep = sleep or time.sleep
        self.clock = clock or time.time
        self.logger = logger
        self._cache = {}

    def max_lag(self, table, default):
        configured = self.config.get("sla.freshness.%s.max_lag_days" % table) if self.config else None
        # sla.yaml lags are relative to the morning after the business date
        return int(configured) - 1 if configured not in (None, "") and int(configured) > 0 else int(default)

    def latest(self, table, column, refresh=False):
        key = (table, column)
        if refresh or key not in self._cache:
            try:
                self._cache[key] = self.latest_fn(self.spark, table, column)
            except Exception as exc:  # pylint: disable=broad-except
                if self.logger:
                    self.logger.warning("Cannot read partitions of %s: %s", table, describe_exception(exc))
                self._cache[key] = None
        return self._cache[key]

    def check(self, step, refresh=False):
        stale, checked = [], []
        for table, column, lag_rule, default_lag in SCORING_INPUTS.get(step, ()):
            required = required_partition(self.run_date, lag_rule, self.max_lag(table, default_lag))
            latest = self.latest(table, column, refresh=refresh)
            checked.append((table, latest, required))
            if latest is None or str(latest) < required:
                stale.append(StaleInput(table, column, latest, required))
        return FreshnessResult(not stale, stale, checked)

    def wait_until_fresh(self, step, wait_minutes=0, poll_seconds=300):
        result = self.check(step)
        deadline = self.clock() + float(wait_minutes) * 60.0
        while not result.ok and self.clock() < deadline:
            if self.logger:
                self.logger.info("Inputs of %s not fresh yet (%s); polling again in %ss", step,
                                 ", ".join("%s latest=%s need>=%s" % (s.table, s.latest, s.required)
                                           for s in result.stale), poll_seconds)
            self.sleep(poll_seconds)
            result = self.check(step, refresh=True)
        return result


def is_retryable(error):
    text = str(error or "")
    return not any(marker in text for marker in NON_RETRYABLE_ERRORS)


class ScoringRunner(GroupRunner):
    """Score the customer and demand models for one business date."""

    runner_name = "run_scoring"
    group = "scoring"
    description = "Batch scoring driver for the SynthMart churn, propensity and demand models"
    include_heavy_by_default = True

    latest_fn = None
    sleep_fn = None

    @classmethod
    def configure_parser(cls, parser):
        parser.add_argument("--skip-freshness", dest="skip_freshness", action="store_true", default=False,
                            help="do not check input freshness (replays of an old date)")
        return parser

    def __init__(self, *args, **kwargs):
        super(ScoringRunner, self).__init__(*args, **kwargs)
        self.freshness = None

    def select_steps(self):
        steps = super(ScoringRunner, self).select_steps()
        explicit = str(getattr(self.args, "step", "") or "")
        if "propensity_legacy" in steps and "propensity_legacy" not in explicit.split(",") and \
                not self.config.get_bool("scoring.legacy_mllib_enabled", True):
            self.logger.info("scoring.legacy_mllib_enabled is false; propensity_legacy not run")
            steps = [step for step in steps if step != "propensity_legacy"]
        return steps

    # -- settings -------------------------------------------------------------------------
    def _setting(self, name, default, cast):
        value = self.params.get(name)
        if value in (None, ""):
            value = self.config.get("scoring.%s" % name, default)
        return cast(value)

    def max_attempts(self):
        return max(1, self._setting("max_attempts", 2, int))

    def retry_delay(self):
        return self._setting("retry_delay_seconds", 120, int)

    def freshness_wait_minutes(self):
        return self._setting("freshness_wait_minutes", 0, float)

    def freshness_poll_seconds(self):
        return self._setting("freshness_poll_seconds", 300, int)

    def allow_stale(self):
        return parse_bool(self.params.get("allow_stale", "false"))

    def check_freshness(self):
        if getattr(self.args, "skip_freshness", False):
            return False
        return self.config.get_bool("scoring.check_freshness", True)

    # -- execution ------------------------------------------------------------------------
    def blockers(self, step, outcomes):
        by_step = dict((o.step, o) for o in outcomes)
        for dependency in STEP_DEPENDENCIES.get(step, ()):
            outcome = by_step.get(dependency)
            if outcome is None:
                continue  # not part of this invocation: the freshness check covers it
            if outcome.status not in (STATUS_SUCCESS, STATUS_PARTIAL):
                return "dependency %s did not succeed (%s)" % (dependency, outcome.status)
        return None

    def stale_outcome(self, step, result, started):
        detail = "; ".join("%s latest=%s required>=%s" % (s.table, s.latest, s.required) for s in result.stale)
        return StepOutcome(self.group, step, job_name_for(self.group, step), STATUS_FAILED, None,
                           round(time.time() - started, 3), "stale inputs: %s" % detail,
                           {"stale_inputs": [s.table for s in result.stale]}, 0)

    def execute(self, spark, steps):
        self.step_runner = self.new_step_runner(spark)
        if self.sleep_fn is not None:
            self.step_runner._sleep = self.sleep_fn
        self.freshness = FreshnessChecker(spark, self.config, self.run_date, latest_fn=self.latest_fn,
                                          sleep=self.sleep_fn, logger=self.logger)
        outcomes = []
        for step in steps:
            started = time.time()
            reason = self.blockers(step, outcomes)
            if reason:
                self.logger.warning("Skipping %s: %s", step, reason)
                outcomes.append(StepOutcome(self.group, step, job_name_for(self.group, step), STATUS_SKIPPED,
                                            None, 0.0, None, {"skip_reason": reason}, 0))
                continue
            if self.check_freshness() and step in SCORING_INPUTS:
                result = self.freshness.wait_until_fresh(step, self.freshness_wait_minutes(),
                                                         self.freshness_poll_seconds())
                if not result.ok and not self.allow_stale():
                    outcome = self.stale_outcome(step, result, started)
                    self.logger.error("Not scoring %s: %s", step, outcome.error)
                    outcomes.append(outcome)
                    if self.fail_fast:
                        break
                    continue
                if not result.ok:
                    self.logger.warning("Scoring %s on stale inputs (allow_stale=true)", step)
            outcome = self.step_runner.run_step(self.group, step, params=self.step_params(step),
                                                max_attempts=self.max_attempts(),
                                                retry_delay_seconds=self.retry_delay(), retry_on=is_retryable)
            outcomes.append(outcome)
            if outcome.status == STATUS_FAILED and self.fail_fast:
                self.logger.error("Scoring step %s failed after %d attempt(s); stopping", step, outcome.attempts)
                break
        return outcomes

    def step_params(self, step):
        params = {"score_dt": format_date(self.run_date)}
        if step == "champion_challenger" and "model_name" not in self.params:
            params["model_name"] = "churn_gbt"
        if step == "publish_scores":
            params["families"] = self.params.get("families", "churn,propensity")
        return params


def main(argv=None):
    return ScoringRunner.main(argv)


if __name__ == "__main__":
    sys.exit(main())
