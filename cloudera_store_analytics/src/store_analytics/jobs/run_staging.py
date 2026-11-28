#!/usr/bin/env python
"""
Staging runner: synth_raw -> synth_stage.

wf_stage_core_daily forks two spark actions of this runner (sales/digital and
customer/merchandising steps)::

    spark2-submit ... run_staging.py --env prod --run-date 2024-01-15 \\
        --step pos_transactions,pos_line_items,ecom_orders,clickstream,returns

Three feeds still have a Hive implementation next to the Spark one (sql/staging/*_load.hql).
``--legacy-hive`` (or ``--param use_legacy_hive_staging=true``) runs those steps through
beeline instead of Spark: the disaster-recovery path when the Spark staging jobs cannot run,
and the R04 returns path behind the ``useLegacyHiveStaging`` workflow switch.  The other
steps of the same invocation still run on Spark.

``pos_line_items`` waits for ``pos_transactions`` (the line staging joins the staged headers
for business_dt) and is skipped when the header step failed.
"""
import collections
import sys
import time

from store_analytics.common.config_loader import parse_bool
from store_analytics.common.constants import STATUS_FAILED, STATUS_SUCCESS
from store_analytics.common.date_utils import compact
from store_analytics.common.exceptions import describe_exception
from store_analytics.common.sql_runner import SqlRunner, resolve_sql_path
from store_analytics.jobs.step_registry import GroupRunner, StepOutcome, job_name_for, skipped_outcome, unusable_steps

# step -> (legacy SQL file, reject sub-directory used by that file)
LEGACY_SQL = collections.OrderedDict([
    ("pos_transactions", ("staging/stg_pos_transactions_load.hql", "hive_dr")),
    ("pos_line_items", ("staging/stg_pos_line_items_load.hql", "hive_dr")),
    ("returns", ("staging/stg_returns_load.hql", "hive_legacy")),
])
STEP_DEPENDENCIES = {
    "pos_line_items": ("pos_transactions",),
}
# feed whose landing/reject directories a staging step uses
STEP_FEED = {
    "customer_cdc": "customer_master",
    "product": "product_catalog",
}


class StagingRunner(GroupRunner):
    """Stage one business date of the raw feeds."""

    runner_name = "run_staging"
    group = "staging"
    description = "Stage SynthMart raw feeds into synth_stage"

    @classmethod
    def configure_parser(cls, parser):
        parser.add_argument("--legacy-hive", dest="legacy_hive", action="store_true", default=False,
                            help="run %s through beeline (legacy Hive SQL)" % ", ".join(LEGACY_SQL))
        parser.add_argument("--ingest-date", dest="ingest_date", default=None,
                            help="raw partition to stage when it differs from --run-date (replays)")
        return parser

    def use_legacy_hive(self):
        if getattr(self.args, "legacy_hive", False):
            return True
        value = self.params.get("use_legacy_hive_staging")
        if value is None:
            return self.config.get_bool("staging.use_legacy_hive_staging", False)
        return parse_bool(value)

    def legacy_steps(self, steps):
        return [step for step in steps if step in LEGACY_SQL] if self.use_legacy_hive() else []

    def ingest_date(self):
        value = getattr(self.args, "ingest_date", None) or self.params.get("ingest_dt")
        return str(value) if value else self.run_date.isoformat()

    def late_window_days(self):
        value = self.params.get("late_window_days")
        if value is None:
            value = self.config.get_int("business.late_arrival_window_days", 7)
        return int(value)

    def step_params(self, step):
        params = {"ingest_dt": self.ingest_date(), "late_window_days": str(self.late_window_days())}
        return params

    def blockers(self, step, outcomes):
        failed = unusable_steps(outcomes)
        for dependency in STEP_DEPENDENCIES.get(step, ()):
            if dependency in failed:
                return "dependency %s failed" % dependency
        return None

    def needs_spark(self, steps):
        legacy = set(self.legacy_steps(steps))
        return any(step not in legacy for step in steps)

    def spark_profile(self, steps):
        legacy = set(self.legacy_steps(steps))
        return super(StagingRunner, self).spark_profile([s for s in steps if s not in legacy] or steps)

    # -- legacy Hive path -----------------------------------------------------------------
    def legacy_hivevars(self, step):
        from store_analytics.common.path_registry import HdfsPaths
        sql_file, reject_suffix = LEGACY_SQL[step]
        paths = HdfsPaths(self.config)
        feed = STEP_FEED.get(step, step)
        hivevars = collections.OrderedDict([
            ("business_dt", self.run_date.isoformat()),
            ("ingest_dt", self.ingest_date()),
            ("late_window_days", str(self.late_window_days())),
            ("reject_dir", "%s/%s" % (paths.reject_dir(feed, self.run_date), reject_suffix)),
        ])
        if step == "returns":
            hivevars["scripts_dir"] = paths.qualify(paths.app_path("scripts"))
        # database names and the UDF jar, exactly as SqlRunner would provide them
        hivevars.update(SqlRunner(None, self.config).default_params())
        return sql_file, hivevars

    def run_legacy_step(self, step):
        from store_analytics.common import hive_utils
        started = time.time()
        job_name = job_name_for(self.group, step)
        sql_file, hivevars = self.legacy_hivevars(step)
        local_file = resolve_sql_path(sql_file, self.config.get("paths.sql_root"))
        self.logger.warning("Staging %s through the legacy Hive path: %s (reject_dir=%s)", step, sql_file,
                            hivevars["reject_dir"])
        status, error = STATUS_SUCCESS, None
        try:
            hive_utils.run_beeline(sql_file=local_file, hivevars=hivevars, config=self.config, dry_run=self.dry_run)
        except Exception as exc:  # pylint: disable=broad-except
            status, error = STATUS_FAILED, describe_exception(exc)
            self.logger.error("Legacy Hive staging of %s failed: %s", step, error)
        return StepOutcome(self.group, step, job_name, status, "%s_hive_%s" % (job_name, compact(self.run_date)),
                           round(time.time() - started, 3), error,
                           {"engine": "hive", "sql_file": sql_file, "ingest_dt": hivevars["ingest_dt"]}, 1)

    def execute(self, spark, steps):
        legacy = set(self.legacy_steps(steps))
        if not legacy:
            return super(StagingRunner, self).execute(spark, steps)
        self.step_runner = self.new_step_runner(spark)
        outcomes = []
        for step in steps:
            reason = self.blockers(step, outcomes)
            if reason:
                outcomes.append(skipped_outcome(self.group, step, reason))
                continue
            if step in legacy:
                outcome = self.run_legacy_step(step)
            else:
                outcome = self.step_runner.run_step(self.group, step, params=self.step_params(step))
            outcomes.append(outcome)
            if outcome.status == STATUS_FAILED and self.fail_fast:
                self.logger.error("Stopping after failed step %s (--fail-fast)", step)
                break
        return outcomes


def main(argv=None):
    return StagingRunner.main(argv)


if __name__ == "__main__":
    sys.exit(main())
