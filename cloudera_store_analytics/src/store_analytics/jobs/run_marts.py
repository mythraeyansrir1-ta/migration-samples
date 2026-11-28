#!/usr/bin/env python
"""
Mart runner: Spark mart builders and ad-hoc runs of the mart SQL files.

wf_marts_reporting_daily runs the HQL marts in hive2 actions and the Spark builders here::

    spark2-submit ... run_marts.py --env prod --run-date 2024-01-15 \\
        --step customer_360,inventory_health,promo_effectiveness,market_basket,exec_kpi

Finance re-runs a period and engineers replay a mart without Oozie with ``--sql``::

    run_marts.py --env prod --run-date 2024-02-03 --sql marts/mart_margin_summary.hql
    run_marts.py --env prod --run-date 2024-01-15 --sql marts/mart_daily_store_sales.hql --engine beeline

The hivevars of the known files are derived from the run date (``sql_hivevars``) and can
be overridden with ``--param name=value``.  ``--engine spark`` (default) executes the file
through SqlRunner inside an audited job; files that need the Hive UDF jar or Hive-only
syntax default to ``--engine beeline``.

Steps with a slower cadence (``MART_CADENCE``) are left out of ``--step all`` on days they
are not due; ``store_clustering`` (model training) only runs when named.
"""
import collections
import os
import sys
import time

from store_analytics.common.config_loader import parse_bool
from store_analytics.common.constants import STATUS_FAILED, STATUS_SUCCESS
from store_analytics.common.date_utils import fiscal_period_id, fiscal_period_info, format_date, is_fiscal_period_end, \
    is_month_end, is_week_end, week_start
from store_analytics.common.exceptions import ConfigError, describe_exception
from store_analytics.common.job_base import SparkJob
from store_analytics.common.sql_runner import SqlRunner, resolve_sql_path
from store_analytics.jobs.step_registry import GroupRunner, StepOutcome, StepRunner

MART_CADENCE = {
    "market_basket": "period_end",
    "margin_analysis": "period_end",
    "cohort_analysis": "month_end",
    "return_rate_analysis": "weekly",
}
ON_DEMAND_STEPS = ("store_clustering",)
# files that need ADD JAR / temporary functions or Hive-only statements
BEELINE_ONLY_SQL = (
    "marts/mart_promo_effectiveness.hql",
    "marts/heavy_basket_affinity_history.hql",
    "marts/heavy_price_elasticity_backfill.hql",
)
# query-only files: run_marts prints their result instead of writing
QUERY_ONLY_SQL = (
    "marts/mart_exec_kpi_dashboard.hql",
    "marts/mart_demand_forecast_accuracy.hql",
)


def normalize_sql_path(relative_path):
    rel = str(relative_path).replace("\\", "/").strip()
    return rel[4:] if rel.startswith("sql/") else rel


def sql_hivevars(relative_path, run_date, config=None, start_date=None, end_date=None, overrides=None):
    """hivevars of a mart SQL file for ``run_date`` (see the header of each file)."""
    rel = normalize_sql_path(relative_path)
    name = os.path.basename(rel)
    day = format_date(run_date)
    period = fiscal_period_info(run_date)
    get = (lambda key, default: config.get(key, default)) if config is not None else (lambda key, default: default)
    hivevars = collections.OrderedDict()
    if name in ("mart_daily_store_sales.hql", "impala_daily_flash_sales.sql", "impala_inventory_exceptions.sql"):
        hivevars["run_dt"] = day
    elif name == "mart_weekly_category_performance.hql":
        hivevars["week_start_dt"] = format_date(week_start(run_date))
    elif name == "mart_margin_summary.hql":
        hivevars["fiscal_period_id"] = fiscal_period_id(run_date)
        hivevars["period_start_dt"] = format_date(period.period_start)
        hivevars["period_end_dt"] = format_date(period.period_end)
    elif name == "mart_customer_360.hql":
        hivevars["snapshot_dt"] = day
    elif name in ("mart_exec_kpi_dashboard.hql", "mart_demand_forecast_accuracy.hql"):
        hivevars["report_dt"] = day
    elif name == "mart_market_basket_recommendations.hql":
        hivevars["period_id"] = fiscal_period_id(run_date)
        hivevars["min_lift"] = str(get("marts.market_basket.min_lift", 1.2))
        hivevars["top_n"] = str(get("marts.market_basket.top_n", 10))
    elif name == "mart_promo_effectiveness.hql":
        hivevars["run_dt"] = day
        hivevars["history_mode"] = "false"
        hivevars["start_dt"] = format_date(start_date or run_date)
        hivevars["end_dt"] = format_date(end_date or run_date)
    elif name.startswith("heavy_"):
        if start_date is None or end_date is None:
            raise ConfigError("%s needs --start-date and --end-date" % rel)
        hivevars["start_dt"] = format_date(start_date)
        hivevars["end_dt"] = format_date(end_date)
    else:
        hivevars["run_dt"] = day
    hivevars.update(overrides or {})
    return hivevars


class MartSqlFileJob(SparkJob):
    """Runs one mart SQL file through SqlRunner with audit and dry-run support."""

    job_name = "mart_sql_file"
    pipeline = "daily_sales"
    sql_file = None
    hivevars = None
    spark_profile = "large"

    def execute(self):
        if not self.sql_file:
            raise ConfigError("MartSqlFileJob needs a sql_file")
        result = self.sql.run_file(self.sql_file, self.default_sql_params(self.hivevars))
        metrics = {"sql_file": self.sql_file, "statements": len(self.sql.executed_statements())}
        if self.sql_file in QUERY_ONLY_SQL and result is not None and not self.dry_run:
            rows = result.collect()
            metrics["rows"] = len(rows)
            for row in rows[:200]:
                sys.stdout.write("\t".join("" if v is None else str(v) for v in row) + "\n")
        return metrics


def make_sql_file_job(relative_path, hivevars):
    rel = normalize_sql_path(relative_path)
    stem = os.path.splitext(os.path.basename(rel))[0]
    job_name = stem if stem.startswith("mart_") else "mart_sql_%s" % stem
    return type("MartSqlFile_%s" % stem, (MartSqlFileJob,),
                {"job_name": job_name, "sql_file": rel, "hivevars": dict(hivevars)})


class MartsRunner(GroupRunner):
    """Build the Spark-maintained marts, or run one mart SQL file (``--sql``)."""

    runner_name = "run_marts"
    group = "marts"
    description = "Build SynthMart marts (Spark builders or a mart SQL file)"
    include_heavy_by_default = True

    @classmethod
    def configure_parser(cls, parser):
        parser.add_argument("--sql", dest="sql_file", default=None,
                            help="mart SQL file relative to sql/, e.g. marts/mart_margin_summary.hql")
        parser.add_argument("--engine", dest="engine", choices=("spark", "beeline"), default=None,
                            help="engine for --sql (default spark; beeline for UDF/Hive-only files)")
        return parser

    def sql_mode(self):
        return bool(getattr(self.args, "sql_file", None))

    def explicit(self):
        return [s.strip() for s in str(getattr(self.args, "step", "") or "").split(",") if s.strip()]

    def select_steps(self):
        if self.sql_mode():
            if getattr(self.args, "step", None):
                raise ValueError("--sql and --step are mutually exclusive")
            rel = normalize_sql_path(self.args.sql_file)
            if not os.path.isfile(resolve_sql_path(rel, self.config.get("paths.sql_root"))):
                raise ConfigError("SQL file not found: %s" % rel)
            return [rel]
        steps = super(MartsRunner, self).select_steps()
        explicit = self.explicit()
        return [step for step in steps if step not in ON_DEMAND_STEPS or step in explicit]

    def gate(self, step):
        cadence = MART_CADENCE.get(step)
        if cadence is None or step in self.explicit() or parse_bool(self.params.get("force", "false")):
            return None
        due = {"weekly": is_week_end, "month_end": is_month_end, "period_end": is_fiscal_period_end}[cadence]
        if due(self.run_date):
            return None
        return "%s mart, not due on %s" % (cadence.replace("_", "-"), format_date(self.run_date))

    # -- --sql mode -----------------------------------------------------------------------
    def engine(self, rel):
        requested = getattr(self.args, "engine", None)
        if requested:
            if requested == "spark" and rel in BEELINE_ONLY_SQL:
                self.logger.warning("%s uses Hive-only features; running it on Spark may fail", rel)
            return requested
        return "beeline" if rel in BEELINE_ONLY_SQL else "spark"

    def hivevars(self, rel):
        overrides = dict((k, v) for k, v in self.params.items() if k not in ("fail_fast", "start_date", "end_date"))
        return sql_hivevars(rel, self.run_date, self.config, getattr(self.args, "start_date", None),
                            getattr(self.args, "end_date", None), overrides)

    def needs_spark(self, steps):
        if self.sql_mode():
            return self.engine(steps[0]) == "spark"
        return super(MartsRunner, self).needs_spark(steps)

    def spark_profile(self, steps):
        if self.sql_mode():
            return getattr(self.args, "spark_profile", None) or "large"
        return super(MartsRunner, self).spark_profile(steps)

    def run_sql_beeline(self, rel, hivevars):
        from store_analytics.common import hive_utils
        started = time.time()
        merged = SqlRunner(None, self.config).default_params()
        merged.update(hivevars)
        status, error = STATUS_SUCCESS, None
        try:
            hive_utils.run_beeline(sql_file=resolve_sql_path(rel, self.config.get("paths.sql_root")),
                                   hivevars=merged, config=self.config, dry_run=self.dry_run)
        except Exception as exc:  # pylint: disable=broad-except
            status, error = STATUS_FAILED, describe_exception(exc)
            self.logger.error("beeline run of %s failed: %s", rel, error)
        return StepOutcome(self.group, rel, os.path.splitext(os.path.basename(rel))[0], status, None,
                           round(time.time() - started, 3), error, {"engine": "beeline", "hivevars": merged}, 1)

    def execute(self, spark, steps):
        if not self.sql_mode():
            return super(MartsRunner, self).execute(spark, steps)
        rel = steps[0]
        hivevars = self.hivevars(rel)
        engine = self.engine(rel)
        self.logger.info("Running %s with %s, hivevars %s", rel, engine, dict(hivevars))
        if engine == "beeline":
            return [self.run_sql_beeline(rel, hivevars)]
        job_cls = make_sql_file_job(rel, hivevars)
        runner = StepRunner(spark, self.config, self.run_date, dry_run=self.dry_run, params={},
                            class_loader=lambda group, step: job_cls)
        outcome = runner.run_step(self.group, "sql_file")
        return [outcome._replace(step=rel, job_name=job_cls.job_name)]


def main(argv=None):
    return MartsRunner.main(argv)


if __name__ == "__main__":
    sys.exit(main())
