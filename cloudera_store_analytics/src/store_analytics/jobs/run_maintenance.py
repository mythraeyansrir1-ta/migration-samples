#!/usr/bin/env python
"""
Maintenance runner: compaction, statistics, partition retention, repairs, Impala metadata.

wf_maintenance_monthly calls it through scripts/run_maintenance.sh, one action per call::

    run_maintenance.py --env prod --run-date 2024-02-04 --action compaction --tables synth_core.fact_sales_line
    run_maintenance.py --env prod --run-date 2024-02-04 --action purge_partitions
    run_maintenance.py --env prod --run-date 2024-02-04 --action msck_repair --tables synth_raw.clickstream_events_raw
    run_maintenance.py --env prod --run-date 2024-02-04 --action compute_stats
    run_maintenance.py --env prod --run-date 2024-02-04 --action hive_retention,audit_purge

Actions
    compaction        engineering.compaction_job.CompactionJob (Spark; --param engine=hive for the HQL path)
    compute_stats     Impala COMPUTE [INCREMENTAL] STATS for the tables marked in
                      config/impala/refresh_tables.txt (or --tables)
    purge_partitions  drop metastore partitions past retention (retention.* days per layer) and
                      delete the HDFS directories of external tables, which Hive leaves behind
    msck_repair       register partition directories of raw tables missing from the metastore
    hive_retention    sql/maintenance/drop_expired_partitions.hql through beeline (cutoffs derived
                      from the retention section)
    audit_purge       sql/maintenance/audit_retention_purge.hql through beeline (ACID SLA log)
    impala_refresh    REFRESH / INVALIDATE METADATA from refresh_tables.txt, then
                      sql/maintenance/invalidate_refresh_impala.sql with --var=run_dt

``--dry-run`` lists what would be dropped / refreshed without changing anything.
"""
import collections
import os
import sys
import time

from store_analytics.common.constants import EXIT_FAILURE, EXIT_SUCCESS, STATUS_FAILED, STATUS_SUCCESS
from store_analytics.common.date_utils import add_days, fiscal_period_id, format_date, month_id
from store_analytics.common.exceptions import ConfigError, describe_exception
from store_analytics.common.sql_runner import SqlRunner, resolve_sql_path
from store_analytics.jobs.step_registry import GroupRunner, StepOutcome

SPARK_ACTIONS = ("compaction", "purge_partitions", "msck_repair")
SHELL_ACTIONS = ("compute_stats", "hive_retention", "audit_purge", "impala_refresh")
ACTIONS = SPARK_ACTIONS + SHELL_ACTIONS

# partitioned tables never purged by age: full history needed for backfills, or ACID (audit_purge)
NEVER_PURGE = (
    "synth_stage.stg_price_history",
    "synth_stage.stg_fx_rates",
    "synth_audit.sla_breach_log",
)
DEFAULT_RETENTION = {"raw_days": 400, "stage_days": 120, "core_days": 2555, "audit_days": 730}
AUDIT_INFO_DAYS = 90
SLA_AUTO_CLOSE_DAYS = 30
REFRESH_TABLES_FILE = os.path.join("impala", "refresh_tables.txt")


def retention_cutoffs(run_date, config=None):
    """hivevars of drop_expired_partitions.hql for ``run_date`` (exclusive cutoffs)."""
    get = config.get if config is not None else (lambda key, default=None: default)

    def days(name):
        return int(get("retention.%s" % name, DEFAULT_RETENTION[name]))

    core_cutoff = add_days(run_date, -days("core_days"))
    return collections.OrderedDict([
        ("raw_cutoff_dt", format_date(add_days(run_date, -days("raw_days")))),
        ("stage_cutoff_dt", format_date(add_days(run_date, -days("stage_days")))),
        ("core_cutoff_dt", format_date(core_cutoff)),
        ("snapshot_cutoff_dt", format_date(add_days(run_date, -days("raw_days")))),
        ("period_cutoff_id", fiscal_period_id(core_cutoff)),
        ("month_cutoff", month_id(core_cutoff)),
    ])


def audit_cutoffs(run_date, config=None):
    """hivevars of audit_retention_purge.hql for ``run_date``."""
    get = config.get if config is not None else (lambda key, default=None: default)
    return collections.OrderedDict([
        ("run_dt", format_date(run_date)),
        ("audit_cutoff_dt", format_date(add_days(run_date, -int(get("retention.audit_days", 730))))),
        ("info_cutoff_dt", format_date(add_days(run_date, -int(get("retention.audit_info_days", AUDIT_INFO_DAYS))))),
        ("auto_close_before_dt", format_date(add_days(run_date, -int(get("retention.sla_auto_close_days",
                                                                         SLA_AUTO_CLOSE_DAYS))))),
    ])


def partition_cutoff_value(column, cutoff_date):
    """Cutoff in the format of a partition column (dates, months, fiscal periods)."""
    if column in ("snapshot_month", "promo_end_month"):
        return month_id(cutoff_date)
    if column in ("fiscal_period_id", "period_id"):
        return fiscal_period_id(cutoff_date)
    return format_date(cutoff_date)


class MaintenanceRunner(GroupRunner):
    """Run housekeeping actions for the warehouse."""

    runner_name = "run_maintenance"
    group = "maintenance"
    description = "SynthMart warehouse maintenance (compaction, stats, retention, repairs)"
    include_heavy_by_default = True

    @classmethod
    def configure_parser(cls, parser):
        parser.add_argument("--action", dest="action", required=False, default=None,
                            help="comma separated: %s" % ", ".join(ACTIONS))
        parser.add_argument("--tables", dest="tables", default=None,
                            help="comma separated fully qualified tables (default depends on the action)")
        parser.set_defaults(fail_fast=False)
        return parser

    def select_steps(self):
        actions = [a.strip() for a in str(getattr(self.args, "action", None) or "").split(",") if a.strip()]
        if not actions:
            raise ValueError("--action is required (%s)" % ", ".join(ACTIONS))
        unknown = [a for a in actions if a not in ACTIONS]
        if unknown:
            raise ValueError("unknown action(s) %s (valid: %s)" % (", ".join(unknown), ", ".join(ACTIONS)))
        return actions

    def tables(self):
        return [t.strip() for t in str(getattr(self.args, "tables", None) or "").split(",") if t.strip()]

    def needs_spark(self, steps):
        return any(step in SPARK_ACTIONS for step in steps)

    def spark_profile(self, steps):
        return getattr(self.args, "spark_profile", None) or ("medium" if "compaction" in steps else "small")

    # -- helpers --------------------------------------------------------------------------
    def refresh_entries(self):
        from store_analytics.common.impala_utils import load_table_list
        config_dir = getattr(self.config, "config_dir", None) or os.environ.get("SA_CONFIG_DIR") or "config"
        path = os.path.join(config_dir, REFRESH_TABLES_FILE)
        if not os.path.isfile(path):
            raise ConfigError("Impala table list not found: %s" % path, key="impala.refresh_tables")
        return load_table_list(path)

    def run_beeline_file(self, relative_path, hivevars):
        from store_analytics.common import hive_utils
        merged = SqlRunner(None, self.config).default_params()
        merged.update(hivevars)
        sql_file = resolve_sql_path(relative_path, self.config.get("paths.sql_root"))
        hive_utils.run_beeline(sql_file=sql_file, hivevars=merged, config=self.config, dry_run=self.dry_run)
        return {"sql_file": relative_path, "hivevars": dict(hivevars)}

    # -- actions --------------------------------------------------------------------------
    def action_compaction(self, spark):
        from store_analytics.jobs.step_registry import StepRunner
        params = dict(self.params)
        if self.tables():
            params["tables"] = ",".join(self.tables())
        runner = StepRunner(spark, self.config, self.run_date, dry_run=self.dry_run, params=params,
                            class_loader=self.class_loader)
        outcome = runner.run_step("maintenance", "compaction")
        if outcome.status == STATUS_FAILED:
            raise RuntimeError(outcome.error or "compaction failed")
        return dict(outcome.metrics, job_status=outcome.status)

    def action_compute_stats(self, spark):
        from store_analytics.common import impala_utils
        table_meta = self._table_registry()
        if self.tables():
            entries = [(t, "compute_incremental_stats" if table_meta.partition_columns(t) else "compute_stats")
                       for t in self.tables()]
        else:
            entries = [(t, a) for t, a in self.refresh_entries() if a.startswith("compute")]
        computed = []
        for table, action in entries:
            impala_utils.compute_stats(table, incremental=(action == "compute_incremental_stats"), config=self.config,
                                       dry_run=self.dry_run)
            computed.append(table)
        return {"tables": len(computed)}

    def _table_registry(self):
        from store_analytics.common import table_registry
        return table_registry

    def purge_candidates(self):
        registry = self._table_registry()
        if self.tables():
            return self.tables()
        return [t for t in registry.all_tables() if registry.partition_columns(t) and t not in NEVER_PURGE]

    def action_purge_partitions(self, spark):
        from store_analytics.common import hive_utils
        from store_analytics.common.hdfs_utils import HdfsClient
        from store_analytics.common.partition_utils import parse_partition_path
        registry = self._table_registry()
        hdfs = HdfsClient(self.config, dry_run=self.dry_run)
        dropped_total, dirs_removed = 0, 0
        for table in self.purge_candidates():
            days = registry.retention_days(table, self.config)
            if not days:
                continue
            column = registry.partition_columns(table)[0]
            cutoff = partition_cutoff_value(column, add_days(self.run_date, -days))
            expired = hive_utils.drop_partitions_older_than(spark, table, column, cutoff, dry_run=self.dry_run)
            dropped_total += len(expired)
            meta = registry.get_metadata(table)
            if not meta.get("external"):
                continue  # managed partitions are removed with the metastore entry
            location = registry.table_location(table, self.config)
            for path in hdfs.ls(location):
                spec = parse_partition_path(path)
                value = spec.get(column)
                if value and value < cutoff:
                    hdfs.rm(path, recursive=True, skip_trash=True, missing_ok=True)
                    dirs_removed += 1
            self.logger.info("%s: %d partition(s) older than %s=%s dropped", table, len(expired), column, cutoff)
        return {"partitions_dropped": dropped_total, "directories_removed": dirs_removed}

    def action_msck_repair(self, spark):
        from store_analytics.common import hive_utils
        registry = self._table_registry()
        tables = self.tables() or registry.all_tables("raw")
        repaired = []
        for table in tables:
            if self.dry_run:
                self.logger.info("[dry-run] MSCK REPAIR TABLE %s", table)
            else:
                hive_utils.msck_repair(spark, table)
            repaired.append(table)
        return {"tables": len(repaired)}

    def action_hive_retention(self, spark):
        return self.run_beeline_file("maintenance/drop_expired_partitions.hql",
                                     retention_cutoffs(self.run_date, self.config))

    def action_audit_purge(self, spark):
        return self.run_beeline_file("maintenance/audit_retention_purge.hql",
                                     audit_cutoffs(self.run_date, self.config))

    def action_impala_refresh(self, spark):
        from store_analytics.common import impala_utils
        entries = [(t, "refresh") for t in self.tables()] or self.refresh_entries()
        refresh = [t for t, a in entries if a == "refresh"]
        invalidate = [t for t, a in entries if a == "invalidate"]
        if invalidate:
            impala_utils.refresh_tables(invalidate, config=self.config, dry_run=self.dry_run, invalidate=True)
        if refresh:
            impala_utils.refresh_tables(refresh, config=self.config, dry_run=self.dry_run)
        if not self.tables():
            sql_file = resolve_sql_path("maintenance/invalidate_refresh_impala.sql", self.config.get("paths.sql_root"))
            impala_utils.run_impala_file(sql_file, config=self.config, dry_run=self.dry_run,
                                         variables={"run_dt": format_date(self.run_date)})
        return {"refreshed": len(refresh), "invalidated": len(invalidate)}

    # -- execution ------------------------------------------------------------------------
    def execute(self, spark, steps):
        outcomes = []
        for action in steps:
            started = time.time()
            self.logger.info("Maintenance action %s for %s", action, format_date(self.run_date))
            try:
                metrics = getattr(self, "action_%s" % action)(spark) or {}
                status, error = STATUS_SUCCESS, None
            except Exception as exc:  # pylint: disable=broad-except
                metrics, status, error = {}, STATUS_FAILED, describe_exception(exc)
                self.logger.error("Maintenance action %s failed: %s", action, error)
            outcomes.append(StepOutcome(self.group, action, "maint_%s" % action, status, None,
                                        round(time.time() - started, 3), error, metrics, 1))
            if status == STATUS_FAILED and self.fail_fast:
                break
        return outcomes

    def exit_code(self, outcomes):
        return EXIT_FAILURE if any(o.status == STATUS_FAILED for o in outcomes) else EXIT_SUCCESS


def main(argv=None):
    return MaintenanceRunner.main(argv)


if __name__ == "__main__":
    sys.exit(main())
