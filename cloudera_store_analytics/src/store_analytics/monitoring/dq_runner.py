"""
Daily data quality run (job ``dq_checks``, step ``dq.dq_checks``).

Evaluates the rules of config/dq_rules.yaml for one run date and stores every outcome in
``synth_audit.dq_check_results`` (partition ``check_dt`` = run date).  Rules are selected by

* ``--param pipeline=daily_sales``        the rule list of one ``dq_rules.pipelines`` entry
                                          (comma separated for several, default: every rule)
* ``--param tables=synth_core.fact_sales_line,...``
* ``--param rule_ids=fact_sales_line_vs_txn,...``
* ``--param severities=CRITICAL``

Each rule is checked against the partition that belongs to the run date (see
:func:`partition_value_for`); ``--param partition.<column>=<value>`` overrides one partition
column, e.g. ``partition.week_start_dt=2024-01-07`` for a re-check of last week's features.

Outcome handling:

* results are always written first, so a failing run still leaves its evidence;
* CRITICAL failures (FAIL / ERROR) page on-call and fail the job when ``dq.fail_on_critical``
  is true (``--param fail_on_critical=false`` for investigations);
* WARN results are summarised in one e-mail per run (``--param notify=false`` to silence).

Every run is compared with the previous day's results: rules failing for the first time are
called out as *new* in the alert, rules that recovered as *resolved*.  ``--param plan_only=true``
lists the rules and partitions that would be checked without reading any data (used by on-call
before a manual re-check), and per-status gauges go to Graphite (``dq.<scope>.*``).

The Oozie DQ action runs this after wf_marts_reporting_daily with ``pipeline=daily_sales,
customer_360,inventory_replenishment``; the weekly/period rules run from their workflows.
"""
import datetime
import time
from collections import OrderedDict, defaultdict

from store_analytics.common.constants import DQ_ERROR, DQ_FAIL, DQ_PASS, DQ_WARN, SEVERITY_RANK
from store_analytics.common.date_utils import add_days, fiscal_period_id, format_date, month_id, week_start
from store_analytics.common.dq_framework import (
    DqEngine,
    has_blocking_failures,
    results_to_dataframe,
    summarize,
)
from store_analytics.common.exceptions import ConfigError, DataQualityError
from store_analytics.common.job_base import SparkJob
from store_analytics.common.table_registry import Tables
from store_analytics.monitoring.dq_rules_catalog import DqRulesCatalog, LegacyExpressionEvaluator

#: partition columns whose value is the Sunday that starts the run week
WEEKLY_PARTITION_COLUMNS = ("week_start_dt", "as_of_week")
#: partition columns holding a YYYY-MM month id
MONTHLY_PARTITION_COLUMNS = ("snapshot_month", "promo_end_month")
#: partition columns holding a fiscal period id (FY2023P12)
PERIOD_PARTITION_COLUMNS = ("fiscal_period_id", "period_id")

MAX_ALERT_ROWS = 40


def partition_value_for(partition_column, run_date, overrides=None):
    """Partition value a rule on ``partition_column`` checks for ``run_date``.

    Daily columns (business_dt, sale_dt, snapshot_dt, ...) use the run date itself.
    """
    if not partition_column:
        return None
    overrides = overrides or {}
    if partition_column in overrides:
        return overrides[partition_column]
    if partition_column in WEEKLY_PARTITION_COLUMNS:
        return format_date(week_start(run_date))
    if partition_column in MONTHLY_PARTITION_COLUMNS:
        return month_id(run_date)
    if partition_column in PERIOD_PARTITION_COLUMNS:
        return fiscal_period_id(run_date)
    return format_date(run_date)


def _result_row(result):
    return OrderedDict([
        ("rule_id", result.rule_id),
        ("table", result.table_name),
        ("column", result.column_name or ""),
        ("severity", result.severity),
        ("status", result.status),
        ("observed", "" if result.observed_value is None else round(result.observed_value, 4)),
        ("threshold", "" if result.threshold_value is None else round(result.threshold_value, 4)),
        ("failed_rows", "" if result.failed_row_count is None else result.failed_row_count),
        ("total_rows", "" if result.total_row_count is None else result.total_row_count),
        ("note", (result.details or {}).get("error", "")[:160]),
    ])


class DataQualityJob(SparkJob):
    """Evaluate config/dq_rules.yaml and record the results in synth_audit.dq_check_results."""

    job_name = "dq_checks"
    pipeline = "data_quality"
    input_tables = (
        Tables.STG_POS_TRANSACTIONS, Tables.STG_POS_LINE_ITEMS, Tables.STG_ECOM_ORDERS,
        Tables.STG_CLICKSTREAM_EVENTS, Tables.STG_CUSTOMER_CDC, Tables.STG_LOYALTY_EVENTS, Tables.STG_PRODUCT,
        Tables.STG_INVENTORY_SNAPSHOT, Tables.STG_SHIPMENTS, Tables.STG_RETURNS, Tables.STG_STORE,
        Tables.STG_FX_RATES,
        Tables.DIM_DATE, Tables.DIM_STORE, Tables.DIM_PRODUCT, Tables.DIM_CUSTOMER, Tables.FACT_SALES_LINE,
        Tables.FACT_SALES_TXN, Tables.FACT_RETURNS, Tables.FACT_INVENTORY_DAILY, Tables.FACT_LOYALTY_LEDGER,
        Tables.FACT_WEB_SESSIONS, Tables.BRIDGE_PRICE_PROMO_DAILY,
        Tables.FEAT_CUSTOMER_RFM_DAILY, Tables.FEAT_CUSTOMER_BEHAVIOR, Tables.FEAT_CUSTOMER_LTV_HISTORY,
        Tables.FEAT_PRODUCT_DEMAND, Tables.FEAT_STORE_PERFORMANCE, Tables.FEAT_BASKET_AFFINITY_PAIRS,
        Tables.FEAT_PRICE_ELASTICITY,
        Tables.MART_DAILY_STORE_SALES, Tables.MART_CUSTOMER_MODEL_SCORES, Tables.MART_CUSTOMER_360,
        Tables.MART_DEMAND_FORECAST, Tables.MART_INVENTORY_HEALTH, Tables.MART_PROMO_EFFECTIVENESS,
        Tables.MART_MARGIN_SUMMARY, Tables.MART_EXEC_KPI_DASHBOARD,
        Tables.AUDIT_DQ_CHECK_RESULTS,
    )
    output_tables = (Tables.AUDIT_DQ_CHECK_RESULTS,)
    spark_profile = "medium"

    def __init__(self, spark, config, run_date, dry_run=False, params=None):
        super(DataQualityJob, self).__init__(spark, config, run_date, dry_run=dry_run, params=params)
        self.catalog = None
        self.results = []
        self.summary = None
        self.trend = OrderedDict([("new", []), ("resolved", []), ("recurring", [])])
        self._alert_manager = None

    # ------------------------------------------------------------------------------------
    # configuration
    # ------------------------------------------------------------------------------------
    def partition_overrides(self):
        """``{column: value}`` from ``--param partition.<column>=<value>``."""
        overrides = OrderedDict()
        for key, value in self.params.items():
            if key.startswith("partition.") and value not in (None, ""):
                overrides[key.split(".", 1)[1]] = str(value)
        return overrides

    def select_rules(self):
        """Rules selected by the job parameters, in catalog/pipeline order without repeats."""
        pipelines = self.param("pipeline", cast=list) or []
        tables = self.param("tables", cast=list)
        rule_ids = self.param("rule_ids", cast=list)
        severities = self.param("severities", cast=list)
        selected = OrderedDict()
        for pipeline in pipelines or [None]:
            for rule in self.catalog.select(pipeline=pipeline, tables=tables, rule_ids=rule_ids,
                                            severities=severities):
                selected.setdefault(rule.rule_id, rule)
        rules = list(selected.values())
        skipped = [r.rule_id for r in self.catalog.rules if not r.enabled]
        if skipped:
            self.logger.info("Disabled DQ rule(s) not evaluated: %s", ", ".join(skipped))
        return rules

    def pre_checks(self):
        super(DataQualityJob, self).pre_checks()
        if not self.config.get_bool("dq.enabled", True):
            self.logger.warning("dq.enabled is false for env %s", self.env)
        self.catalog = DqRulesCatalog(self.config)
        errors = [issue for issue in self.catalog.validate(check_schemas=False) if issue.level == "ERROR"]
        for issue in errors:
            self.logger.error("DQ catalog problem: %s - %s", issue.rule_id, issue.message)
        if errors and self.param("strict_catalog", default=False, cast=bool):
            raise ConfigError("%d DQ catalog error(s); first: %s %s" % (len(errors), errors[0].rule_id,
                                                                     errors[0].message), key="dq_rules")

    # ------------------------------------------------------------------------------------
    # evaluation
    # ------------------------------------------------------------------------------------
    def _engine(self):
        sample_size = self.param("sample_failures", cast=int)
        if sample_size is None:
            sample_size = self.config.get_int("dq.sample_failures", 20)
        reference_ts = None
        if self.param("reference_ts"):
            reference_ts = datetime.datetime.strptime(self.param("reference_ts"), "%Y-%m-%d %H:%M:%S")
        return DqEngine(self.spark, self.config, sample_size=sample_size, table_loader=self.read_table,
                        reference_ts=reference_ts)

    def group_by_partition(self, rules):
        """``OrderedDict(partition_value -> [rules])``; rules without partition use ``None``."""
        overrides = self.partition_overrides()
        groups = OrderedDict()
        for rule in rules:
            value = partition_value_for(rule.partition_column, self.run_date, overrides)
            groups.setdefault(value, []).append(rule)
        return groups

    def evaluate(self, rules):
        engine_rules, legacy_rules = self.catalog.split_by_engine(rules)
        engine = self._engine()
        legacy = LegacyExpressionEvaluator(self.spark, table_loader=self.read_table, run_date=self.run_date_str)
        results = []
        for partition_value, group in self.group_by_partition(engine_rules).items():
            self.logger.info("Evaluating %d rule(s) for partition value %s", len(group), partition_value or "-")
            started = time.time()
            results.extend(engine.run_rules(group, partition_value=partition_value))
            self.add_metric("seconds.partition_%s" % (partition_value or "none"), round(time.time() - started, 1))
        for partition_value, group in self.group_by_partition(legacy_rules).items():
            results.extend(legacy.run_rules(group, partition_value=partition_value))
        order = dict((rule.rule_id, position) for position, rule in enumerate(rules))
        results.sort(key=lambda r: order.get(r.rule_id, len(order)))
        return results

    # ------------------------------------------------------------------------------------
    # output
    # ------------------------------------------------------------------------------------
    def write_results(self, results):
        frame = results_to_dataframe(self.spark, results, self.run_id, self.run_date)
        self.write_table(frame, Tables.AUDIT_DQ_CHECK_RESULTS, mode="append")
        return frame

    @property
    def alert_manager(self):
        if self._alert_manager is None:
            from store_analytics.monitoring.alerting import AlertManager
            self._alert_manager = AlertManager(self.config, dry_run=self.dry_run)
        return self._alert_manager

    def _alert_body(self, title, results, summary):
        from store_analytics.monitoring.alerting import format_alert_body, render_html_table

        by_table = defaultdict(lambda: OrderedDict([("table", ""), ("FAIL", 0), ("ERROR", 0), ("WARN", 0)]))
        for result in results:
            if result.status in (DQ_FAIL, DQ_ERROR, DQ_WARN):
                row = by_table[result.table_name]
                row["table"] = result.table_name
                row[result.status] += 1
        ranked = sorted(results, key=lambda r: (-SEVERITY_RANK.get(r.severity, 0), r.status != DQ_FAIL, r.rule_id))
        rows = [_result_row(r) for r in ranked if r.status != DQ_PASS][:MAX_ALERT_ROWS]
        text = ("Run %s for %s: %d rule(s) - %d passed, %d warned, %d failed, %d error(s)."
                % (self.run_id, self.run_date_str, summary["total"], summary["passed"], summary["warned"],
                   summary["failed"], summary["errors"]))
        sections = [("Failing rules", render_html_table(rows)),
                    ("By table", render_html_table(sorted(by_table.values(), key=lambda r: r["table"])))]
        trend_rows = [OrderedDict([("change", label), ("rules", ", ".join(self.trend[key]) or "-")])
                      for key, label in (("new", "new since yesterday"), ("recurring", "failing again"),
                                         ("resolved", "resolved since yesterday"))]
        sections.insert(1, ("Compared with yesterday", render_html_table(trend_rows)))
        return format_alert_body(title, text, sections,
                                 footer="Details: SELECT * FROM synth_audit.dq_check_results "
                                        "WHERE check_dt = '%s' AND run_id = '%s'" % (self.run_date_str, self.run_id))

    def notify(self, results, summary):
        if not self.param("notify", default=True, cast=bool):
            return None
        if summary["blocking"]:
            subject = "DQ blocking failures %s: %s" % (self.run_date_str, ", ".join(summary["blocking_rules"][:5]))
            self.alert_manager.notify("CRITICAL", subject, self._alert_body("Blocking data quality failures",
                                                                            results, summary))
            return "CRITICAL"
        if summary["warned"] or summary["errors"]:
            subject = "DQ warnings %s (%d rule(s))" % (self.run_date_str, summary["warned"] + summary["errors"])
            self.alert_manager.notify("WARN", subject, self._alert_body("Data quality warnings", results, summary))
            return "WARN"
        return None


    # ------------------------------------------------------------------------------------
    # trend against the previous day, plan mode, metrics
    # ------------------------------------------------------------------------------------
    def previous_statuses(self, rule_ids):
        """``{rule_id: status}`` of the latest result per rule on the previous check day."""
        from pyspark.sql import Window
        from pyspark.sql import functions as F

        previous_day = format_date(add_days(self.run_date, -1))
        try:
            frame = self.read_table(Tables.AUDIT_DQ_CHECK_RESULTS, self.partition_filter("check_dt", previous_day))
            latest = Window.partitionBy("rule_id").orderBy(F.col("checked_ts").desc())
            rows = (frame.where(F.col("rule_id").isin(list(rule_ids)))
                    .withColumn("_rn", F.row_number().over(latest)).where(F.col("_rn") == 1)
                    .select("rule_id", "status").collect())
        except Exception as exc:  # pylint: disable=broad-except
            self.logger.warning("Previous DQ results for %s not available (%s); no trend this run", previous_day, exc)
            return None
        return dict((row["rule_id"], row["status"]) for row in rows)

    @staticmethod
    def compare_with_previous(results, previous):
        """``(new_failures, resolved, recurring)`` rule id lists; ``None`` inputs give empty lists."""
        if previous is None:
            return [], [], []
        new, resolved, recurring = [], [], []
        for result in results:
            before = previous.get(result.rule_id)
            failing_now = result.status != DQ_PASS
            failing_before = before not in (None, DQ_PASS)
            if failing_now and not failing_before:
                new.append(result.rule_id)
            elif failing_now and failing_before:
                recurring.append(result.rule_id)
            elif failing_before and not failing_now:
                resolved.append(result.rule_id)
        return new, resolved, recurring

    def plan(self, rules):
        """What a run would check: ``[{"partition_value", "table", "rules"}]`` without reading data."""
        steps = []
        engine_rules, legacy_rules = self.catalog.split_by_engine(rules)
        for kind, subset in (("engine", engine_rules), ("legacy", legacy_rules)):
            for partition_value, group in self.group_by_partition(subset).items():
                tables = OrderedDict()
                for rule in group:
                    tables.setdefault(rule.table, []).append(rule.rule_id)
                for table, ids in tables.items():
                    steps.append(OrderedDict([("evaluator", kind), ("partition_value", partition_value or "-"),
                                              ("table", table), ("rules", ",".join(ids))]))
        for step in steps:
            self.logger.info("PLAN %-6s %-12s %-45s %s", step["evaluator"], step["partition_value"], step["table"],
                             step["rules"])
        return steps

    def publish_metrics(self, results, summary):
        from store_analytics.common.metrics_publisher import MetricsPublisher

        scope = "_".join(self.param("pipeline", cast=list) or ["all"])
        publisher = MetricsPublisher(self.config, dry_run=self.dry_run)
        for key in ("total", "passed", "warned", "failed", "errors", "blocking"):
            publisher.gauge("dq.%s.%s" % (scope, key), summary[key])
        failing_by_table = defaultdict(int)
        for result in results:
            if result.status != DQ_PASS:
                failing_by_table[result.table_name] += 1
        for table, count in failing_by_table.items():
            publisher.gauge("dq.tables.%s.failing_rules" % table.replace(".", "_"), count)
        return publisher.flush()

    # ------------------------------------------------------------------------------------
    # job
    # ------------------------------------------------------------------------------------
    def execute(self):
        rules = self.select_rules()
        if not rules:
            return self.skip("no DQ rules selected", selected_pipelines=self.param("pipeline") or "all")
        if self.param("plan_only", default=False, cast=bool):
            steps = self.plan(rules)
            return self.skip("plan only", planned_rules=len(rules), planned_steps=len(steps))
        self.logger.info("Running %d DQ rule(s) over %d table(s)", len(rules), len(set(r.table for r in rules)))
        results = self.evaluate(rules)
        self.results = results
        self.write_results(results)
        summary = summarize(results)
        self.summary = summary
        new, resolved, recurring = self.compare_with_previous(results, self.previous_statuses(r.rule_id for r in rules))
        self.trend = OrderedDict([("new", new), ("resolved", resolved), ("recurring", recurring)])
        alert_level = self.notify(results, summary)
        graphite_lines = self.publish_metrics(results, summary)

        metrics = OrderedDict([
            ("rules_evaluated", summary["total"]),
            ("rules_passed", summary["passed"]),
            ("rules_warned", summary["warned"]),
            ("rules_failed", summary["failed"]),
            ("rules_error", summary["errors"]),
            ("blocking_failures", summary["blocking"]),
            ("tables_checked", len(summary["tables"])),
            ("dq_status", summary["status"]),
            ("alert_level", alert_level or "NONE"),
            ("new_failures", len(new)),
            ("resolved_failures", len(resolved)),
            ("recurring_failures", len(recurring)),
            ("graphite_lines", graphite_lines),
        ])
        if new:
            metrics["new_failure_rules"] = ",".join(new[:20])
        fail_on_critical = self.param("fail_on_critical", cast=bool)
        if fail_on_critical is None:
            fail_on_critical = self.config.get_bool("dq.fail_on_critical", True)
        if has_blocking_failures(results):
            message = "%d blocking DQ failure(s): %s" % (summary["blocking"], ", ".join(summary["blocking_rules"]))
            if fail_on_critical:
                raise DataQualityError(message, rule_id=summary["blocking_rules"][0],
                                       details={"run_id": self.run_id, "rules": summary["blocking_rules"]})
            self.logger.error("%s (dq.fail_on_critical is off; finishing PARTIAL)", message)
            metrics["status"] = "PARTIAL"
            metrics["partial_reason"] = message
        return metrics


if __name__ == "__main__":
    import sys
    sys.exit(DataQualityJob.main())
