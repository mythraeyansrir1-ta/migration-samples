"""
Daily operations audit report (job ``dq_audit_report``).

One e-mail per business date to the data engineering team (and the BI leads on request) that
answers "can the business trust this morning's numbers?":

1. overall RAG status,
2. job runs - status per pipeline, failed / retried / still running jobs, slowest jobs,
3. data quality - today's results by status, failing rules, rules failing repeatedly over the
   last 7 days (``synth_audit.v_dq_failures_recent``),
4. row count reconciliation hops outside tolerance,
   The same results table carries the other monitoring checks, which get their own sections:
   stale tables (PARTITION_FRESHNESS), partition health, schema drift and model drift,
5. SLA breaches of the day (``synth_audit.sla_breach_log``, read through beeline because the
   ACID table is not readable by Spark 2.4).

RAG: RED when a job FAILED, a CRITICAL DQ rule is blocking, a CRITICAL SLA breach is open or a
reconciliation hop FAILed; AMBER for warnings, partial runs or open WARN breaches; else GREEN.

The HTML and a JSON copy are kept under ``/data/synthmart/exports/audit_report/<yyyymmdd>/``.
Parameters: ``recipients`` (comma list), ``send_email`` (default true), ``top_n`` (default 10).
"""
import csv
import io
import json
from collections import Counter, OrderedDict

from store_analytics.common.constants import DQ_ERROR, DQ_FAIL, DQ_PASS, DQ_WARN, STATUS_FAILED, STATUS_PARTIAL
from store_analytics.common.date_utils import compact
from store_analytics.common.exceptions import ExternalCommandError
from store_analytics.common.job_base import SparkJob
from store_analytics.common.table_registry import Tables
from store_analytics.monitoring.alerting import AlertManager, format_alert_body, html_escape, render_html_table
from store_analytics.monitoring.job_metrics_collector import JobMetricsCollector

RAG_COLORS = {"GREEN": "#2e7d32", "AMBER": "#f9a825", "RED": "#c62828"}
DEFAULT_TOP_N = 10
RECURRING_MIN_DAYS = 3
#: rule_type -> report section for results written by the other monitoring jobs
CHECK_FAMILIES = OrderedDict([
    ("PARTITION_FRESHNESS", "freshness"),
    ("PARTITION_HEALTH", "partition_health"),
    ("SCHEMA_DRIFT", "schema_drift"),
    ("LANDING_HEADER", "schema_drift"),
    ("AVRO_SCHEMA", "schema_drift"),
    ("MODEL_DRIFT", "model_drift"),
])
CSV_COLUMNS = ("rule_id", "rule_type", "table_name", "column_name", "severity", "status", "observed_value",
               "threshold_value", "failed_row_count", "total_row_count")


def split_check_families(dq_rows):
    """``{"rules": [...], "freshness": [...], ...}`` - non-PASS rows grouped by producing check."""
    families = OrderedDict([("rules", [])] + [(name, []) for name in OrderedDict.fromkeys(CHECK_FAMILIES.values())])
    for row in dq_rows:
        if row["status"] == DQ_PASS:
            continue
        families[CHECK_FAMILIES.get(row["rule_type"], "rules")].append(row)
    return families


def rows_to_csv(rows, columns=CSV_COLUMNS):
    buffer = io.StringIO()
    writer = csv.writer(buffer, lineterminator="\n")
    writer.writerow(columns)
    for row in rows:
        writer.writerow(["" if row.get(c) is None else row.get(c) for c in columns])
    return buffer.getvalue()


def overall_rag(job_summary, dq_counts, blocking_rules, recon_rows, breaches):
    """RAG status of the day (see module docstring) and the reasons behind it."""
    reasons = []
    failed_jobs = [j["job_name"] for j in job_summary if j["status"] == STATUS_FAILED]
    if failed_jobs:
        reasons.append("failed job(s): %s" % ", ".join(failed_jobs[:5]))
    if blocking_rules:
        reasons.append("blocking DQ rule(s): %s" % ", ".join(blocking_rules[:5]))
    critical_open = [b for b in breaches if str(b.get("severity")).upper() == "CRITICAL"
                     and str(b.get("resolved_flag")).lower() not in ("true", "1")]
    if critical_open:
        reasons.append("%d open CRITICAL SLA breach(es)" % len(critical_open))
    recon_failed = [r for r in recon_rows if r["status"] in (DQ_FAIL, DQ_ERROR)]
    if recon_failed:
        reasons.append("%d reconciliation hop(s) failed" % len(recon_failed))
    if reasons:
        return "RED", reasons
    partial = [j["job_name"] for j in job_summary if j["status"] == STATUS_PARTIAL]
    if partial:
        reasons.append("partial job(s): %s" % ", ".join(partial[:5]))
    if dq_counts.get(DQ_WARN) or dq_counts.get(DQ_FAIL) or dq_counts.get(DQ_ERROR):
        reasons.append("%d DQ warning(s)/failure(s)" % (dq_counts.get(DQ_WARN, 0) + dq_counts.get(DQ_FAIL, 0)
                                                        + dq_counts.get(DQ_ERROR, 0)))
    if breaches:
        reasons.append("%d SLA breach(es)" % len(breaches))
    if [r for r in recon_rows if r["status"] == DQ_WARN]:
        reasons.append("reconciliation warnings")
    return ("AMBER", reasons) if reasons else ("GREEN", ["all checks passed"])


class AuditReportJob(SparkJob):
    """Build and send the daily operations audit report."""

    job_name = "dq_audit_report"
    pipeline = "data_quality"
    input_tables = (Tables.AUDIT_JOB_RUN_LOG, Tables.AUDIT_DQ_CHECK_RESULTS, Tables.AUDIT_ROW_COUNT_RECON,
                    Tables.V_DQ_FAILURES_RECENT, Tables.AUDIT_SLA_BREACH_LOG)
    output_tables = ()
    output_paths = ("hdfs:/data/synthmart/exports/audit_report",)
    spark_profile = "small"

    def __init__(self, spark, config, run_date, dry_run=False, params=None):
        super(AuditReportJob, self).__init__(spark, config, run_date, dry_run=dry_run, params=params)
        self.report = None

    # ------------------------------------------------------------------------------------
    # data
    # ------------------------------------------------------------------------------------
    def job_runs(self):
        collector = JobMetricsCollector(self.spark, self.config, read_table_fn=self.read_table)
        return collector.daily_summary(self.run_date)

    def dq_results(self):
        from pyspark.sql import Window
        from pyspark.sql import functions as F

        frame = self.read_table(Tables.AUDIT_DQ_CHECK_RESULTS, self.partition_filter("check_dt"))
        # a rule re-run during the day (manual re-check) supersedes the earlier result
        latest = Window.partitionBy("rule_id", "table_name", "column_name").orderBy(F.col("checked_ts").desc())
        rows = (frame.withColumn("_rn", F.row_number().over(latest)).where(F.col("_rn") == 1)
                .select("rule_id", "rule_type", "table_name", "column_name", "severity", "status", "observed_value",
                        "threshold_value", "failed_row_count", "total_row_count")
                .collect())
        return [row.asDict() for row in rows]

    def recurring_failures(self, top_n):
        from pyspark.sql import functions as F

        frame = self.read_table(Tables.V_DQ_FAILURES_RECENT)
        rows = (frame.groupBy("rule_id", "table_name", "severity")
                .agg(F.countDistinct("check_dt").alias("days_failing"), F.max("check_dt").alias("last_failed"))
                .where(F.col("days_failing") >= RECURRING_MIN_DAYS)
                .orderBy(F.col("days_failing").desc(), F.col("rule_id"))
                .limit(top_n).collect())
        return [row.asDict() for row in rows]

    def recon_rows(self):
        rows = (self.read_table(Tables.AUDIT_ROW_COUNT_RECON, self.partition_filter("business_dt"))
                .select("feed_name", "source_layer", "target_layer", "source_count", "target_count", "reject_count",
                        "variance", "variance_pct", "tolerance_pct", "status", "checked_ts")
                .orderBy("source_layer", "feed_name").collect())
        latest = OrderedDict()
        for row in rows:
            key = (row["feed_name"], row["source_layer"], row["target_layer"])
            if key not in latest or (row["checked_ts"] and row["checked_ts"] >= latest[key]["checked_ts"]):
                latest[key] = row.asDict()
        return list(latest.values())

    def sla_breaches(self):
        from store_analytics.common import hive_utils

        query = ("SELECT pipeline, job_name, sla_type, expected_ts, actual_ts, delay_minutes, severity, ticket_ref, "
                 "resolved_flag FROM %s WHERE sla_dt = '%s' ORDER BY severity, pipeline"
                 % (Tables.AUDIT_SLA_BREACH_LOG, self.run_date_str))
        try:
            return hive_utils.beeline_query(query, config=self.config)
        except (ExternalCommandError, OSError) as exc:
            self.logger.warning("SLA breaches not available (beeline failed: %s)", exc)
            return [OrderedDict([("pipeline", "-"), ("job_name", "-"), ("sla_type", "UNAVAILABLE"),
                                 ("severity", "INFO"), ("resolved_flag", "true"),
                                 ("note", "beeline query failed, see job log")])]

    # ------------------------------------------------------------------------------------
    # rendering
    # ------------------------------------------------------------------------------------
    def build_report(self):
        top_n = self.param("top_n", DEFAULT_TOP_N, cast=int)
        jobs = self.job_runs()
        dq = self.dq_results()
        recurring = self.recurring_failures(top_n)
        recon = self.recon_rows()
        breaches = [b for b in self.sla_breaches() if b.get("sla_type") != "UNAVAILABLE"] or []
        dq_counts = Counter(r["status"] for r in dq)
        blocking = sorted(set(r["rule_id"] for r in dq if r["severity"] == "CRITICAL"
                              and r["status"] in (DQ_FAIL, DQ_ERROR)))
        rag, reasons = overall_rag(jobs, dq_counts, blocking, recon, breaches)
        by_pipeline = JobMetricsCollector.pipeline_rollup(jobs)
        report = OrderedDict([
            ("business_date", self.run_date_str), ("rag", rag), ("reasons", reasons),
            ("jobs", OrderedDict([
                ("total", len(jobs)),
                ("by_status", dict(Counter(j["status"] for j in jobs))),
                ("by_pipeline", by_pipeline),
                ("not_successful", [j for j in jobs if j["status"] not in ("SUCCESS", "SKIPPED")]),
                ("retried", [j for j in jobs if j["attempts"] > 1]),
                ("slowest", sorted([j for j in jobs if j["duration_sec"] is not None],
                                   key=lambda j: -j["duration_sec"])[:top_n]),
            ])),
            ("dq", OrderedDict([
                ("by_status", dict(dq_counts)), ("blocking_rules", blocking),
                ("failing", [r for r in dq if r["status"] != DQ_PASS]), ("recurring", recurring),
                ("families", split_check_families(dq)),
            ])),
            ("reconciliation", OrderedDict([("hops", len(recon)),
                                            ("outside_tolerance", [r for r in recon if r["status"] != DQ_PASS])])),
            ("sla_breaches", breaches),
        ])
        return report

    def render_html(self, report):
        jobs, dq = report["jobs"], report["dq"]
        color = RAG_COLORS[report["rag"]]
        banner = ('<div style="padding:8px 12px;margin-bottom:10px;color:#fff;background:%s;font-weight:bold">'
                  "Overall status: %s - %s</div>" % (color, report["rag"], html_escape("; ".join(report["reasons"]))))
        pipeline_rows = [OrderedDict([("pipeline", name)] + [(k, v) for k, v in entry.items()
                                                            if k not in ("first_start_ts",)])
                         for name, entry in jobs["by_pipeline"].items()]
        job_cols = ("job_name", "pipeline", "status", "attempts", "duration_sec", "rows_written", "end_ts")
        dq_cols = ("rule_id", "table_name", "column_name", "severity", "status", "observed_value", "threshold_value")
        recon_cols = ("feed_name", "source_layer", "target_layer", "source_count", "target_count", "reject_count",
                      "variance_pct", "status")
        sla_cols = ("pipeline", "job_name", "sla_type", "delay_minutes", "severity", "resolved_flag", "ticket_ref")
        sections = [
            ("Pipelines", render_html_table(pipeline_rows)),
            ("Jobs not successful", render_html_table(jobs["not_successful"], job_cols, empty_text="None.")),
            ("Retried jobs", render_html_table(jobs["retried"], job_cols, empty_text="None.")),
            ("Slowest jobs", render_html_table(jobs["slowest"], job_cols)),
            ("Data quality - failing rules (%s)" % ", ".join("%s=%s" % kv for kv in sorted(dq["by_status"].items())),
             render_html_table(dq["families"]["rules"], dq_cols, empty_text="All rules passed.")),
            ("Stale tables", render_html_table(dq["families"]["freshness"], dq_cols, empty_text="All tables fresh.")),
            ("Partition health", render_html_table(dq["families"]["partition_health"], dq_cols,
                                                   empty_text="No findings.")),
            ("Schema drift", render_html_table(dq["families"]["schema_drift"], dq_cols, empty_text="No drift.")),
            ("Model drift", render_html_table(dq["families"]["model_drift"], dq_cols, empty_text="Models stable.")),
            ("Data quality - failing on %d+ of the last 7 days" % RECURRING_MIN_DAYS,
             render_html_table(dq["recurring"], empty_text="None.")),
            ("Row count reconciliation - outside tolerance",
             render_html_table(report["reconciliation"]["outside_tolerance"], recon_cols, empty_text="All hops reconcile.")),
            ("SLA breaches", render_html_table(report["sla_breaches"], sla_cols, empty_text="No breaches.")),
        ]
        body = format_alert_body("Store Analytics daily audit - business date %s" % report["business_date"],
                                 "%d job(s) ran for this business date." % jobs["total"], sections)
        return body.replace("<h3", banner + "<h3", 1)

    def export(self, report, html):
        from store_analytics.common.hdfs_utils import HdfsClient

        directory = self.paths.export_dir("audit_report", self.run_date)
        stem = "audit_report_%s" % compact(self.run_date)
        client = HdfsClient(self.config, dry_run=self.dry_run)
        client.write_text("%s/%s.html" % (directory, stem), html)
        client.write_text("%s/%s.json" % (directory, stem), json.dumps(report, indent=2, default=str))
        return directory

    def execute(self):
        report = self.build_report()
        self.report = report
        html = self.render_html(report)
        directory = self.export(report, html)
        emailed = False
        if self.param("send_email", default=True, cast=bool):
            recipients = self.param("recipients", cast=list) or self.config.get_list("alerting.default_recipients")
            attachments = []
            if report["dq"]["failing"]:
                attachments.append(("dq_findings_%s.csv" % compact(self.run_date), rows_to_csv(report["dq"]["failing"])))
            emailed = AlertManager(self.config, dry_run=self.dry_run).send_email(
                "[%s] Daily audit report %s" % (report["rag"], self.run_date_str), html, recipients,
                attachments=attachments)
        return OrderedDict([
            ("rag", report["rag"]),
            ("jobs", report["jobs"]["total"]),
            ("jobs_not_successful", len(report["jobs"]["not_successful"])),
            ("dq_failing_rules", len(report["dq"]["failing"])),
            ("stale_tables", len(report["dq"]["families"]["freshness"])),
            ("model_drift_findings", len(report["dq"]["families"]["model_drift"])),
            ("dq_blocking_rules", len(report["dq"]["blocking_rules"])),
            ("recon_outside_tolerance", len(report["reconciliation"]["outside_tolerance"])),
            ("sla_breaches", len(report["sla_breaches"])),
            ("emailed", emailed),
            ("export_dir", directory),
        ])


if __name__ == "__main__":
    import sys
    sys.exit(AuditReportJob.main())
