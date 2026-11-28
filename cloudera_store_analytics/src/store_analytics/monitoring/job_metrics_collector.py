"""
Job runtime metrics (job ``dq_job_metrics``).

``JobMetricsCollector`` turns ``synth_audit.job_run_log`` into per-job and per-pipeline
figures for one business date:

* final status, attempts, duration and rows written (``rows_written.<table>`` audit metrics);
* trailing 28-day p50 / p90 duration of successful runs and runtime regressions
  (duration above ``regression_factor`` x p90 and at least ``regression_min_minutes`` longer);
* optionally YARN memory / vcore hours of each run's application (``--param include_yarn=true``).

``JobMetricsJob`` publishes the figures to Graphite (Grafana "Store Analytics - Batch"
dashboard), exports them as JSON to ``/data/synthmart/exports/job_metrics/<yyyymmdd>/`` for the
capacity planning sheet and posts regressions to the team chat.
"""
from collections import OrderedDict

from store_analytics.common.constants import STATUS_FAILED, STATUS_PARTIAL, STATUS_SKIPPED, STATUS_SUCCESS
from store_analytics.common.date_utils import add_days, compact, format_date
from store_analytics.common.job_base import SparkJob
from store_analytics.common.metrics_publisher import MetricsPublisher
from store_analytics.common.table_registry import Tables

BASELINE_DAYS = 28
REGRESSION_FACTOR = 1.5
REGRESSION_MIN_MINUTES = 10
#: run_dt is the UTC start date; runs for business date D start on D+1 (and D+2 for re-runs)
RUN_DT_SPREAD_DAYS = 3


def _int(value, default=0):
    try:
        return int(float(value))
    except (TypeError, ValueError):
        return default


def rows_written(metrics):
    """Sum of the ``rows_written.<table>`` audit metrics of one run."""
    return sum(_int(v) for k, v in (metrics or {}).items() if str(k).startswith("rows_written."))


class JobMetricsCollector(object):
    """Aggregates job_run_log for one business date (see module docstring)."""

    def __init__(self, spark, config, read_table_fn=None, yarn_monitor=None):
        self.spark = spark
        self.config = config
        self.read_table_fn = read_table_fn or (lambda name, flt=None: spark.table(name).where(flt) if flt
                                               else spark.table(name))
        self.yarn_monitor = yarn_monitor

    def final_runs(self, first_date, last_date):
        """Final record of every run whose business date is in ``[first_date, last_date]``."""
        from pyspark.sql import Window
        from pyspark.sql import functions as F

        condition = "run_dt BETWEEN '%s' AND '%s'" % (format_date(first_date),
                                                       format_date(add_days(last_date, RUN_DT_SPREAD_DAYS)))
        log = (self.read_table_fn(Tables.AUDIT_JOB_RUN_LOG, condition)
               .where(F.col("run_date").between(format_date(first_date), format_date(last_date))))
        latest = Window.partitionBy("run_id").orderBy(F.col("load_ts").desc())
        return log.withColumn("_rn", F.row_number().over(latest)).where(F.col("_rn") == 1).drop("_rn")

    def daily_summary(self, run_date):
        """One dict per job for ``run_date``: latest attempt + attempt count."""
        from pyspark.sql import Window
        from pyspark.sql import functions as F

        runs = self.final_runs(run_date, run_date)
        attempts = runs.groupBy("job_name").agg(
            F.count(F.lit(1)).alias("attempts"),
            F.sum(F.when(F.col("status") == STATUS_FAILED, 1).otherwise(0)).alias("failed_attempts"))
        newest = Window.partitionBy("job_name").orderBy(F.col("start_ts").desc())
        rows = (runs.withColumn("_rn", F.row_number().over(newest)).where(F.col("_rn") == 1)
                .join(attempts, "job_name", "left")
                .select("job_name", "pipeline", "status", "start_ts", "end_ts", "duration_sec", "metrics",
                        "yarn_app_id", "attempts", "failed_attempts", "run_id")
                .orderBy("pipeline", "job_name").collect())
        summary = []
        for row in rows:
            record = OrderedDict([
                ("job_name", row["job_name"]), ("pipeline", row["pipeline"]), ("status", row["status"]),
                ("start_ts", row["start_ts"]), ("end_ts", row["end_ts"]),
                ("duration_sec", _int(row["duration_sec"], None) if row["duration_sec"] is not None else None),
                ("attempts", int(row["attempts"] or 0)), ("failed_attempts", int(row["failed_attempts"] or 0)),
                ("rows_written", rows_written(row["metrics"])), ("yarn_app_id", row["yarn_app_id"]),
                ("run_id", row["run_id"]),
            ])
            summary.append(record)
        return summary

    def runtime_baselines(self, run_date, days=BASELINE_DAYS):
        """``{job_name: {"p50_sec", "p90_sec", "runs"}}`` over the trailing window (excl. run_date)."""
        from pyspark.sql import functions as F

        runs = (self.final_runs(add_days(run_date, -days), add_days(run_date, -1))
                .where(F.col("status") == STATUS_SUCCESS).where(F.col("duration_sec").isNotNull()))
        rows = (runs.groupBy("job_name")
                .agg(F.expr("percentile_approx(duration_sec, 0.5)").alias("p50_sec"),
                     F.expr("percentile_approx(duration_sec, 0.9)").alias("p90_sec"),
                     F.count(F.lit(1)).alias("runs"))
                .collect())
        return dict((row["job_name"], OrderedDict([("p50_sec", _int(row["p50_sec"])),
                                                   ("p90_sec", _int(row["p90_sec"])),
                                                   ("runs", int(row["runs"]))])) for row in rows)

    @staticmethod
    def detect_regressions(summary, baselines, factor=REGRESSION_FACTOR, min_minutes=REGRESSION_MIN_MINUTES,
                           min_baseline_runs=5):
        regressions = []
        for record in summary:
            baseline = baselines.get(record["job_name"])
            duration = record["duration_sec"]
            if not baseline or duration is None or baseline["runs"] < min_baseline_runs:
                continue
            p90 = baseline["p90_sec"]
            if duration > factor * p90 and duration - p90 >= min_minutes * 60:
                regressions.append(OrderedDict([
                    ("job_name", record["job_name"]), ("pipeline", record["pipeline"]),
                    ("duration_min", round(duration / 60.0, 1)), ("p90_min", round(p90 / 60.0, 1)),
                    ("ratio", round(duration / float(p90), 2) if p90 else None),
                ]))
        return regressions

    @staticmethod
    def pipeline_rollup(summary):
        rollup = OrderedDict()
        for record in summary:
            name = record["pipeline"] or "unknown"
            entry = rollup.setdefault(name, OrderedDict([
                ("jobs", 0), ("succeeded", 0), ("failed", 0), ("partial", 0), ("skipped", 0), ("running", 0),
                ("first_start_ts", None), ("last_end_ts", None), ("rows_written", 0)]))
            entry["jobs"] += 1
            status = record["status"]
            key = {STATUS_SUCCESS: "succeeded", STATUS_FAILED: "failed", STATUS_PARTIAL: "partial",
                   STATUS_SKIPPED: "skipped"}.get(status, "running")
            entry[key] += 1
            entry["rows_written"] += record["rows_written"]
            if record["start_ts"] and (entry["first_start_ts"] is None or record["start_ts"] < entry["first_start_ts"]):
                entry["first_start_ts"] = record["start_ts"]
            if record["end_ts"] and (entry["last_end_ts"] is None or record["end_ts"] > entry["last_end_ts"]):
                entry["last_end_ts"] = record["end_ts"]
        for entry in rollup.values():
            if entry["first_start_ts"] and entry["last_end_ts"]:
                entry["wall_clock_min"] = round((entry["last_end_ts"] - entry["first_start_ts"]).total_seconds()
                                                / 60.0, 1)
        return rollup

    def attach_yarn_usage(self, summary):
        """Add memory_gb_hours / vcore_hours from the ResourceManager (best effort)."""
        if self.yarn_monitor is None:
            return 0
        found = 0
        for record in summary:
            app_id = record.get("yarn_app_id")
            if not app_id:
                continue
            try:
                usage = self.yarn_monitor.app_resource_usage(app_id)
            except Exception as exc:  # pylint: disable=broad-except
                usage = None
                record["yarn_error"] = str(exc)[:200]
            if usage:
                record["memory_gb_hours"] = usage["memory_gb_hours"]
                record["vcore_hours"] = usage["vcore_hours"]
                found += 1
        return found

    @staticmethod
    def publish(publisher, run_date, summary, rollup):
        for record in summary:
            base = "batch.jobs.%s" % record["job_name"]
            if record["duration_sec"] is not None:
                publisher.gauge(base + ".duration_seconds", record["duration_sec"])
            publisher.gauge(base + ".attempts", record["attempts"])
            publisher.gauge(base + ".rows_written", record["rows_written"])
            publisher.gauge(base + ".success", 1 if record["status"] == STATUS_SUCCESS else 0)
            if record.get("memory_gb_hours") is not None:
                publisher.gauge(base + ".memory_gb_hours", record["memory_gb_hours"])
        for name, entry in rollup.items():
            base = "batch.pipelines.%s" % name
            for key in ("jobs", "succeeded", "failed", "partial", "rows_written"):
                publisher.gauge("%s.%s" % (base, key), entry[key])
            if entry.get("wall_clock_min") is not None:
                publisher.gauge(base + ".wall_clock_minutes", entry["wall_clock_min"])
        return publisher.flush()


class JobMetricsJob(SparkJob):
    """Publish per-job runtime metrics for a business date and flag runtime regressions."""

    job_name = "dq_job_metrics"
    pipeline = "data_quality"
    input_tables = (Tables.AUDIT_JOB_RUN_LOG,)
    output_tables = ()
    output_paths = ("hdfs:/data/synthmart/exports/job_metrics",)
    spark_profile = "small"

    def execute(self):
        yarn = None
        if self.param("include_yarn", default=False, cast=bool):
            from store_analytics.monitoring.yarn_app_monitor import YarnAppMonitor
            yarn = YarnAppMonitor(self.config)
        collector = JobMetricsCollector(self.spark, self.config, read_table_fn=self.read_table, yarn_monitor=yarn)
        summary = collector.daily_summary(self.run_date)
        if not summary:
            return self.skip("no job runs recorded for %s" % self.run_date_str)
        baselines = collector.runtime_baselines(self.run_date, self.param("baseline_days", BASELINE_DAYS, cast=int))
        regressions = collector.detect_regressions(
            summary, baselines, factor=self.param("regression_factor", REGRESSION_FACTOR, cast=float),
            min_minutes=self.param("regression_min_minutes", REGRESSION_MIN_MINUTES, cast=int))
        yarn_found = collector.attach_yarn_usage(summary)
        rollup = collector.pipeline_rollup(summary)
        sent = collector.publish(MetricsPublisher(self.config, dry_run=self.dry_run), self.run_date, summary,
                                 rollup)
        export_path = self.export(summary, rollup, regressions, baselines)
        if regressions:
            self.notify(regressions)
        return OrderedDict([
            ("jobs", len(summary)),
            ("pipelines", len(rollup)),
            ("failed_jobs", sum(1 for r in summary if r["status"] == STATUS_FAILED)),
            ("retried_jobs", sum(1 for r in summary if r["attempts"] > 1)),
            ("regressions", len(regressions)),
            ("graphite_lines", sent),
            ("yarn_apps_resolved", yarn_found),
            ("export_path", export_path),
        ])

    def export(self, summary, rollup, regressions, baselines):
        from store_analytics.common.hdfs_utils import HdfsClient

        path = "%s/job_metrics_%s.json" % (self.paths.export_dir("job_metrics", self.run_date), compact(self.run_date))
        payload = OrderedDict([
            ("business_date", self.run_date_str), ("generated_by", self.run_id), ("jobs", summary),
            ("pipelines", rollup), ("regressions", regressions),
            ("baselines", dict((k, v) for k, v in baselines.items() if k in set(r["job_name"] for r in summary))),
        ])
        HdfsClient(self.config, dry_run=self.dry_run).write_json(path, payload)
        return path

    def notify(self, regressions):
        lines = ["Runtime regressions for %s:" % self.run_date_str]
        for item in regressions:
            lines.append("- %s (%s): %.1f min vs p90 %.1f min (x%s)" % (item["job_name"], item["pipeline"],
                                                                     item["duration_min"], item["p90_min"],
                                                                     item["ratio"]))
        from store_analytics.monitoring.alerting import AlertManager
        AlertManager(self.config, dry_run=self.dry_run).notify(
            "INFO", "Batch runtime regressions %s" % self.run_date_str, "<br/>".join(lines))


if __name__ == "__main__":
    import sys
    sys.exit(JobMetricsJob.main())
