"""
Pipeline SLA monitoring (job ``dq_sla``).

Compares the job runs recorded in ``synth_audit.job_run_log`` for a business date with the
agreements in config/sla.yaml and records every breach in ``synth_audit.sla_breach_log``.

Breach types (``sla_type``):

``LATE_START``  first job of the pipeline started after ``expected_start`` (+ grace)
``LATE_END``    the pipeline finished after ``expected_end`` (+ grace), or had not finished
                when the check ran after the deadline (``actual_ts`` NULL)
``NOT_RUN``     a listed job has no run at all although the deadline has passed
``JOB_FAILED``  the latest attempt of a listed job ended FAILED
``DURATION``    first start to last end above ``max_duration_minutes`` (pipeline), or a single
                job above ``sla.jobs.<job>.max_duration_minutes``

The job runs every 30 minutes from the DQ coordinator between 03:00 and 15:00 UTC, so a
breach is detected many times; ``breach_id`` is derived from (sla_dt, pipeline, job,
sla_type) and breaches already present in the log are neither re-inserted nor re-alerted.

``sla_breach_log`` is a Hive ACID (transactional ORC, bucketed) table.  Spark 2.4 cannot
write ACID tables, so new breaches are inserted through beeline; ticket_ref / resolved_flag
are maintained by the on-call engineers with UPDATE statements and purged by
sql/maintenance/audit_retention_purge.hql.

Parameters: ``as_of_ts`` ('YYYY-MM-DD HH:MM:SS', default now) for re-checks of a past day,
``pipelines`` (comma list), ``notify`` (default true).
"""
import datetime
import os
import tempfile
import uuid
from collections import OrderedDict

from store_analytics.common.constants import STATUS_FAILED, STATUS_PARTIAL, STATUS_RUNNING, STATUS_SUCCESS
from store_analytics.common.date_utils import (
    add_days,
    format_date,
    is_fiscal_period_end,
    is_month_end,
    is_week_end,
    utc_now,
)
from store_analytics.common.exceptions import ConfigError, ExternalCommandError
from store_analytics.common.job_base import SparkJob
from store_analytics.common.table_registry import Tables

BREACH_TABLE = Tables.AUDIT_SLA_BREACH_LOG
SLA_TYPES = ("LATE_START", "LATE_END", "NOT_RUN", "JOB_FAILED", "DURATION")
CHANNELS_BY_SEVERITY = {"CRITICAL": ["EMAIL", "PAGERDUTY"], "WARN": ["EMAIL"], "INFO": ["WEBHOOK"]}
SCHEDULES = ("daily", "weekly", "period_end", "monthly")
TS_FMT = "%Y-%m-%d %H:%M:%S"
BREACH_COLUMNS = ("breach_id", "pipeline", "job_name", "sla_type", "expected_ts", "actual_ts", "delay_minutes",
                  "severity", "notified_channels", "ticket_ref", "resolved_flag", "load_ts")


def parse_hhmm(value, key="expected_start"):
    """``"06:30"`` -> ``datetime.time(6, 30)``."""
    try:
        hours, minutes = str(value).strip().split(":")
        return datetime.time(int(hours), int(minutes))
    except (ValueError, AttributeError):
        raise ConfigError("sla time %r is not HH:MM" % (value,), key="sla.%s" % key)


def schedule_applies(schedule, run_date):
    """True when a pipeline with ``schedule`` is expected to run for ``run_date``."""
    schedule = (schedule or "daily").lower()
    if schedule not in SCHEDULES:
        raise ConfigError("unknown SLA schedule %r (use %s)" % (schedule, ", ".join(SCHEDULES)),
                          key="sla.pipelines.schedule")
    if schedule == "weekly":
        return is_week_end(run_date)
    if schedule == "period_end":
        return is_fiscal_period_end(run_date)
    if schedule == "monthly":
        return is_month_end(run_date)
    return True


def deadlines(spec, run_date, default_offset=1):
    """``(start_deadline, end_deadline)`` as naive UTC datetimes for one pipeline spec."""
    offset = int(spec.get("day_offset", default_offset))
    day = add_days(run_date, offset)
    start = datetime.datetime.combine(day, parse_hhmm(spec.get("expected_start", "00:00")))
    end_time = parse_hhmm(spec.get("expected_end", "23:59"), "expected_end")
    end = datetime.datetime.combine(day, end_time)
    if end <= start:
        end += datetime.timedelta(days=1)
    return start, end


def make_breach_id(sla_dt, pipeline, job_name, sla_type):
    seed = "synthmart-sla/%s/%s/%s/%s" % (sla_dt, pipeline, job_name or "*", sla_type)
    return uuid.uuid5(uuid.NAMESPACE_URL, seed).hex


def minutes_between(later, earlier):
    if later is None or earlier is None:
        return None
    return int(round((later - earlier).total_seconds() / 60.0))


def hive_literal(value):
    """Render a Python value as a HiveQL literal for the breach INSERT."""
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (int, float)):
        return str(value)
    if isinstance(value, datetime.datetime):
        return "CAST('%s' AS TIMESTAMP)" % value.strftime(TS_FMT)
    if isinstance(value, (list, tuple)):
        return "array(%s)" % ", ".join(hive_literal(str(v)) for v in value)
    return "'%s'" % str(value).replace("\\", "\\\\").replace("'", "\\'")


def build_breach_insert_sql(breaches, sla_dt, table=BREACH_TABLE):
    """HiveQL inserting ``breaches`` into the ACID breach log (one statement).

    Hive 2.1 only accepts constants in ``INSERT ... VALUES`` - no ``array()`` for
    notified_channels - so the rows are a UNION ALL of FROM-less SELECTs.
    """
    if not breaches:
        return None
    selects = []
    for breach in breaches:
        values = []
        for column in BREACH_COLUMNS:
            value = breach.get(column)
            if column in ("expected_ts", "actual_ts", "load_ts") and value is None:
                values.append("CAST(NULL AS TIMESTAMP)")
            elif column == "delay_minutes" and value is None:
                values.append("CAST(NULL AS INT)")
            elif column == "ticket_ref" and value is None:
                values.append("CAST(NULL AS STRING)")
            else:
                values.append(hive_literal(value))
        selects.append("SELECT " + ", ".join(values))
    return ("SET hive.support.concurrency=true;\n"
            "SET hive.txn.manager=org.apache.hadoop.hive.ql.lockmgr.DbTxnManager;\n"
            "INSERT INTO TABLE %s PARTITION (sla_dt='%s')\n%s;\n"
            % (table, sla_dt, "\nUNION ALL\n".join(selects)))


class SlaMonitorJob(SparkJob):
    """Detect SLA breaches for a business date and log them to synth_audit.sla_breach_log."""

    job_name = "dq_sla"
    pipeline = "data_quality"
    input_tables = (Tables.AUDIT_JOB_RUN_LOG, Tables.AUDIT_SLA_BREACH_LOG)
    output_tables = (Tables.AUDIT_SLA_BREACH_LOG,)
    spark_profile = "small"

    def __init__(self, spark, config, run_date, dry_run=False, params=None):
        super(SlaMonitorJob, self).__init__(spark, config, run_date, dry_run=dry_run, params=params)
        self.sla = self.config.get("sla") or {}
        self.breaches = []
        self._alerts = None

    # ------------------------------------------------------------------------------------
    # inputs
    # ------------------------------------------------------------------------------------
    def as_of(self):
        value = self.param("as_of_ts")
        if value:
            return datetime.datetime.strptime(str(value), TS_FMT)
        return utc_now()

    def pipeline_specs(self):
        pipelines = self.sla.get("pipelines") or {}
        if not pipelines:
            raise ConfigError("sla.pipelines is empty; is config/sla.yaml deployed?", key="sla.pipelines")
        wanted = self.param("pipelines", cast=list)
        specs = OrderedDict()
        for name, spec in pipelines.items():
            if wanted and name not in wanted:
                continue
            if not schedule_applies(spec.get("schedule"), self.run_date):
                self.logger.debug("SLA %s (%s) does not apply to %s", name, spec.get("schedule"), self.run_date_str)
                continue
            specs[name] = spec
        return specs

    def latest_runs(self):
        """``{job_name: run dict}``: final record of the latest attempt per job for the date."""
        from pyspark.sql import Window
        from pyspark.sql import functions as F

        window_end = format_date(add_days(self.run_date, 3))
        log = (self.read_table(Tables.AUDIT_JOB_RUN_LOG, self.partition_range_filter("run_dt", self.run_date,
                                                                                    window_end))
               .where(F.col("run_date") == self.run_date_str))
        per_run = Window.partitionBy("run_id").orderBy(F.col("load_ts").desc())
        final = log.withColumn("_rn", F.row_number().over(per_run)).where(F.col("_rn") == 1).drop("_rn")
        per_job = Window.partitionBy("job_name").orderBy(F.col("start_ts").desc())
        latest = final.withColumn("_rn", F.row_number().over(per_job)).where(F.col("_rn") == 1)
        first_start = final.groupBy("job_name").agg(F.min("start_ts").alias("first_start_ts"),
                                                    F.count(F.lit(1)).alias("attempts"))
        rows = (latest.join(first_start, "job_name", "left")
                .select("job_name", "run_id", "status", "start_ts", "end_ts", "duration_sec", "first_start_ts",
                        "attempts", "error_message").collect())
        return dict((row["job_name"], row.asDict()) for row in rows)

    def existing_breach_ids(self):
        from store_analytics.common import hive_utils

        query = "SELECT breach_id FROM %s WHERE sla_dt = '%s'" % (BREACH_TABLE, self.run_date_str)
        try:
            rows = hive_utils.beeline_query(query, config=self.config)
        except (ExternalCommandError, OSError) as exc:
            self.logger.warning("Could not read existing breaches through beeline (%s); "
                                "every breach found is treated as new", exc)
            return set()
        return set(row.get("breach_id") for row in rows if row.get("breach_id"))

    # ------------------------------------------------------------------------------------
    # evaluation
    # ------------------------------------------------------------------------------------
    def _breach(self, pipeline, job_name, sla_type, expected_ts, actual_ts, severity, as_of, detail):
        reference = actual_ts if actual_ts is not None else as_of
        breach = OrderedDict([
            ("breach_id", make_breach_id(self.run_date_str, pipeline, job_name, sla_type)),
            ("pipeline", pipeline), ("job_name", job_name), ("sla_type", sla_type),
            ("expected_ts", expected_ts), ("actual_ts", actual_ts),
            ("delay_minutes", minutes_between(reference, expected_ts)),
            ("severity", severity), ("notified_channels", ["LOG"]), ("ticket_ref", None),
            ("resolved_flag", False), ("load_ts", None), ("detail", detail),
        ])
        self.logger.warning("SLA breach %s %s/%s expected %s actual %s (%s)", sla_type, pipeline, job_name or "*",
                            expected_ts, actual_ts or "-", detail)
        return breach

    def evaluate_pipeline(self, name, spec, runs, as_of):
        grace = datetime.timedelta(minutes=int(self.sla.get("grace_minutes", 0) or 0))
        severity = str(spec.get("severity", "WARN")).upper()
        start_deadline, end_deadline = deadlines(spec, self.run_date, int(self.sla.get("default_day_offset", 1)))
        jobs = list(spec.get("jobs") or [])
        found = []
        if as_of < start_deadline + grace:
            self.logger.info("SLA %s: before the start deadline %s, nothing to check", name, start_deadline)
            return found
        present = [runs[j] for j in jobs if j in runs]
        starts = [r["first_start_ts"] or r["start_ts"] for r in present if r.get("start_ts")]
        first_start = min(starts) if starts else None

        if first_start is not None and first_start > start_deadline + grace:
            found.append(self._breach(name, None, "LATE_START", start_deadline, first_start, severity, as_of,
                                      "first job started %d min late" % minutes_between(first_start,
                                                                                        start_deadline)))
        past_end = as_of > end_deadline + grace
        for job in jobs:
            run = runs.get(job)
            if run is None:
                if past_end:
                    found.append(self._breach(name, job, "NOT_RUN", end_deadline, None, severity, as_of,
                                              "no run recorded for %s" % self.run_date_str))
            elif run["status"] == STATUS_FAILED:
                found.append(self._breach(name, job, "JOB_FAILED", end_deadline, run.get("end_ts"), severity, as_of,
                                          (run.get("error_message") or "failed")[:200]))

        finished = [r for r in present if r["status"] in (STATUS_SUCCESS, STATUS_PARTIAL, "SKIPPED")]
        complete = len(finished) == len(jobs) and jobs
        last_end = max(r["end_ts"] for r in finished if r.get("end_ts")) if finished else None
        if complete and last_end is not None and last_end > end_deadline + grace:
            found.append(self._breach(name, None, "LATE_END", end_deadline, last_end, severity, as_of,
                                      "finished %d min late" % minutes_between(last_end, end_deadline)))
        elif not complete and past_end and present:
            running = [r["job_name"] for r in present if r["status"] == STATUS_RUNNING]
            found.append(self._breach(name, None, "LATE_END", end_deadline, None, severity, as_of,
                                      "not complete at %s (running: %s)" % (as_of.strftime(TS_FMT),
                                                                            ", ".join(running) or "none")))
        max_duration = spec.get("max_duration_minutes")
        if max_duration and first_start is not None:
            span_end = last_end if complete and last_end is not None else (as_of if past_end else None)
            span = minutes_between(span_end, first_start)
            if span is not None and span > int(max_duration):
                found.append(self._breach(name, None, "DURATION", first_start + datetime.timedelta(
                    minutes=int(max_duration)), span_end if complete else None, severity, as_of,
                    "ran %d min, limit %s" % (span, max_duration)))
        return found

    def evaluate_job_durations(self, runs, as_of, pipeline_of):
        found = []
        restricted = bool(self.param("pipelines"))
        for job, limits in (self.sla.get("jobs") or {}).items():
            if restricted and job not in pipeline_of:
                continue
            run = runs.get(job)
            limit = (limits or {}).get("max_duration_minutes")
            if run is None or not limit or run.get("start_ts") is None or run["start_ts"] > as_of:
                continue
            end = run.get("end_ts") or (as_of if run["status"] == STATUS_RUNNING else None)
            if end is not None and end > as_of:
                end = as_of   # re-check of a past day: judge the run as it stood at as_of_ts
            minutes = minutes_between(end, run["start_ts"])
            if minutes is not None and minutes > int(limit):
                pipeline = pipeline_of.get(job, "-")
                severity = "WARN" if pipeline_of.get(job) else "INFO"
                found.append(self._breach(pipeline, job, "DURATION",
                                          run["start_ts"] + datetime.timedelta(minutes=int(limit)),
                                          run.get("end_ts"), severity, as_of,
                                          "job ran %d min, limit %s" % (minutes, limit)))
        return found

    def evaluate(self, runs, as_of):
        specs = self.pipeline_specs()
        breaches = []
        pipeline_of = {}
        for name, spec in specs.items():
            for job in spec.get("jobs") or []:
                pipeline_of.setdefault(job, name)
            breaches.extend(self.evaluate_pipeline(name, spec, runs, as_of))
        breaches.extend(self.evaluate_job_durations(runs, as_of, pipeline_of))
        unique = OrderedDict()
        for breach in breaches:
            unique.setdefault(breach["breach_id"], breach)
        return list(unique.values())

    # ------------------------------------------------------------------------------------
    # notification and persistence
    # ------------------------------------------------------------------------------------
    @property
    def alerts(self):
        if self._alerts is None:
            from store_analytics.monitoring.alerting import AlertManager
            self._alerts = AlertManager(self.config, dry_run=self.dry_run)
        return self._alerts

    def notify(self, breaches):
        from store_analytics.monitoring.alerting import format_alert_body, render_html_table

        by_pipeline = OrderedDict()
        for breach in breaches:
            by_pipeline.setdefault((breach["pipeline"], breach["severity"]), []).append(breach)
        columns = ("sla_type", "job_name", "expected_ts", "actual_ts", "delay_minutes", "detail")
        for (pipeline, severity), items in by_pipeline.items():
            subject = "SLA %s %s: %s" % (pipeline, self.run_date_str,
                                        ", ".join(sorted(set(b["sla_type"] for b in items))))
            body = format_alert_body("SLA breach - pipeline %s, business date %s" % (pipeline, self.run_date_str),
                                     "%d breach(es) detected by %s." % (len(items), self.run_id),
                                     [("Breaches", render_html_table(items, columns))])
            delivered = self.alerts.notify(severity, subject, body)
            channels = CHANNELS_BY_SEVERITY.get(severity, ["EMAIL"]) if delivered else ["LOG"]
            for breach in items:
                breach["notified_channels"] = list(channels)

    def insert_breaches(self, breaches):
        from store_analytics.common import hive_utils

        now = utc_now()
        for breach in breaches:
            breach["load_ts"] = now
        sql = build_breach_insert_sql(breaches, self.run_date_str)
        if self.dry_run:
            self.logger.info("[dry-run] would insert %d breach(es):\n%s", len(breaches), sql)
            return sql
        fd, path = tempfile.mkstemp(prefix="sla_breaches_%s_" % self.run_date_str.replace("-", ""), suffix=".hql")
        try:
            with os.fdopen(fd, "w") as handle:
                handle.write(sql)
            hive_utils.run_beeline(sql_file=path, config=self.config)
        finally:
            try:
                os.remove(path)
            except OSError:
                pass
        self.logger.info("Inserted %d breach(es) into %s", len(breaches), BREACH_TABLE)
        return sql

    def execute(self):
        as_of = self.as_of()
        if as_of.date() < self.run_date:
            return self.skip("as_of %s is before the business date" % as_of)
        runs = self.latest_runs()
        breaches = self.evaluate(runs, as_of)
        known = self.existing_breach_ids() if breaches else set()
        new = [b for b in breaches if b["breach_id"] not in known]
        if new and self.param("notify", default=True, cast=bool):
            self.notify(new)
        if new:
            self.insert_breaches(new)
        self.breaches = new
        metrics = OrderedDict([
            ("as_of_ts", as_of.strftime(TS_FMT)),
            ("jobs_seen", len(runs)),
            ("breaches_found", len(breaches)),
            ("breaches_new", len(new)),
            ("breaches_known", len(breaches) - len(new)),
        ])
        for sla_type in SLA_TYPES:
            metrics["breaches.%s" % sla_type.lower()] = sum(1 for b in breaches if b["sla_type"] == sla_type)
        critical = [b for b in new if b["severity"] == "CRITICAL"]
        if critical:
            metrics["status"] = STATUS_PARTIAL
            metrics["partial_reason"] = "%d new CRITICAL SLA breach(es)" % len(critical)
        return metrics


if __name__ == "__main__":
    import sys
    sys.exit(SlaMonitorJob.main())
