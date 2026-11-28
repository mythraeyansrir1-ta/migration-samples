"""
Job run audit trail (``synth_audit.job_run_log``).

Every SparkJob run appends two rows: one with status RUNNING when it starts and one with
the final status (SUCCESS / PARTIAL / SKIPPED / FAILED) when it ends.  The table is a
plain external Parquet table partitioned by ``run_dt`` (the UTC date the run started), so
rows are never updated; readers take the latest ``load_ts`` per ``run_id``
(monitoring.sla_monitor, monitoring.job_metrics_collector, scripts/replay_failed_partitions.py).

Audit problems must not fail a load unless ``audit.fail_job_on_audit_error`` is set.  When
the insert fails the record is spooled as a JSON line under ``audit.spool_dir`` and can be
replayed later with :meth:`AuditLogger.replay_spool`.
"""
import datetime
import getpass
import importlib
import io
import json
import logging
import os
import re
import uuid
import xml.etree.ElementTree as ElementTree
from collections import OrderedDict

from store_analytics.common.constants import STATUS_FAILED, STATUS_PARTIAL, STATUS_RUNNING, STATUS_SUCCESS
from store_analytics.common.date_utils import compact, format_date, parse_date, utc_now
from store_analytics.common.exceptions import JobExecutionError

LOGGER = logging.getLogger(__name__)

DEFAULT_AUDIT_TABLE = "synth_audit.job_run_log"
PARTITION_COLUMN = "run_dt"
AUDIT_COLUMNS = (
    ("run_id", "string"),
    ("job_name", "string"),
    ("pipeline", "string"),
    ("env", "string"),
    ("status", "string"),
    ("run_date", "string"),
    ("start_ts", "timestamp"),
    ("end_ts", "timestamp"),
    ("duration_sec", "bigint"),
    ("input_tables", "array<string>"),
    ("output_tables", "array<string>"),
    ("metrics", "map<string,string>"),
    ("error_message", "string"),
    ("yarn_app_id", "string"),
    ("oozie_workflow_id", "string"),
    ("submitted_by", "string"),
    ("load_ts", "timestamp"),
)
MAX_ERROR_LENGTH = 4000
MAX_METRIC_VALUE_LENGTH = 1000
MAX_METRIC_KEYS = 200

_SLUG_RE = re.compile(r"[^A-Za-z0-9_]+")


# ---------------------------------------------------------------------------------------
# Identifiers and runtime context
# ---------------------------------------------------------------------------------------
def new_run_id(job_name, run_date):
    """``build_fact_sales-20240115-20240116T021503-3fa9c2d1`` (job, business date, UTC start, random)."""
    job = _SLUG_RE.sub("_", str(job_name or "job")).strip("_") or "job"
    stamp = utc_now().strftime("%Y%m%dT%H%M%S")
    return "{}-{}-{}-{}".format(job, compact(run_date), stamp, uuid.uuid4().hex[:8])


def current_yarn_app_id(spark):
    """YARN application id of the running session (``local-...`` in local mode), or None."""
    if spark is None:
        return None
    try:
        return spark.sparkContext.applicationId
    except Exception as exc:  # pylint: disable=broad-except
        LOGGER.debug("No application id available: %s", exc)
        return None


def oozie_workflow_id():
    """Oozie workflow id of the launching action, or None outside Oozie.

    The shell actions export ``OOZIE_WORKFLOW_ID`` (``${wf:id()}``); java/spark launchers
    expose the action configuration through ``OOZIE_ACTION_CONF_XML`` instead.
    """
    explicit = os.environ.get("OOZIE_WORKFLOW_ID") or os.environ.get("OOZIE_WF_ID")
    if explicit:
        return explicit.strip()
    conf_xml = os.environ.get("OOZIE_ACTION_CONF_XML")
    if not conf_xml or not os.path.isfile(conf_xml):
        return None
    try:
        root = ElementTree.parse(conf_xml).getroot()
    except (ElementTree.ParseError, IOError, OSError) as exc:
        LOGGER.debug("Could not parse %s: %s", conf_xml, exc)
        return None
    for prop in root.iter("property"):
        if (prop.findtext("name") or "").strip() == "oozie.job.id":
            return (prop.findtext("value") or "").strip() or None
    return None


def submitted_by():
    for name in ("SA_SUBMITTED_BY", "HADOOP_USER_NAME"):
        if os.environ.get(name):
            return os.environ[name]
    try:
        return getpass.getuser()
    except Exception:  # pylint: disable=broad-except
        return "unknown"


# ---------------------------------------------------------------------------------------
# Record helpers
# ---------------------------------------------------------------------------------------
def _metric_text(value):
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, float):
        return repr(round(value, 6))
    if isinstance(value, datetime.datetime):
        return value.strftime("%Y-%m-%d %H:%M:%S")
    if isinstance(value, datetime.date):
        return value.isoformat()
    if isinstance(value, (list, tuple, set)):
        items = sorted(value, key=str) if isinstance(value, set) else list(value)
        return json.dumps(items, default=str)
    return str(value)


def metrics_to_map(metrics, prefix=""):
    """Flatten nested metrics into ``map<string,string>`` (dotted keys, None values dropped)."""
    flat = OrderedDict()

    def walk(node, path):
        for key, value in node.items():
            name = "{}.{}".format(path, key) if path else str(key)
            if isinstance(value, dict):
                walk(value, name)
            elif value is not None:
                text = _metric_text(value)
                if len(text) > MAX_METRIC_VALUE_LENGTH:
                    text = text[: MAX_METRIC_VALUE_LENGTH - 3] + "..."
                flat[name] = text

    walk(metrics or {}, prefix)
    if len(flat) > MAX_METRIC_KEYS:
        LOGGER.warning("Audit metrics truncated from %d to %d keys", len(flat), MAX_METRIC_KEYS)
        flat = OrderedDict(list(flat.items())[:MAX_METRIC_KEYS])
    return flat


def audit_schema():
    """StructType of the audit table including the ``run_dt`` partition column (last)."""
    from pyspark.sql import types as T
    simple = {"string": T.StringType(), "timestamp": T.TimestampType(), "bigint": T.LongType()}
    fields = []
    for name, type_name in AUDIT_COLUMNS:
        if type_name == "array<string>":
            data_type = T.ArrayType(T.StringType())
        elif type_name == "map<string,string>":
            data_type = T.MapType(T.StringType(), T.StringType())
        else:
            data_type = simple[type_name]
        fields.append(T.StructField(name, data_type, True))
    fields.append(T.StructField(PARTITION_COLUMN, T.StringType(), True))
    return T.StructType(fields)


class AuditLogger(object):
    """Writes job lifecycle records; a no-op logger (log lines only) when ``audit.enabled`` is false."""

    def __init__(self, spark, config=None, dry_run=False):
        self.spark = spark
        self.config = config
        self.dry_run = bool(dry_run)
        self.enabled = bool(self._config("audit.enabled", True))
        self.table = self._config("audit.table", DEFAULT_AUDIT_TABLE) or DEFAULT_AUDIT_TABLE
        self.fail_on_error = bool(self._config("audit.fail_job_on_audit_error", False))
        self.env = getattr(config, "env", None) or self._config("env", "dev")
        staging = self._config("paths.local_staging_dir", "/var/tmp/synthmart")
        self.spool_dir = self._config("audit.spool_dir") or os.path.join(staging, "audit_spool")
        self.records = []
        self._runs = {}

    def _config(self, key, default=None):
        if self.config is None:
            return default
        if isinstance(self.config, dict):
            node = self.config
            for part in key.split("."):
                if not isinstance(node, dict) or part not in node:
                    return default
                node = node[part]
            return node
        return self.config.get(key, default)

    # -- lifecycle -------------------------------------------------------------------
    def start(self, job_name, pipeline, run_date, input_tables=(), output_tables=(), run_id=None):
        """Record a RUNNING row and remember the run; returns the run id."""
        run_id = run_id or new_run_id(job_name, run_date)
        start_ts = utc_now()
        self._runs[run_id] = {
            "job_name": job_name,
            "pipeline": pipeline,
            "run_date": run_date,
            "start_ts": start_ts,
            "input_tables": list(input_tables or ()),
            "output_tables": list(output_tables or ()),
        }
        record = self.build_record(run_id, job_name, pipeline, run_date, STATUS_RUNNING, start_ts=start_ts,
                                   input_tables=input_tables, output_tables=output_tables)
        self._write(record)
        return run_id

    def finish(self, run_id, status, metrics=None, error_message=None):
        """Record the final status of ``run_id``; returns the record written."""
        context = self._runs.pop(run_id, None)
        if context is None:
            LOGGER.warning("Audit finish for unknown run_id %s; writing a standalone record", run_id)
            context = {"job_name": run_id.split("-", 1)[0], "pipeline": None, "run_date": None,
                       "start_ts": None, "input_tables": [], "output_tables": []}
        record = self.build_record(run_id, context["job_name"], context["pipeline"], context["run_date"], status,
                                   start_ts=context["start_ts"], end_ts=utc_now(),
                                   input_tables=context["input_tables"], output_tables=context["output_tables"],
                                   metrics=metrics, error_message=error_message)
        self._write(record)
        return record

    def build_record(self, run_id, job_name, pipeline, run_date, status, start_ts=None, end_ts=None,
                     input_tables=(), output_tables=(), metrics=None, error_message=None):
        """Audit row as an ordered dict in table column order (``run_dt`` last)."""
        start_ts = start_ts or utc_now()
        duration = int(round((end_ts - start_ts).total_seconds())) if end_ts is not None else None
        if error_message and len(error_message) > MAX_ERROR_LENGTH:
            error_message = error_message[: MAX_ERROR_LENGTH - 3] + "..."
        record = OrderedDict()
        record["run_id"] = run_id
        record["job_name"] = job_name
        record["pipeline"] = pipeline
        record["env"] = self.env
        record["status"] = status
        record["run_date"] = format_date(run_date) if run_date is not None else None
        record["start_ts"] = start_ts
        record["end_ts"] = end_ts
        record["duration_sec"] = duration
        record["input_tables"] = [str(name) for name in (input_tables or ())]
        record["output_tables"] = [str(name) for name in (output_tables or ())]
        record["metrics"] = dict(metrics_to_map(metrics))
        record["error_message"] = error_message
        record["yarn_app_id"] = current_yarn_app_id(self.spark)
        record["oozie_workflow_id"] = oozie_workflow_id()
        record["submitted_by"] = submitted_by()
        record["load_ts"] = utc_now()
        record[PARTITION_COLUMN] = start_ts.strftime("%Y-%m-%d")
        return record

    # -- persistence -------------------------------------------------------------------
    def _write(self, record):
        self.records.append(record)
        if not self.enabled or self.dry_run:
            LOGGER.info("Audit %s (%s): %s %s %s", "dry-run" if self.dry_run else "disabled", record["run_id"],
                        record["job_name"], record["status"], record["metrics"] or "")
            return False
        try:
            self._insert([record])
        except Exception as exc:  # pylint: disable=broad-except
            LOGGER.warning("Could not write audit record %s (%s) to %s: %s", record["run_id"], record["status"],
                           self.table, exc)
            self._spool(record)
            if self.fail_on_error:
                raise JobExecutionError("audit write to %s failed: %s" % (self.table, exc),
                                        job_name=record["job_name"], run_id=record["run_id"])
            return False
        return True

    def _set_partition_conf(self):
        try:
            hive_utils = importlib.import_module("store_analytics.common.hive_utils")
            hive_utils.set_dynamic_partition_conf(self.spark, self.config)
            return
        except ImportError:
            LOGGER.debug("hive_utils not deployed; setting dynamic partition properties directly")
        except Exception as exc:  # pylint: disable=broad-except
            LOGGER.debug("set_dynamic_partition_conf failed (%s); setting properties directly", exc)
        self.spark.conf.set("hive.exec.dynamic.partition", "true")
        self.spark.conf.set("hive.exec.dynamic.partition.mode", "nonstrict")

    def _insert(self, records):
        schema = audit_schema()
        rows = [tuple(record.get(field.name) for field in schema.fields) for record in records]
        frame = self.spark.createDataFrame(rows, schema)
        self._set_partition_conf()
        target_columns = self.spark.table(self.table).columns
        # insertInto is positional: line the frame up with the table definition first
        frame.select(*target_columns).write.insertInto(self.table, overwrite=False)

    def _spool(self, record):
        try:
            if not os.path.isdir(self.spool_dir):
                os.makedirs(self.spool_dir)
            path = os.path.join(self.spool_dir, "job_run_log_{}.jsonl".format(record[PARTITION_COLUMN]))
            with io.open(path, "a", encoding="utf-8") as handle:
                handle.write(json.dumps(record, default=str, sort_keys=False))
                handle.write("\n")
            LOGGER.warning("Audit record %s spooled to %s", record["run_id"], path)
            return path
        except (IOError, OSError) as exc:
            LOGGER.error("Audit record %s lost: cannot spool to %s: %s", record["run_id"], self.spool_dir, exc)
            return None

    def replay_spool(self, remove=True):
        """Insert spooled records into the audit table; returns the number replayed."""
        if not os.path.isdir(self.spool_dir):
            return 0
        replayed = 0
        for name in sorted(os.listdir(self.spool_dir)):
            if not (name.startswith("job_run_log_") and name.endswith(".jsonl")):
                continue
            path = os.path.join(self.spool_dir, name)
            with io.open(path, "r", encoding="utf-8") as handle:
                records = [self._from_json(line) for line in handle if line.strip()]
            if not records:
                continue
            self._insert(records)
            replayed += len(records)
            LOGGER.info("Replayed %d audit record(s) from %s", len(records), path)
            if remove:
                os.remove(path)
        return replayed

    @staticmethod
    def _from_json(line):
        data = json.loads(line)
        for name in ("start_ts", "end_ts", "load_ts"):
            if data.get(name):
                data[name] = datetime.datetime.strptime(data[name][:19], "%Y-%m-%d %H:%M:%S")
        return data

    # -- queries -------------------------------------------------------------------------
    def last_successful_run(self, job_name, before_date=None):
        """Latest SUCCESS/PARTIAL run of ``job_name`` as a dict (run_id, run_date, end_ts) or None.

        Used by the scoring runner to check that upstream feature jobs ran for the day.
        """
        from pyspark.sql import functions as F
        frame = (self.spark.table(self.table)
                 .where(F.col("job_name") == job_name)
                 .where(F.col("status").isin(STATUS_SUCCESS, STATUS_PARTIAL)))
        if before_date is not None:
            frame = frame.where(F.col("run_date") < format_date(parse_date(before_date)))
        rows = (frame.select("run_id", "run_date", "end_ts")
                .orderBy(F.col("run_date").desc(), F.col("end_ts").desc())
                .limit(1).collect())
        return rows[0].asDict() if rows else None

    def failed_runs(self, run_dt):
        """FAILED final records of one ``run_dt`` partition as a list of dicts."""
        from pyspark.sql import functions as F
        rows = (self.spark.table(self.table)
                .where(F.col(PARTITION_COLUMN) == format_date(run_dt))
                .where(F.col("status") == STATUS_FAILED)
                .select("run_id", "job_name", "run_date", "error_message")
                .collect())
        return [row.asDict() for row in rows]
