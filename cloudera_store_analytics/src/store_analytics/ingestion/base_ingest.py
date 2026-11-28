"""
Template for the file-based ingest jobs (landing -> synth_raw).

``BaseFileIngestJob.execute()`` runs these steps for every batch of a feed (one batch per
day; clickstream has one per delivery hour):

1. **validate** the landing directory (file names, dates, control record, MD5, volume)
   with :class:`~store_analytics.ingestion.file_landing_validator.LandingValidator`;
2. **read** the landed files with Spark in the feed's format (``read_landing``):
   delimited / quoted CSV / JSON lines / Avro / fixed width, always PERMISSIVE with a
   ``_corrupt_record`` column so one broken line never fails the read;
3. **validate records** (``validate_records``): the generic rules (malformed record,
   required columns) plus the feed's ``feed_rules()``; the first failing rule becomes the
   record's ``reject_reason``;
4. write the invalid records to ``/data/synthmart/reject/<feed>/<yyyymmdd>/records/`` and
   fail when the reject rate exceeds ``max_reject_pct``;
5. **publish** to the raw partition directory - ``move`` keeps the landed files byte for
   byte (staging re-applies the rules), ``rewrite`` writes only the valid records
   (JSON feeds with broken lines, see feeds.yaml); originals are copied to the archive;
6. register the partition (``hive_utils.add_partition``), drop ``_SUCCESS`` into it;
7. write ``_INGEST_STATS.json`` next to the control file (read by the row-count reconciler);
8. ``post_ingest_checks()`` hook for feed-level checks (orphans, completeness).

Nothing is moved before the reject-rate check passes, so a failed run can simply be
re-run once the source team re-delivers.  A re-run replaces the files of the earlier load
in the raw partition directory.
"""
import collections
import datetime
import json
import logging
import os
import posixpath

from store_analytics.common import hdfs_utils
from store_analytics.common import hive_utils
from store_analytics.common.constants import STATUS_PARTIAL
from store_analytics.common.exceptions import DataQualityError, JobExecutionError, LandingFileError
from store_analytics.common.hdfs_utils import HdfsClient
from store_analytics.common.job_base import SparkJob
from store_analytics.ingestion.feed_registry import get_feed_spec
from store_analytics.ingestion.file_landing_validator import SEVERITY_WARN, LandingValidator

LOG = logging.getLogger(__name__)

CORRUPT_COLUMN = "_corrupt_record"
SOURCE_FILE_COLUMN = "_source_file"
REJECT_REASON_COLUMN = "reject_reason"
REASON_MALFORMED = "MALFORMED_RECORD"
REASON_MISSING_PREFIX = "MISSING_"
#: validation codes that ``--param force=true`` downgrades to warnings (re-delivery not possible)
FORCEABLE_CODES = ("RECORD_COUNT_MISMATCH", "MD5_MISMATCH", "CONTROL_MISSING", "LOW_VOLUME",
                   "CONTROL_ZERO_RECORDS", "HEADER_MISMATCH")
REWRITE_PART_PREFIX = "valid"

IngestBatch = collections.namedtuple("IngestBatch", "label hour")


# ---------------------------------------------------------------------------------------------
# column predicates used by the record rules (True = invalid)
# ---------------------------------------------------------------------------------------------
def _F():
    from pyspark.sql import functions as F
    return F


def col_of(column):
    F = _F()
    return F.col(column) if isinstance(column, str) else column


def is_blank(column):
    F = _F()
    c = col_of(column)
    return c.isNull() | (F.trim(c.cast("string")) == "")


def invalid_pattern(column, regex, optional=False):
    """Value not fully matching ``regex``; blanks are invalid unless ``optional``."""
    F = _F()
    c = col_of(column)
    mismatch = ~F.coalesce(c.cast("string").rlike("^(?:%s)$" % regex), F.lit(False))
    return (~is_blank(c) & mismatch) if optional else (is_blank(c) | mismatch)


def invalid_number(column, optional=False, allow_negative=True):
    F = _F()
    c = col_of(column)
    as_double = F.trim(c.cast("string")).cast("double")
    bad = as_double.isNull()
    if not allow_negative:
        bad = bad | (as_double < 0)
    return (~is_blank(c) & bad) if optional else (is_blank(c) | bad)


def invalid_int(column, optional=False, allow_negative=True):
    F = _F()
    c = col_of(column)
    text = F.trim(c.cast("string"))
    bad = ~F.coalesce(text.rlike(r"^[-+]?\d+$" if allow_negative else r"^\+?\d+$"), F.lit(False))
    return (~is_blank(c) & bad) if optional else (is_blank(c) | bad)


def invalid_date(column, fmt="yyyy-MM-dd", optional=False):
    F = _F()
    c = col_of(column)
    bad = F.to_date(F.trim(c.cast("string")), fmt).isNull()
    return (~is_blank(c) & bad) if optional else (is_blank(c) | bad)


def invalid_timestamp(column, fmt="yyyy-MM-dd HH:mm:ss", optional=False):
    F = _F()
    c = col_of(column)
    bad = F.to_timestamp(F.trim(c.cast("string")), fmt).isNull()
    return (~is_blank(c) & bad) if optional else (is_blank(c) | bad)


def invalid_iso_timestamp(column, optional=False):
    """ISO-8601 UTC strings as sent by the web platforms (``2024-01-15T09:17:41.000Z``)."""
    return invalid_pattern(column, r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d{1,6})?(Z|[+-]\d{2}:?\d{2})",
                           optional=optional)


def iso_to_timestamp(column):
    """Parse ``2024-01-15T09:17:41.000Z`` into a timestamp (UTC session time zone assumed)."""
    F = _F()
    c = col_of(column)
    cleaned = F.regexp_replace(F.regexp_replace(c, "T", " "), r"(\.\d+)?(Z|[+-]\d{2}:?\d{2})$", "")
    return F.to_timestamp(cleaned, "yyyy-MM-dd HH:mm:ss")


def not_in(column, values, optional=False):
    F = _F()
    c = col_of(column)
    bad = ~F.coalesce(F.trim(c.cast("string")).isin(list(values)), F.lit(False))
    return (~is_blank(c) & bad) if optional else (is_blank(c) | bad)


def invalid_flag(column, optional=True):
    return not_in(column, ("Y", "N"), optional=optional)


# ---------------------------------------------------------------------------------------------
# ingest statistics
# ---------------------------------------------------------------------------------------------
class IngestStats(object):
    """Counters of one batch; serialised into ``_INGEST_STATS.json``."""

    def __init__(self, feed, feed_code, ingest_date, run_id, hour=None):
        self.feed = feed
        self.feed_code = feed_code
        self.ingest_date = ingest_date
        self.hour = hour
        self.run_id = run_id
        self.files_landed = []
        self.files_unexpected = []
        self.records_read = 0
        self.records_valid = 0
        self.records_rejected = 0
        self.rejects_by_reason = collections.OrderedDict()
        self.control_record_count = None
        self.control_md5 = None
        self.computed_md5 = None
        self.validator_record_count = None
        self.publish_mode = None
        self.raw_partition_dir = None
        self.partition_spec = None
        self.archive_dir = None
        self.reject_dir = None
        self.bytes_landed = 0
        self.warnings = []
        self.extra = collections.OrderedDict()
        self.started_ts = datetime.datetime.utcnow()
        self.finished_ts = None

    @property
    def reject_pct(self):
        if not self.records_read:
            return 0.0
        return round(100.0 * self.records_rejected / self.records_read, 4)

    @property
    def md5_verified(self):
        return self.control_md5 is not None and self.control_md5 == self.computed_md5

    def finish(self):
        self.finished_ts = datetime.datetime.utcnow()
        return self

    def to_dict(self):
        return collections.OrderedDict([
            ("feed", self.feed),
            ("feed_code", self.feed_code),
            ("ingest_date", str(self.ingest_date)),
            ("hour", self.hour),
            ("run_id", self.run_id),
            ("files", list(self.files_landed)),
            ("unexpected_files", list(self.files_unexpected)),
            ("bytes_landed", self.bytes_landed),
            ("records_read", self.records_read),
            ("records_loaded", self.records_valid),
            ("records_rejected", self.records_rejected),
            ("reject_pct", self.reject_pct),
            ("rejects_by_reason", dict(self.rejects_by_reason)),
            ("control_record_count", self.control_record_count),
            ("validator_record_count", self.validator_record_count),
            ("md5_verified", self.md5_verified),
            ("publish_mode", self.publish_mode),
            ("raw_partition_dir", self.raw_partition_dir),
            ("partition_spec", dict(self.partition_spec or {})),
            ("archive_dir", self.archive_dir),
            ("reject_dir", self.reject_dir),
            ("warnings", list(self.warnings)),
            ("extra", dict(self.extra)),
            ("started_ts", self.started_ts.strftime("%Y-%m-%d %H:%M:%S")),
            ("finished_ts", self.finished_ts.strftime("%Y-%m-%d %H:%M:%S") if self.finished_ts else None),
        ])


# ---------------------------------------------------------------------------------------------
# the template job
# ---------------------------------------------------------------------------------------------
class BaseFileIngestJob(SparkJob):
    """Landing -> raw for one file feed; subclasses set ``feed_name`` and the lineage."""

    feed_name = None
    spark_profile = "small"
    #: (column, start (1-based), length) for fixed-width feeds
    fixed_width_layout = ()

    def __init__(self, spark, config, run_date, dry_run=False, params=None):
        super(BaseFileIngestJob, self).__init__(spark, config, run_date, dry_run=dry_run, params=params)
        if not self.feed_name:
            raise JobExecutionError("%s must define feed_name" % type(self).__name__, job_name=self.job_name)
        self.feed_spec = get_feed_spec(self.feed_name, self.config)
        if self.feed_spec.has_header and not self.feed_spec.get("expected_columns"):
            self.feed_spec.extra["expected_columns"] = self.raw_columns()
        self.hdfs = HdfsClient(self.config, dry_run=self.dry_run)
        self.validator = LandingValidator(self.config, self.hdfs, paths=self.paths)
        self.ingest_date = self.param("ingest_date", self.run_date, cast=datetime.date)
        self.partial_reasons = []
        self.batch_stats = []

    # -- configuration helpers -------------------------------------------------------------
    def setting(self, key, default=None):
        value = self.config.get("ingestion.%s" % key)
        return default if value is None else value

    def raw_columns(self):
        from store_analytics.common.schema_registry import column_names
        return list(column_names(self.feed_spec.raw_table, include_partitions=False))

    def raw_schema(self):
        from store_analytics.common.schema_registry import get_table_schema
        return get_table_schema(self.feed_spec.raw_table, include_partitions=False)

    def landing_root(self):
        return self.param("landing_root")

    def spark_path(self, hdfs_path):
        """URI Spark reads/writes for an HDFS path (local mirror for smoke runs)."""
        local_root = self.param("local_fs_root") or self.setting("local_fs_root")
        if local_root:
            return "file://" + os.path.abspath(str(local_root)).rstrip("/") + "/" + str(hdfs_path).lstrip("/")
        return self.paths.qualify(hdfs_path)

    def _hdfs_copy(self, source, target):
        self.hdfs.history.append("cp %s %s" % (source, target))
        if self.dry_run:
            self.logger.info("[dry-run] hdfs cp %s %s", source, target)
            return
        hdfs_utils.run_hdfs_command(["dfs", "-cp", "-f", source, target], config=self.config)

    # -- batches -----------------------------------------------------------------------------
    def plan_batches(self):
        """One batch per run; hourly feeds override this."""
        return [IngestBatch(self.ingest_date.strftime("%Y-%m-%d"), None)]

    # -- template ----------------------------------------------------------------------------
    def execute(self):
        batches = self.plan_batches()
        if not batches:
            if self.feed_spec.optional or self.param("allow_empty", False, cast=bool):
                return self.skip("no %s deliveries for %s" % (self.feed_name, self.ingest_date))
            raise LandingFileError("no %s deliveries for %s" % (self.feed_name, self.ingest_date),
                                   feed=self.feed_name)
        loaded = []
        for batch in batches:
            stats = self.ingest_batch(batch)
            if stats is not None:
                loaded.append(stats)
                self.batch_stats.append(stats)
        if not loaded:
            return self.skip("no %s files for %s" % (self.feed_name, self.ingest_date))
        return self.summarize(loaded)

    def summarize(self, loaded):
        metrics = collections.OrderedDict([
            ("feed", self.feed_name),
            ("ingest_date", self.ingest_date.strftime("%Y-%m-%d")),
            ("batches", len(loaded)),
            ("files_loaded", sum(len(s.files_landed) for s in loaded)),
            ("files_unexpected", sum(len(s.files_unexpected) for s in loaded)),
            ("records_read", sum(s.records_read for s in loaded)),
            ("records_loaded", sum(s.records_valid for s in loaded)),
            ("records_rejected", sum(s.records_rejected for s in loaded)),
            ("publish_mode", ",".join(sorted(set(s.publish_mode for s in loaded if s.publish_mode)))),
            ("raw_partitions", [s.raw_partition_dir for s in loaded]),
        ])
        read = metrics["records_read"]
        metrics["reject_pct"] = round(100.0 * metrics["records_rejected"] / read, 4) if read else 0.0
        reasons = collections.Counter()
        for stats in loaded:
            reasons.update(stats.rejects_by_reason)
            for key, value in stats.extra.items():
                if key.endswith("_pct") and isinstance(value, (int, float)):
                    metrics[key] = max(metrics.get(key, 0.0), value)  # worst batch, not a sum
                elif isinstance(value, (int, float)) and not isinstance(value, bool):
                    metrics[key] = metrics.get(key, 0) + value
                else:
                    metrics[key] = value
        if reasons:
            metrics["rejects_by_reason"] = dict(reasons)
        if self.partial_reasons:
            metrics["status"] = STATUS_PARTIAL
            metrics["partial_reason"] = "; ".join(self.partial_reasons)
        return metrics

    def warn_partial(self, stats, message):
        """Feed-level problem that does not stop the load but must be visible (PARTIAL)."""
        self.logger.warning("%s: %s", self.feed_name, message)
        stats.warnings.append(message)
        self.partial_reasons.append(message)

    def ingest_batch(self, batch):
        spec = self.feed_spec
        stats = IngestStats(spec.name, spec.feed_code, self.ingest_date, self.run_id, hour=batch.hour)
        report = self.validator.validate(spec, self.ingest_date, hour=batch.hour, landing_root=self.landing_root())
        self._apply_force(report)
        if not report.files:
            if spec.optional or self.param("allow_empty", False, cast=bool):
                self.logger.info("No %s files for %s; nothing to ingest", spec.name, batch.label)
                return None
            report.raise_for_errors()
        report.raise_for_errors()

        stats.files_landed = [f.name for f in report.files]
        stats.files_unexpected = [posixpath.basename(p) for p in report.unexpected_files]
        stats.bytes_landed = report.total_bytes
        stats.validator_record_count = report.record_count
        stats.computed_md5 = report.md5
        if report.control is not None:
            stats.control_record_count = report.control.record_count
            stats.control_md5 = report.control.md5
        for issue in report.warnings:
            stats.warnings.append("%s: %s" % (issue.code, issue.message))

        frame = self.persist(self.read_landing(report.file_paths))
        valid, rejects = self.validate_records(frame, batch)
        valid = self.persist(valid)
        stats.records_read = frame.count()
        stats.records_valid = valid.count()
        stats.records_rejected = stats.records_read - stats.records_valid
        if report.record_count is not None and report.record_count != stats.records_read \
                and spec.file_format in ("delimited", "csv_quoted", "json"):
            self.warn_partial(stats, "Spark read %d records, the files hold %d lines (embedded line breaks?)"
                              % (stats.records_read, report.record_count))
        if stats.records_rejected:
            stats.rejects_by_reason = self.reject_breakdown(rejects)
            stats.reject_dir = self.write_rejects(rejects, batch)
        self.check_reject_rate(stats)

        stats.extra.update(self.post_read_checks(valid, stats, batch) or {})
        raw_dir = self.raw_partition_dir(batch)
        stats.raw_partition_dir = raw_dir
        stats.partition_spec = spec.partition_spec(self.ingest_date, hour=batch.hour)
        stats.publish_mode = spec.resolve_publish_mode(stats.records_rejected)
        self.move_unexpected(report.unexpected_files)
        self.publish(report.file_paths, valid, raw_dir, stats, batch)
        self.register_partition(stats.partition_spec, raw_dir)
        stats.extra.update(self.post_ingest_checks(valid, stats, batch) or {})
        self.write_ingest_stats(stats.finish())
        self.logger.info("Ingested %s %s: %d read, %d loaded, %d rejected (%s) -> %s", spec.name, batch.label,
                         stats.records_read, stats.records_valid, stats.records_rejected, stats.publish_mode, raw_dir)
        return stats

    def _apply_force(self, report):
        if not self.param("force", False, cast=bool):
            return
        downgraded = []
        for index, issue in enumerate(report.issues):
            if issue.severity == "ERROR" and issue.code in FORCEABLE_CODES:
                report.issues[index] = issue._replace(severity=SEVERITY_WARN,
                                                      message=issue.message + " (forced)")
                downgraded.append(issue.code)
        if downgraded:
            self.logger.warning("force=true: loading %s despite %s", self.feed_name, ", ".join(downgraded))

    # -- reading ------------------------------------------------------------------------------
    def read_landing(self, hdfs_paths):
        """DataFrame of the landed records plus ``_corrupt_record`` and ``_source_file``."""
        F = _F()
        paths = [self.spark_path(p) for p in hdfs_paths]
        fmt = self.feed_spec.file_format
        readers = {
            "delimited": self._read_delimited,
            "csv_quoted": self._read_csv_quoted,
            "json": self._read_json,
            "avro": self._read_avro,
            "fixed_width": self._read_fixed_width,
        }
        frame = readers[fmt](paths)
        if CORRUPT_COLUMN not in frame.columns:
            frame = frame.withColumn(CORRUPT_COLUMN, F.lit(None).cast("string"))
        return frame.withColumn(SOURCE_FILE_COLUMN, F.input_file_name())

    def _schema_with_corrupt(self):
        from pyspark.sql.types import StringType, StructField, StructType
        schema = self.raw_schema()
        return StructType(list(schema.fields) + [StructField(CORRUPT_COLUMN, StringType(), True)])

    def _csv_reader(self):
        return (self.spark.read.schema(self._schema_with_corrupt())
                .option("header", "true" if self.feed_spec.has_header else "false")
                .option("mode", "PERMISSIVE")
                .option("columnNameOfCorruptRecord", CORRUPT_COLUMN)
                .option("ignoreLeadingWhiteSpace", "false")
                .option("ignoreTrailingWhiteSpace", "false"))

    def _read_delimited(self, paths):
        # StoreLine / CRM exports never quote; a stray '"' in a name must stay part of the value
        return (self._csv_reader().option("sep", self.feed_spec.delimiter)
                .option("quote", "\u0000").csv(paths))

    def _read_csv_quoted(self, paths):
        # OpenCSV style: fields quoted with '"', embedded quotes doubled ("")
        return (self._csv_reader().option("sep", self.feed_spec.delimiter or ",")
                .option("quote", '"').option("escape", '"').csv(paths))

    def _read_json(self, paths):
        return (self.spark.read.schema(self._schema_with_corrupt())
                .option("mode", "PERMISSIVE")
                .option("columnNameOfCorruptRecord", CORRUPT_COLUMN)
                .json(paths))

    def _read_avro(self, paths):
        if all(p.endswith(".json") for p in paths):
            self.logger.info("%s delivered as JSON-encoded records (dev sample); reading as JSON lines",
                             self.feed_name)
            return self._read_json(paths)
        errors = []
        for fmt in self.feed_spec.get("avro_formats") or ("com.databricks.spark.avro", "avro"):
            try:
                frame = self.spark.read.format(fmt).load(paths)
                self.logger.info("Read %s with the %s data source", self.feed_name, fmt)
                return frame
            except Exception as exc:  # pylint: disable=broad-except
                errors.append("%s: %s" % (fmt, str(exc).splitlines()[0] if str(exc) else type(exc).__name__))
        raise JobExecutionError("no Avro data source available for %s (%s)" % (self.feed_name, "; ".join(errors)),
                                job_name=self.job_name, run_id=self.run_id)

    def _read_fixed_width(self, paths):
        F = _F()
        if not self.fixed_width_layout:
            raise JobExecutionError("%s has no fixed_width_layout" % type(self).__name__, job_name=self.job_name)
        length = int(self.feed_spec.get("record_length") or
                     sum(width for _, _, width in self.fixed_width_layout))
        lines = self.spark.read.text(paths).where(F.trim(F.col("value")) != "")
        columns = [F.trim(F.substring(F.col("value"), start, width)).alias(name)
                   for name, start, width in self.fixed_width_layout]
        corrupt = F.when(F.length(F.col("value")) != length, F.col("value")).alias(CORRUPT_COLUMN)
        return lines.select(*(columns + [corrupt]))

    # -- record validation ------------------------------------------------------------------
    def feed_rules(self, frame, batch):
        """``[(reject_code, invalid_condition_column), ...]`` of the feed; overridden."""
        return []

    def record_rules(self, frame, batch):
        rules = [(REASON_MALFORMED, _F().col(CORRUPT_COLUMN).isNotNull())]
        for column in self.feed_spec.required_columns:
            if column in frame.columns:
                rules.append((REASON_MISSING_PREFIX + column.upper(), is_blank(column)))
        rules.extend(self.feed_rules(frame, batch))
        return rules

    def validate_records(self, frame, batch=None):
        """Split ``frame`` into ``(valid, rejects)``; rejects carry ``reject_reason``."""
        F = _F()
        rules = self.record_rules(frame, batch)
        if not rules:
            return frame, frame.limit(0).withColumn(REJECT_REASON_COLUMN, F.lit(None).cast("string"))
        reason = F.coalesce(*[F.when(condition, F.lit(code)) for code, condition in rules])
        flagged = frame.withColumn(REJECT_REASON_COLUMN, reason)
        valid = flagged.where(F.col(REJECT_REASON_COLUMN).isNull()).drop(REJECT_REASON_COLUMN)
        rejects = flagged.where(F.col(REJECT_REASON_COLUMN).isNotNull())
        return valid, rejects

    def reject_breakdown(self, rejects):
        rows = rejects.groupBy(REJECT_REASON_COLUMN).count().collect()
        return collections.OrderedDict(sorted((row[0], int(row[1])) for row in rows))

    def check_reject_rate(self, stats):
        limit = float(self.param("max_reject_pct", self.feed_spec.max_reject_pct, cast=float))
        if stats.records_read and stats.reject_pct > limit:
            raise DataQualityError("%s rejected %d of %d records (%.2f%% > %.2f%%); rejects in %s"
                                   % (self.feed_name, stats.records_rejected, stats.records_read, stats.reject_pct,
                                      limit, stats.reject_dir),
                                   rule_id="INGEST_REJECT_RATE",
                                   details={"feed": self.feed_name, "reasons": dict(stats.rejects_by_reason)})

    def write_rejects(self, rejects, batch):
        """Invalid records as JSON lines below the reject directory; returns the directory."""
        F = _F()
        reject_dir = posixpath.join(self.paths.reject_dir(self.feed_spec.landing_subdir, self.ingest_date), "records")
        if batch is not None and batch.hour is not None:
            reject_dir = posixpath.join(reject_dir, "hour=%s" % batch.hour)
        drop = [c for c in (self.feed_spec.get("reject_drop_columns") or ()) if c in rejects.columns]
        out = rejects.drop(*drop) if drop else rejects
        out = out.withColumn("rejected_ts", F.current_timestamp()).withColumn("run_id", F.lit(self.run_id))
        sample = int(self.setting("reject_sample_size", 20))
        if self.dry_run:
            self.logger.info("[dry-run] would write rejects of %s to %s", self.feed_name, reject_dir)
            return reject_dir
        out.coalesce(1).write.mode("overwrite").json(self.spark_path(reject_dir))
        examples = [row[REJECT_REASON_COLUMN] for row in out.select(REJECT_REASON_COLUMN).limit(sample).collect()]
        self.logger.warning("%s: rejected records written to %s (first reasons: %s)", self.feed_name, reject_dir,
                            ", ".join(sorted(set(examples))))
        return reject_dir

    # -- hooks ------------------------------------------------------------------------------
    def post_read_checks(self, valid, stats, batch):
        """Feed checks on the valid records before publishing; may raise to stop the load."""
        return {}

    def post_ingest_checks(self, valid, stats, batch):
        """Feed checks after the partition is registered (orphans, completeness)."""
        return {}

    # -- publishing ---------------------------------------------------------------------------
    def raw_partition_dir(self, batch):
        return self.paths.raw_partition_dir(self.feed_name, self.ingest_date, hour=batch.hour,
                                            partition_col=self.feed_spec.partition_column)

    def move_unexpected(self, unexpected):
        if not unexpected:
            return
        target = posixpath.join(self.paths.reject_dir(self.feed_spec.landing_subdir, self.ingest_date), "unexpected")
        self.logger.warning("Moving %d unexpected file(s) of %s to %s", len(unexpected), self.feed_name, target)
        if self.setting("fail_on_unexpected_files", False):
            raise LandingFileError("unexpected files in the %s landing directory" % self.feed_name,
                                   feed=self.feed_name, path=unexpected[0])
        self.hdfs.move_into(unexpected, target)

    def _clear_previous_load(self, raw_dir):
        """Remove files of an earlier load of the same partition (re-runs)."""
        removed = 0
        for path in self.hdfs.list_files(raw_dir):
            name = posixpath.basename(path)
            if self.feed_spec.matches(name) or name.startswith("%s_%s" % (self.feed_spec.feed_code,
                                                                           REWRITE_PART_PREFIX)):
                self.hdfs.rm(path, skip_trash=True)
                removed += 1
        if removed:
            self.logger.warning("Replaced %d file(s) of an earlier %s load in %s", removed, self.feed_name, raw_dir)
        return removed

    def publish(self, landing_paths, valid, raw_dir, stats, batch):
        archive_dir = self.paths.archive_dir(self.feed_spec.landing_subdir, self.ingest_date)
        self.hdfs.mkdir(raw_dir)
        self._clear_previous_load(raw_dir)
        if stats.publish_mode == "rewrite":
            self.rewrite_valid_records(valid, raw_dir, batch)
            self.hdfs.move_into(landing_paths, archive_dir)
            stats.archive_dir = archive_dir
        else:
            if self.feed_spec.archive_after_load:
                self.hdfs.mkdir(archive_dir)
                for path in landing_paths:
                    self._hdfs_copy(path, posixpath.join(archive_dir, posixpath.basename(path)))
                stats.archive_dir = archive_dir
            self.hdfs.move_into(landing_paths, raw_dir)
        if self.setting("write_raw_success_marker", True):
            self.hdfs.touchz(posixpath.join(raw_dir, "_SUCCESS"))

    def rewrite_valid_records(self, valid, raw_dir, batch):
        """Write only the valid records into ``raw_dir`` in the feed's landing format."""
        tmp_dir = posixpath.join(self.paths.tmp_dir(self.job_name, self.run_id), batch.hour or "day")
        columns = self.raw_columns()
        out = valid.select(*columns)
        if self.dry_run:
            self.logger.info("[dry-run] would rewrite valid %s records into %s", self.feed_name, raw_dir)
            return []
        self.write_rewrite_output(out.coalesce(int(self.param("output_files", 1, cast=int))),
                                  self.spark_path(tmp_dir))
        stamp = self.ingest_date.strftime("%Y%m%d") + ("_%s" % batch.hour if batch.hour else "")
        moved = []
        for index, part in enumerate(p for p in self.hdfs.list_files(tmp_dir) if posixpath.basename(p).startswith("part-")):
            suffix = posixpath.basename(part).split(".", 1)[1] if "." in posixpath.basename(part) else "dat"
            target = posixpath.join(raw_dir, "%s_%s_%s_%05d.%s" % (self.feed_spec.feed_code, REWRITE_PART_PREFIX,
                                                                  stamp, index, suffix))
            self.hdfs.mv(part, target)
            moved.append(target)
        self.hdfs.rm(tmp_dir, recursive=True, skip_trash=True, missing_ok=True)
        return moved

    def write_rewrite_output(self, out, uri):
        """Write the valid records in the raw table's storage format (JSON lines / delimited)."""
        writer = out.write.mode("overwrite")
        if self.feed_spec.compression == "gzip":
            writer = writer.option("compression", "gzip")
        if self.feed_spec.file_format == "json":
            writer.json(uri)
        else:
            writer.option("sep", self.feed_spec.delimiter or "|").option("header", "true").csv(uri)

    def register_partition(self, partition_spec, raw_dir):
        if self.dry_run:
            self.logger.info("[dry-run] would register %s %s", self.feed_spec.raw_table, dict(partition_spec))
            return None
        try:
            return hive_utils.add_partition(self.spark, self.feed_spec.raw_table, partition_spec,
                                            location=self.paths.qualify(raw_dir))
        except Exception as exc:
            raise JobExecutionError("files of %s are in %s but the partition could not be registered (%s); "
                                    "run the register_partitions step to recover" % (self.feed_name, raw_dir, exc),
                                    job_name=self.job_name, run_id=self.run_id)

    def write_ingest_stats(self, stats):
        """``_INGEST_STATS.json`` in the control directory; hourly feeds keep one entry per hour."""
        path = self.paths.ingest_stats_file(self.feed_name, self.ingest_date)
        payload = stats.to_dict()
        if stats.hour is not None:
            existing = {}
            if not self.dry_run and self.hdfs.exists(path):
                try:
                    existing = json.loads(self.hdfs.cat(path))
                except ValueError:
                    self.logger.warning("Ignoring unreadable %s", path)
            hours = existing.get("hours", {}) if isinstance(existing, dict) else {}
            hours[stats.hour] = payload
            payload = collections.OrderedDict([
                ("feed", self.feed_name), ("ingest_date", str(self.ingest_date)), ("hours", hours),
                ("records_read", sum(h.get("records_read", 0) for h in hours.values())),
                ("records_loaded", sum(h.get("records_loaded", 0) for h in hours.values())),
                ("records_rejected", sum(h.get("records_rejected", 0) for h in hours.values())),
            ])
        self.hdfs.write_text(path, json.dumps(payload, indent=2, default=str))
        return path
