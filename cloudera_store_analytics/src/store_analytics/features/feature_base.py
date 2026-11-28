"""
Base class and writer for the synth_features jobs.

``FeatureJob`` adds to :class:`SparkJob`:

* a cadence gate - ``daily`` jobs always run, ``weekly`` jobs only on the fiscal week end
  (Saturday) and ``period_end`` jobs only on the last day of a fiscal period, unless
  ``--param force=true`` or an explicit partition parameter is passed (backfills);
* the snapshot date / partition value of the run (``--param snapshot_date=YYYY-MM-DD``
  re-computes an older snapshot);
* ``conform_to_table`` - casts the built frame to the registered column types, in order;
* validation against features/feature_definitions.py (``features.validation_mode``:
  ``warn`` (default) logs, ``fail`` raises on ERROR issues, ``off`` skips the aggregation);
* :class:`FeatureStoreWriter` - writes the partition through ``SparkJob.write_table`` and a
  metadata JSON to ``/data/synthmart/warehouse/features/_metadata/<table>/<col>=<value>.json``
  that the scoring jobs and the drift monitor read (feature list, row count, validation
  profile, code version, source tables).

Subclasses implement ``build_features()`` returning the partition frame, or override
``execute()`` completely when they write more than one thing.
"""
import collections
import datetime
import json

from store_analytics.common.constants import STATUS_PARTIAL
from store_analytics.common.date_utils import (
    fiscal_period_id,
    format_date,
    is_fiscal_period_end,
    is_week_end,
    parse_date,
    utc_now,
    week_start,
)
from store_analytics.common.exceptions import ConfigError, JobExecutionError
from store_analytics.common.job_base import SparkJob

CADENCE_DAILY = "daily"
CADENCE_WEEKLY = "weekly"
CADENCE_PERIOD_END = "period_end"
CADENCES = (CADENCE_DAILY, CADENCE_WEEKLY, CADENCE_PERIOD_END)

VALIDATION_MODES = ("warn", "fail", "off")
METADATA_VERSION = 2


def conform_to_table(df, table_name, include_partitions=True):
    """Select the table's columns in DDL order, cast to the registered types.

    Columns missing from ``df`` become typed NULLs; extra columns are dropped.  Keeps
    stubbed unit tests and the real ``insertInto`` path seeing identical frames.
    """
    from pyspark.sql import functions as F
    from store_analytics.common.schema_registry import get_table_schema
    schema = get_table_schema(table_name, include_partitions=include_partitions)
    present = dict((c.lower(), c) for c in df.columns)
    exprs = []
    for field in schema.fields:
        source = present.get(field.name.lower())
        if source is None:
            exprs.append(F.lit(None).cast(field.dataType).alias(field.name))
        else:
            exprs.append(F.col("`%s`" % source).cast(field.dataType).alias(field.name))
    return df.select(*exprs)


class FeatureStoreWriter(object):
    """Writes a feature partition and its metadata JSON."""

    def __init__(self, job, hdfs_client=None):
        self.job = job
        self.config = job.config
        self._hdfs = hdfs_client

    @property
    def hdfs(self):
        if self._hdfs is None:
            from store_analytics.common.hdfs_utils import HdfsClient
            self._hdfs = HdfsClient(self.config, dry_run=self.job.dry_run)
        return self._hdfs

    @staticmethod
    def short_name(table_name):
        return str(table_name).split(".", 1)[-1]

    def metadata_path(self, table_name, partition_column, partition_value):
        spec = "%s=%s" % (partition_column, partition_value)
        if self.job.paths is not None and hasattr(self.job.paths, "feature_metadata_file"):
            return self.job.paths.feature_metadata_file(self.short_name(table_name), spec)
        root = self.config.get("hdfs.warehouse_root", "/data/synthmart/warehouse")
        return "%s/features/_metadata/%s/%s.json" % (root.rstrip("/"), self.short_name(table_name), spec)

    def build_metadata(self, table_name, partition_column, partition_value, columns, row_count=None,
                       validation=None, extra=None):
        from store_analytics.features.feature_definitions import specs_for_table
        specs = dict((s.name, s) for s in specs_for_table(table_name))
        features = []
        for name, data_type in columns:
            spec = specs.get(name)
            features.append(collections.OrderedDict([
                ("name", name), ("type", data_type),
                ("description", spec.description if spec else None),
                ("unit", spec.unit if spec else None),
            ]))
        try:
            from store_analytics.version import full_version
            code_version = full_version()
        except ImportError:
            code_version = "unknown"
        metadata = collections.OrderedDict([
            ("metadata_version", METADATA_VERSION),
            ("table", table_name),
            ("partition", collections.OrderedDict([(partition_column, partition_value)])),
            ("job_name", self.job.job_name),
            ("run_id", self.job.run_id),
            ("run_date", self.job.run_date_str),
            ("env", self.job.env),
            ("created_ts", utc_now().strftime("%Y-%m-%dT%H:%M:%SZ")),
            ("code_version", code_version),
            ("source_tables", list(self.job.input_tables)),
            ("row_count", row_count),
            ("features", features),
        ])
        if validation is not None:
            metadata["validation"] = collections.OrderedDict([
                ("summary", validation.summary()),
                ("profile", validation.profile),
            ])
        if extra:
            metadata["extra"] = extra
        return metadata

    def write(self, df, table_name, partition_column, partition_value, row_count=None, validation=None,
              extra=None):
        """Write ``df`` (already conformed) and the metadata; returns the metadata dict."""
        self.job.write_table(df, table_name, mode="overwrite", partition_cols=[partition_column])
        columns = [(f.name, f.dataType.simpleString()) for f in df.schema.fields if f.name != partition_column]
        metadata = self.build_metadata(table_name, partition_column, partition_value, columns, row_count,
                                       validation, extra)
        if not self.config.get_bool("features.write_metadata", True):
            self.job.logger.info("features.write_metadata is off; no metadata for %s", table_name)
            return metadata
        path = self.metadata_path(table_name, partition_column, partition_value)
        try:
            self.hdfs.write_text(path, json.dumps(metadata, indent=2, sort_keys=False, default=str))
            self.job.logger.info("Feature metadata written to %s", path)
            self.job.add_metric("metadata_path", path)
        except Exception as exc:  # pylint: disable=broad-except
            if self.config.get_bool("features.fail_on_metadata_error", False):
                raise
            # the partition is in Hive; scoring falls back to the DDL when the JSON is missing
            self.job.logger.warning("Could not write feature metadata %s: %s", path, exc)
            self.job.increment_metric("metadata_write_failures")
        return metadata

    def read_metadata(self, table_name, partition_column, partition_value):
        path = self.metadata_path(table_name, partition_column, partition_value)
        try:
            return self.hdfs.read_json(path)
        except Exception as exc:  # pylint: disable=broad-except
            self.job.logger.debug("No feature metadata at %s: %s", path, exc)
            return None


class FeatureJob(SparkJob):
    """Template for jobs writing one partition of a synth_features table."""

    feature_table = None
    feature_group = None
    partition_column = "snapshot_dt"
    cadence = CADENCE_DAILY
    key_columns = ("customer_sk",)
    spark_profile = "large"

    def __init__(self, spark, config, run_date, dry_run=False, params=None):
        super(FeatureJob, self).__init__(spark, config, run_date, dry_run=dry_run, params=params)
        if self.cadence not in CADENCES:
            raise ConfigError("%s: unknown cadence %r" % (type(self).__name__, self.cadence))
        self._writer = None
        self.validation_report = None

    # ------------------------------------------------------------------ settings
    def feature_setting(self, key, default=None):
        """``features.<job_name without feat_>.<key>`` then ``features.<key>`` then ``default``."""
        short = self.job_name[len("feat_"):] if self.job_name.startswith("feat_") else self.job_name
        value = self.config.get("features.%s.%s" % (short, key))
        if value is None:
            value = self.config.get("features.%s" % key)
        return default if value is None else value

    def int_setting(self, param_name, config_key, default):
        value = self.param(param_name, cast=int)
        if value is None:
            value = self.feature_setting(config_key, None)
        if value is None:
            value = self.config.get("business.%s" % config_key, default)
        try:
            return int(value)
        except (TypeError, ValueError):
            raise ConfigError("%s: %s must be an integer, got %r" % (self.job_name, param_name, value),
                              key=param_name)

    @property
    def validation_mode(self):
        mode = str(self.param("validation_mode") or self.feature_setting("validation_mode", "warn")).lower()
        if mode not in VALIDATION_MODES:
            raise ConfigError("validation_mode must be one of %s, got %r" % (VALIDATION_MODES, mode),
                              key="validation_mode")
        return mode

    @property
    def writer(self):
        if self._writer is None:
            self._writer = FeatureStoreWriter(self)
        return self._writer

    # ------------------------------------------------------------------ dates
    def snapshot_date(self):
        """Snapshot of the run: ``--param snapshot_date`` or the run date."""
        value = self.param("snapshot_date", cast=datetime.date)
        return value or self.run_date

    def partition_value(self):
        snapshot = self.snapshot_date()
        if self.cadence == CADENCE_WEEKLY:
            return format_date(week_start(snapshot))
        if self.cadence == CADENCE_PERIOD_END:
            return self.param("fiscal_period_id") or fiscal_period_id(snapshot)
        return format_date(snapshot)

    def lookback_start(self, days, as_of=None):
        """First day of a ``days`` long window ending on ``as_of`` (inclusive)."""
        as_of = parse_date(as_of) if as_of is not None else self.snapshot_date()
        return as_of - datetime.timedelta(days=int(days) - 1)

    def range_filter(self, column, start, end):
        return self.partition_range_filter(column, format_date(start), format_date(end))

    # ------------------------------------------------------------------ gate
    def gate(self):
        """Reason to skip this run, or None when it should run."""
        if self.param("force", cast=bool):
            return None
        snapshot = self.snapshot_date()
        if self.cadence == CADENCE_WEEKLY and not is_week_end(snapshot):
            return "%s is not a fiscal week end (Saturday); pass --param force=true to run anyway" % snapshot
        if (self.cadence == CADENCE_PERIOD_END and not self.param("fiscal_period_id")
                and not is_fiscal_period_end(snapshot)):
            return "%s is not a fiscal period end (%s)" % (snapshot, fiscal_period_id(snapshot))
        return None

    # ------------------------------------------------------------------ template
    def build_features(self):
        """Return the feature frame of the partition (without the partition column is fine)."""
        raise NotImplementedError("%s must implement build_features()" % type(self).__name__)

    def feature_specs(self):
        if not self.feature_group:
            return []
        from store_analytics.features.feature_definitions import get_feature_specs
        return get_feature_specs(self.feature_group)

    def validate(self, df):
        mode = self.validation_mode
        if mode == "off":
            self.logger.info("Feature validation disabled for %s", self.feature_table)
            return None
        from store_analytics.features.feature_validation import validate_feature_frame
        report = validate_feature_frame(df, self.feature_specs(), table=self.feature_table,
                                        key_cols=list(self.key_columns),
                                        check_duplicates=bool(self.feature_setting("check_duplicate_keys", True)))
        report.log(self.logger)
        for name, value in report.to_metrics().items():
            self.add_metric(name, value)
        if mode == "fail":
            report.raise_for_errors()
        self.validation_report = report
        return report

    def previous_partition_value(self, partition_value=None):
        """Partition value of the previous run of this cadence (day / week / fiscal period)."""
        value = partition_value or self.partition_value()
        if self.cadence == CADENCE_PERIOD_END:
            from store_analytics.common.date_utils import format_fiscal_period_id, parse_fiscal_period_id, \
                previous_fiscal_period
            year, period = parse_fiscal_period_id(value)
            return format_fiscal_period_id(*previous_fiscal_period(year, period))
        step = 7 if self.cadence == CADENCE_WEEKLY else 1
        return format_date(parse_date(value) - datetime.timedelta(days=step))

    def previous_metadata(self, partition_value=None):
        """Metadata JSON of the previous partition, or None (first run, metadata switched off)."""
        if not self.config.get_bool("features.write_metadata", True):
            return None
        return self.writer.read_metadata(self.feature_table, self.partition_column,
                                         self.previous_partition_value(partition_value))

    def compare_with_previous(self, report, previous):
        """Warn about null-ratio / mean shifts against the previous partition's profile.

        Catches the silent breaks validation cannot see - a join that stopped matching and
        nulled half a column still passes every range check.
        """
        if report is None or not previous:
            return []
        from store_analytics.features.feature_validation import compare_profiles
        reference = ((previous.get("validation") or {}).get("profile")) or {}
        if not reference:
            return []
        issues = compare_profiles(reference, report.profile,
                                  max_mean_shift_pct=float(self.feature_setting("max_mean_shift_pct", 25.0)),
                                  max_null_shift_pct=float(self.feature_setting("max_null_shift_pct", 5.0)))
        previous_rows = previous.get("row_count")
        if previous_rows and report.row_count:
            change = 100.0 * (report.row_count - previous_rows) / float(previous_rows)
            self.add_metric("row_count_change_pct", round(change, 2))
            if abs(change) > float(self.feature_setting("max_row_count_change_pct", 20.0)):
                self.logger.warning("%s: %d rows vs %d in the previous partition (%+.1f%%)", self.feature_table,
                                    report.row_count, previous_rows, change)
        for issue in issues:
            self.logger.warning("Drift vs previous partition: %s %s - %s", issue.feature, issue.check, issue.message)
        self.add_metric("profile_shift_warnings", len(issues))
        return issues

    def finalize(self, df, partition_value):
        """Stamp load_ts and the partition value, conform to the table schema."""
        from pyspark.sql import functions as F
        stamped = df.withColumn("load_ts", F.current_timestamp()).withColumn(self.partition_column,
                                                                             F.lit(partition_value))
        return conform_to_table(stamped, self.feature_table)

    def metadata_extra(self):
        """Job specific additions to the metadata JSON (thresholds, cluster model ...)."""
        return None

    def execute(self):
        if not self.feature_table:
            raise JobExecutionError("%s does not declare feature_table" % type(self).__name__,
                                    job_name=self.job_name, run_id=self.run_id)
        reason = self.gate()
        if reason:
            return self.skip(reason)
        partition_value = self.partition_value()
        self.logger.info("Building %s partition %s=%s (snapshot %s)", self.feature_table, self.partition_column,
                         partition_value, self.snapshot_date())
        built = self.build_features()
        if built is None:
            return self.skip("no input data for %s" % partition_value)
        final = self.persist(self.finalize(built, partition_value))
        report = self.validate(final)
        if report is not None and self.feature_setting("compare_with_previous", True):
            self.compare_with_previous(report, self.previous_metadata(partition_value))
        row_count = report.row_count if report is not None else None
        if report is not None and row_count == 0 and not self.param("allow_empty", cast=bool):
            return collections.OrderedDict([("status", STATUS_PARTIAL),
                                            ("partial_reason", "empty feature partition %s" % partition_value),
                                            ("rows", 0)])
        self.writer.write(final, self.feature_table, self.partition_column, partition_value, row_count=row_count,
                          validation=report, extra=self.metadata_extra())
        metrics = collections.OrderedDict([("partition", partition_value), ("rows", row_count)])
        metrics.update(self.extra_metrics())
        return metrics

    def extra_metrics(self):
        return {}
