"""
Small-file compaction for the partitions written many times a day.

Why: the hourly clickstream refresh, late-arrival rewrites and the per-run audit inserts
leave hundreds of tiny Parquet files per partition.  Each file costs NameNode heap and an
Impala scan range; ``fact_sales_line`` reached 2,000+ files per day in 2022 (RDE-1760).

How (engine ``spark``, the default):

1. ``hdfs dfs -count`` the partition directory; skip it below ``min_files`` files or when
   the average file is already larger than ``min_avg_file_mb``;
2. read the partition through ``read_table`` and stage it as Parquet under
   ``/data/synthmart/tmp/maint_compaction/<run_id>/<table>`` with
   ``ceil(bytes / target_file_mb)`` files (Spark cannot overwrite a partition it is
   reading from, hence the staging copy);
3. overwrite the partition from the staged copy with ``write_table`` (dynamic partition
   overwrite = only this partition), check the row count, drop the staging directory.

Engine ``hive`` runs ``sql/maintenance/compact_small_files.hql`` through beeline instead;
that path handles the nested types of stg_clickstream_events without the Spark 2.4 Parquet
writer quirks and is what the monthly maintenance workflow used before 2023.

The partition compacted is ``compact_dt`` (default: the day before the run date - today's
partition is still being written and a concurrent append would be lost).
"""
import collections
import math
import os

from store_analytics.common.date_utils import add_days, format_date
from store_analytics.common.exceptions import ConfigError, DataQualityError, HdfsCommandError
from store_analytics.common.job_base import SparkJob
from store_analytics.common.table_registry import Tables

DEFAULT_TABLES = (
    Tables.STG_CLICKSTREAM_EVENTS,
    Tables.STG_POS_LINE_ITEMS,
    Tables.FACT_SALES_LINE,
    Tables.FACT_WEB_SESSIONS,
    Tables.AUDIT_JOB_RUN_LOG,
    Tables.AUDIT_DQ_CHECK_RESULTS,
)
#: tables covered by sql/maintenance/compact_small_files.hql (engine=hive)
HIVE_SCRIPT_TABLES = (
    Tables.STG_CLICKSTREAM_EVENTS,
    Tables.STG_POS_LINE_ITEMS,
    Tables.FACT_SALES_LINE,
    Tables.AUDIT_JOB_RUN_LOG,
    Tables.AUDIT_DQ_CHECK_RESULTS,
)
HIVE_SCRIPT = "maintenance/compact_small_files.hql"
ENGINES = ("spark", "hive")
DEFAULT_MIN_FILES = 16
DEFAULT_TARGET_FILE_MB = 256
DEFAULT_MIN_AVG_FILE_MB = 64
MB = 1024 * 1024

PartitionStats = collections.namedtuple("PartitionStats", "table partition path files bytes")


def target_file_count(total_bytes, target_file_mb=DEFAULT_TARGET_FILE_MB):
    """Number of output files for ``total_bytes`` at ``target_file_mb`` each (at least 1)."""
    target = float(target_file_mb) * MB
    if target <= 0:
        raise ValueError("target_file_mb must be positive")
    return max(1, int(math.ceil(float(total_bytes or 0) / target)))


def needs_compaction(stats, min_files=DEFAULT_MIN_FILES, min_avg_file_mb=DEFAULT_MIN_AVG_FILE_MB):
    """True when the partition has many files that are small on average."""
    if stats is None or stats.files < int(min_files):
        return False
    average_mb = float(stats.bytes) / stats.files / MB if stats.files else 0.0
    return average_mb < float(min_avg_file_mb)


class CompactionJob(SparkJob):
    """Rewrite small-file partitions of the high-churn tables into few large files."""

    job_name = "maint_compaction"
    pipeline = "maintenance"
    input_tables = (
        Tables.STG_CLICKSTREAM_EVENTS,
        Tables.STG_POS_LINE_ITEMS,
        Tables.FACT_SALES_LINE,
        Tables.FACT_WEB_SESSIONS,
        Tables.AUDIT_JOB_RUN_LOG,
        Tables.AUDIT_DQ_CHECK_RESULTS,
    )
    output_tables = (
        Tables.STG_CLICKSTREAM_EVENTS,
        Tables.STG_POS_LINE_ITEMS,
        Tables.FACT_SALES_LINE,
        Tables.FACT_WEB_SESSIONS,
        Tables.AUDIT_JOB_RUN_LOG,
        Tables.AUDIT_DQ_CHECK_RESULTS,
    )
    output_paths = ("hdfs:/data/synthmart/tmp/maint_compaction",)
    spark_profile = "medium"

    def __init__(self, *args, **kwargs):
        super(CompactionJob, self).__init__(*args, **kwargs)
        self._hdfs = None

    # -- settings ------------------------------------------------------------------------
    @property
    def hdfs(self):
        if self._hdfs is None:
            from store_analytics.common.hdfs_utils import HdfsClient
            self._hdfs = HdfsClient(self.config, dry_run=self.dry_run)
        return self._hdfs

    def compact_dt(self):
        value = self.param("compact_dt", None, cast="date")
        return format_date(value) if value else format_date(add_days(self.run_date, -1))

    def engine(self):
        engine = str(self.param("engine", self.config.get("compaction.engine", "spark"))).lower()
        if engine not in ENGINES:
            raise ConfigError("compaction engine must be one of %s, got %r" % (ENGINES, engine), key="engine")
        return engine

    def selected_tables(self):
        requested = self.param("tables", None, cast=list)
        if not requested:
            return list(DEFAULT_TABLES)
        known = dict((t.split(".", 1)[1], t) for t in DEFAULT_TABLES)
        known.update((t, t) for t in DEFAULT_TABLES)
        unknown = [t for t in requested if t not in known]
        if unknown:
            raise ConfigError("tables not eligible for compaction: %s (eligible: %s)"
                              % (", ".join(unknown), ", ".join(DEFAULT_TABLES)), key="tables")
        return [known[t] for t in requested]

    def _setting(self, name, default, cast):
        return self.param(name, self.config.get("compaction.%s" % name, default), cast=cast)

    # -- HDFS ------------------------------------------------------------------------------
    def partition_path(self, table, partition_value):
        from store_analytics.common.path_registry import join_path, partition_dir_name
        from store_analytics.common.table_registry import partition_columns, table_location
        columns = partition_columns(table)
        if not columns:
            raise ConfigError("%s is not partitioned; nothing to compact per day" % table, key="tables")
        return join_path(table_location(table, self.config), partition_dir_name(columns[0], partition_value))

    def partition_stats(self, table, partition_value):
        path = self.partition_path(table, partition_value)
        try:
            if not self.hdfs.exists(path):
                return None
            counts = self.hdfs.count(path)
        except HdfsCommandError as exc:
            self.logger.warning("Cannot inspect %s: %s", path, exc)
            return None
        return PartitionStats(table, partition_value, path, int(counts.get("files", 0)), int(counts.get("bytes", 0)))

    def staging_path(self, table):
        base = self.paths.tmp_dir(self.job_name, self.run_id) if self.paths is not None else \
            "/data/synthmart/tmp/%s/%s" % (self.job_name, self.run_id)
        return "%s/%s" % (base.rstrip("/"), table.replace(".", "__"))

    # -- compaction ------------------------------------------------------------------------
    def stage_partition(self, frame, path, files):
        """Write the partition copy and read it back (separate method so tests can redirect it)."""
        frame.repartition(files).write.mode("overwrite").parquet(path)
        return self.spark.read.parquet(path)

    def drop_staging(self, path):
        try:
            self.hdfs.rm(path, recursive=True, skip_trash=True, missing_ok=True)
        except HdfsCommandError as exc:
            self.logger.warning("Staging directory %s not removed (tmp retention will): %s", path, exc)

    def compact_partition(self, stats):
        from store_analytics.common.table_registry import partition_columns
        column = partition_columns(stats.table)[0]
        files = target_file_count(stats.bytes, self._setting("target_file_mb", DEFAULT_TARGET_FILE_MB, float))
        source = self.read_table(stats.table, self.partition_filter(column, stats.partition))
        before = source.count()
        if before == 0:
            self.logger.warning("%s %s=%s has %d file(s) but no rows; left alone", stats.table, column,
                                stats.partition, stats.files)
            return {"rows": 0, "files_after": stats.files, "skipped": True}
        if self.dry_run:
            self.logger.info("[dry-run] would compact %s %s=%s: %d files -> %d", stats.table, column, stats.partition,
                             stats.files, files)
            return {"rows": before, "files_after": files, "skipped": False}
        path = self.staging_path(stats.table)
        staged = self.stage_partition(source, path, files)
        staged_rows = staged.count()
        if staged_rows != before:
            self.drop_staging(path)
            raise DataQualityError("staged copy of %s %s has %d rows, source %d" % (stats.table, stats.partition,
                                                                                    staged_rows, before),
                                   rule_id="COMPACTION_ROW_COUNT")
        self.write_table(staged, stats.table, mode="overwrite")
        self.drop_staging(path)
        return {"rows": before, "files_after": files, "skipped": False}

    def run_hive_script(self, compact_dt):
        from store_analytics.common import hive_utils
        from store_analytics.common.sql_runner import default_sql_root
        script = os.path.join(default_sql_root(), HIVE_SCRIPT)
        self.logger.info("Compacting %s through beeline (%s)", compact_dt, script)
        hive_utils.run_beeline(sql_file=script, hivevars={"compact_dt": compact_dt}, config=self.config,
                               dry_run=self.dry_run)
        return len(HIVE_SCRIPT_TABLES)

    def execute(self):
        compact_dt = self.compact_dt()
        if compact_dt >= self.run_date_str and not self.param("allow_current_partition", False, cast=bool):
            raise ConfigError("refusing to compact %s: the partition of the run date may still be written"
                              % compact_dt, key="compact_dt")
        if self.engine() == "hive":
            tables = self.run_hive_script(compact_dt)
            return collections.OrderedDict([("engine", "hive"), ("compact_dt", compact_dt), ("tables", tables)])

        min_files = self._setting("min_files", DEFAULT_MIN_FILES, int)
        min_avg = self._setting("min_avg_file_mb", DEFAULT_MIN_AVG_FILE_MB, float)
        metrics = collections.OrderedDict([("engine", "spark"), ("compact_dt", compact_dt)])
        compacted = skipped = failed = 0
        files_before = files_after = 0
        for table in self.selected_tables():
            short = table.split(".", 1)[1]
            stats = self.partition_stats(table, compact_dt)
            if stats is None:
                self.logger.info("%s: no partition %s", table, compact_dt)
                skipped += 1
                continue
            metrics["%s.files_before" % short] = stats.files
            if not needs_compaction(stats, min_files, min_avg):
                self.logger.info("%s %s: %d file(s), %.1f MB - no compaction needed", table, compact_dt, stats.files,
                                 stats.bytes / float(MB))
                skipped += 1
                continue
            try:
                outcome = self.compact_partition(stats)
            except DataQualityError:
                raise
            except Exception as exc:  # pylint: disable=broad-except
                # one table failing must not stop the others; the run ends PARTIAL
                self.logger.error("Compaction of %s %s failed: %s", table, compact_dt, exc)
                failed += 1
                continue
            if outcome["skipped"]:
                skipped += 1
                continue
            compacted += 1
            files_before += stats.files
            files_after += outcome["files_after"]
            metrics["%s.files_after" % short] = outcome["files_after"]
            metrics["%s.rows" % short] = outcome["rows"]
        metrics.update([("tables_compacted", compacted), ("tables_skipped", skipped), ("tables_failed", failed),
                        ("files_before", files_before), ("files_after", files_after)])
        if failed:
            metrics["status"] = "PARTIAL"
            metrics["partial_reason"] = "%d table(s) failed" % failed
        return metrics


if __name__ == "__main__":
    import sys
    sys.exit(CompactionJob.main())
