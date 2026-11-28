"""
Base classes of the staging jobs (raw -> synth_stage).

``StageJob`` is a template for the Spark staging jobs::

    load_source()        raw partition of the run (``ingest_dt`` = run date unless --param ingest_dt=)
    transform(df)        feed specific cleansing / typing                     (abstract)
    reject rules         ``RejectRule`` list -> invalid rows get a reject_reason
    late arrival rules   rows dated beyond the late window / in the future are rejected
    de-duplication       ``dedup_strategy()`` (overridable per feed in staging.<feed>.dedup)
    finalize(df)         load_ts, target column order and types
    merge_with_existing  date partitioned targets: rows staged earlier for the same partitions
                         are kept (late receipts, hourly clickstream), re-runs stay idempotent
    write                rejects -> /data/synthmart/reject/<feed>/<yyyymmdd>/stage/<job_name>/
                         valid rows -> stage table (dynamic partition overwrite)
    reconciliation       source = filtered + rejected + duplicates + written

The reject threshold (``feeds.<feed>.max_reject_pct``, default 5 %) fails the run *after*
the reject file has been written so the bad rows can be inspected (RDE-1712).

``SqlStageJob`` runs a staging SQL file through SqlRunner (price history, inventory snapshot,
shipments).  The SQL files return a profile as their last result set; subclasses turn it
into metrics and validate the loaded partition.
"""
import collections
import logging

from pyspark.sql import functions as F

from store_analytics.common import schema_registry
from store_analytics.common.constants import STATUS_PARTIAL
from store_analytics.common.dataframe_utils import add_audit_columns, align_to_columns
from store_analytics.common.date_utils import format_date
from store_analytics.common.date_utils import parse_date as parse_py_date
from store_analytics.common.exceptions import ConfigError, DataQualityError, PartitionNotFoundError
from store_analytics.common.job_base import SparkJob
from store_analytics.engineering.dedup_engine import deduplicate_with_strategy, strategy_from_config
from store_analytics.engineering.late_arriving_handler import LateArrivingHandler

LOG = logging.getLogger(__name__)

REJECT_REASON_COL = "reject_reason"
DEFAULT_MAX_REJECT_PCT = 5.0
MAX_REJECT_PROFILE_REASONS = 50
LINEAGE_MODES = ("local_checkpoint", "tmp_parquet", "none")

RejectRule = collections.namedtuple("RejectRule", "name condition description")


def reject_rule(name, condition, description=""):
    """A rule rejects a row when ``condition`` (SQL text or Column) is TRUE (NULL = keep)."""
    if not name or not str(name).isupper():
        raise ConfigError("reject rule names are upper case codes, got %r" % (name,))
    return RejectRule(name, condition, description)


def _condition(rule):
    cond = F.expr(rule.condition) if isinstance(rule.condition, str) else rule.condition
    return F.coalesce(cond, F.lit(False))


def reject_reason_column(rules):
    """Column with the name of the first matching rule, NULL when the row passes all rules."""
    expression = None
    for rule in rules:
        expression = (F.when(_condition(rule), F.lit(rule.name)) if expression is None
                      else expression.when(_condition(rule), F.lit(rule.name)))
    if expression is None:
        return F.lit(None).cast("string")
    return expression.otherwise(F.lit(None).cast("string"))


def apply_reject_rules(df, rules, reason_col=REJECT_REASON_COL):
    """``(valid_df, rejected_df)``; rejected rows carry ``reason_col`` (first failing rule)."""
    rules = list(rules or [])
    if not rules:
        return df, df.limit(0).withColumn(reason_col, F.lit(None).cast("string"))
    names = [r.name for r in rules]
    duplicates = sorted(set(n for n in names if names.count(n) > 1))
    if duplicates:
        raise ConfigError("duplicate reject rule name(s): %s" % ", ".join(duplicates))
    flagged = df.withColumn(reason_col, reject_reason_column(rules))
    valid = flagged.filter(F.col(reason_col).isNull()).drop(reason_col)
    rejected = flagged.filter(F.col(reason_col).isNotNull())
    return valid, rejected


def reject_profile(rejected_df, reason_col=REJECT_REASON_COL):
    """``OrderedDict(reason -> count)`` sorted by count (small aggregate on the driver)."""
    rows = (rejected_df.groupBy(reason_col).count()
                       .orderBy(F.col("count").desc(), F.col(reason_col))
                       .limit(MAX_REJECT_PROFILE_REASONS).collect())
    return collections.OrderedDict((row[reason_col], int(row["count"])) for row in rows)


def reject_pct(rejected, total):
    return round(100.0 * rejected / total, 4) if total else 0.0


# ---------------------------------------------------------------------------------------
# column cleansing helpers shared by the staging jobs (raw columns are all STRING)
# ---------------------------------------------------------------------------------------
#: most specific first - the legacy (SimpleDateFormat) parser accepts a matching prefix
TIMESTAMP_FORMATS = (
    "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'",
    "yyyy-MM-dd'T'HH:mm:ss'Z'",
    "yyyy-MM-dd'T'HH:mm:ss",
    "yyyy-MM-dd HH:mm:ss.SSS",
    "yyyy-MM-dd HH:mm:ss",
    "MM/dd/yyyy HH:mm:ss",
    "yyyyMMddHHmmss",
)
DATE_FORMATS = ("yyyy-MM-dd", "yyyyMMdd", "MM/dd/yyyy")
TRUE_TOKENS = ("Y", "YES", "TRUE", "T", "1")
FALSE_TOKENS = ("N", "NO", "FALSE", "F", "0")


def clean_string(column, upper=False):
    """Trimmed string, empty -> NULL, optionally upper-cased; the literal 'NULL' counts as empty."""
    col = F.col(column) if isinstance(column, str) else column
    trimmed = F.trim(col.cast("string"))
    if upper:
        trimmed = F.upper(trimmed)
    return F.when((trimmed == "") | (F.upper(trimmed).isin("NULL", "\\N")), F.lit(None).cast("string")) \
            .otherwise(trimmed)


def parse_flag(column):
    """Y/N, yes/no, true/false, 1/0 -> BOOLEAN; anything else NULL."""
    text = clean_string(column, upper=True)
    return (F.when(text.isin(*TRUE_TOKENS), F.lit(True))
             .when(text.isin(*FALSE_TOKENS), F.lit(False))
             .otherwise(F.lit(None).cast("boolean")))


def parse_amount(column, precision=18, scale=2):
    """Money text ('$1,234.50', ' 12.3 ', '(4.00)' accounting negatives) -> DECIMAL."""
    text = clean_string(column)
    negative = text.startswith("(") & text.endswith(")")
    digits = F.regexp_replace(text, "[$,() ]", "")
    value = F.round(digits.cast("decimal(38,10)"), scale)
    value = F.when(negative, -value).otherwise(value)
    return value.cast("decimal(%d,%d)" % (precision, scale))


def parse_int(column):
    """'0000123' / ' 12 ' / '-000012' / '3.0' -> INT; garbage -> NULL."""
    text = F.regexp_replace(clean_string(column), "[, ]", "")
    whole = F.when(text.rlike("^-?[0-9]+(\\.0+)?$"), F.regexp_replace(text, "\\.0+$", ""))
    return whole.cast("int")


def parse_timestamp(column, formats=TIMESTAMP_FORMATS):
    """First format that parses wins (see TIMESTAMP_FORMATS for the order)."""
    text = clean_string(column)
    return F.coalesce(*[F.to_timestamp(text, fmt) for fmt in formats])


def parse_date(column, formats=DATE_FORMATS):
    text = clean_string(column)
    return F.coalesce(*[F.to_date(text, fmt) for fmt in formats])


def map_codes(column, mapping, upper=True):
    """Translate legacy code values (``{"CC": "CREDIT"}``); unmapped values pass through."""
    text = clean_string(column, upper=upper)
    expression = None
    for source, target in sorted(mapping.items()):
        expression = (F.when(text == source, F.lit(target)) if expression is None
                      else expression.when(text == source, F.lit(target)))
    return text if expression is None else expression.otherwise(text)


def target_columns(table_name):
    """``(columns, types)`` of a stage table incl. partition columns, from schema_registry."""
    pairs = schema_registry.ddl_columns(table_name, include_partitions=True)
    return [name for name, _ in pairs], dict(pairs)


def conform_to_table(df, table_name):
    """Select the table's columns in order, casting atomic columns to the DDL type.

    Missing columns become typed NULLs.  Complex columns (STRUCT/ARRAY/MAP) are expected to
    be built with the right shape by the job and are not cast.
    """
    columns, types = target_columns(table_name)
    aligned = align_to_columns(df, columns, types)
    exprs = []
    for name in columns:
        ddl_type = types[name]
        if ddl_type.upper().startswith(("STRUCT", "ARRAY", "MAP")):
            exprs.append(F.col(name))
        else:
            exprs.append(F.col(name).cast(ddl_type.lower()).alias(name))
    return aligned.select(*exprs)


class StageJob(SparkJob):
    """Template for Spark staging jobs; see the module docstring."""

    pipeline = "daily_sales"
    spark_profile = "medium"
    #: landing feed name (feeds.yaml key, reject directory)
    feed = None
    source_table = None
    target_table = None
    #: raw partition column the run reads
    source_partition_col = "ingest_dt"
    #: stage partition column (None for unpartitioned stage tables)
    target_partition_col = None
    #: business key; enables merge_with_existing for date partitioned targets
    merge_key_cols = ()
    #: rows of the target that came from the delivery being staged (re-run idempotency)
    ingest_marker_cols = ("ingest_dt",)
    #: classify target partition dates against the late arrival window
    check_late_arrivals = False
    #: SKIPPED instead of failing when the raw partition is empty
    allow_empty_source = False
    reject_rules = ()

    def __init__(self, spark, config, run_date, dry_run=False, params=None):
        super(StageJob, self).__init__(spark, config, run_date, dry_run=dry_run, params=params)
        self.late_handler = LateArrivingHandler(spark, self.config)
        self.reject_counts = collections.OrderedDict()

    # ------------------------------------------------------------------------------------
    # configuration
    # ------------------------------------------------------------------------------------
    def feed_setting(self, key, default=None):
        """``staging.<feed>.<key>`` overrides ``feeds.<feed>.<key>``."""
        value = self.config.get("staging.%s.%s" % (self.feed, key))
        if value is None:
            value = self.config.get("feeds.%s.%s" % (self.feed, key), default)
        return value

    def ingest_date(self):
        """Raw partition to stage (``--param ingest_dt=YYYY-MM-DD``, default: the run date)."""
        return format_date(parse_py_date(self.param("ingest_dt", self.run_date_str)))

    def max_reject_pct(self):
        value = self.param("max_reject_pct") or self.feed_setting("max_reject_pct", DEFAULT_MAX_REJECT_PCT)
        try:
            return float(value)
        except (TypeError, ValueError):
            raise ConfigError("max_reject_pct for %s must be a number, got %r" % (self.feed, value))

    def dedup_strategy(self):
        """Default strategy of the feed; None means no de-duplication."""
        return None

    def resolve_dedup_strategy(self):
        configured = self.feed_setting("dedup")
        return strategy_from_config(configured, default=self.dedup_strategy())

    # ------------------------------------------------------------------------------------
    # template steps
    # ------------------------------------------------------------------------------------
    def source_filter(self):
        return {self.source_partition_col: self.ingest_date()}

    def load_source(self):
        return self.read_table(self.source_table, self.source_filter())

    def transform(self, df):
        raise NotImplementedError("%s must implement transform()" % type(self).__name__)

    def all_reject_rules(self):
        rules = list(self.reject_rules)
        if self.check_late_arrivals and self.target_partition_col:
            rules.extend(self.late_arrival_rules())
        return rules

    def late_arrival_rules(self):
        """Partition date missing, in the future or older than the late arrival window."""
        column = self.target_partition_col
        run = format_date(self.run_date)
        oldest = format_date(self.late_handler.window_start(self.run_date))
        return [
            reject_rule("MISSING_BUSINESS_DATE", "%s IS NULL" % column, "partition date could not be derived"),
            reject_rule("FUTURE_DATED", "%s > '%s'" % (column, run), "dated after the run date"),
            reject_rule("BEYOND_LATE_WINDOW", "%s < '%s'" % (column, oldest),
                        "older than business.late_arrival_window_days; replay manually"),
        ]

    def finalize(self, df):
        if "load_ts" not in df.columns or self.config.get_bool("staging.reset_load_ts", True):
            df = add_audit_columns(df)
        return conform_to_table(df, self.target_table)

    def profile_cleansed(self, cleansed, metrics):
        """Hook: metrics from the persisted cleansed frame (before rejects and dedup)."""
        return metrics

    def post_validate(self, final_df, metrics):
        """Hook for feed specific checks on the frame about to be written."""
        return metrics

    def ingest_marker_condition(self):
        """SQL predicate matching target rows loaded from the delivery being staged."""
        if not self.ingest_marker_cols:
            return None
        values = {"ingest_dt": self.ingest_date()}
        values.update(self.extra_ingest_markers())
        clauses = []
        for column in self.ingest_marker_cols:
            if column not in values:
                raise ConfigError("%s has no value for ingest marker column %s" % (self.job_name, column))
            clauses.append("%s = '%s'" % (column, values[column]))
        return " AND ".join(clauses)

    def extra_ingest_markers(self):
        return {}

    # ------------------------------------------------------------------------------------
    # execute
    # ------------------------------------------------------------------------------------
    def execute(self):
        ingest = self.ingest_date()
        source = self.load_source()
        source_rows = source.count()
        if source_rows == 0:
            if self.allow_empty_source or self.param("allow_empty", False, cast=bool):
                return self.skip("no rows in %s for %s=%s" % (self.source_table, self.source_partition_col, ingest),
                                 source_rows=0)
            raise PartitionNotFoundError("no rows in %s for %s=%s" % (self.source_table, self.source_partition_col,
                                                                      ingest),
                                         table=self.source_table, partition=ingest)

        cleansed = self.persist(self.transform(source))
        cleansed_rows = cleansed.count()
        valid, rejected = apply_reject_rules(cleansed, self.all_reject_rules())
        rejected = self.persist(rejected)
        rejected_rows = rejected.count()
        self.reject_counts = reject_profile(rejected) if rejected_rows else collections.OrderedDict()

        metrics = collections.OrderedDict([
            ("ingest_dt", ingest),
            ("source_rows", source_rows),
            ("filtered_rows", source_rows - cleansed_rows),
            ("rejected_rows", rejected_rows),
            ("reject_pct", reject_pct(rejected_rows, cleansed_rows)),
        ])
        for reason, count in self.reject_counts.items():
            metrics["rejects.%s" % reason] = count
        if rejected_rows:
            self.logger.warning("%s: %d of %d row(s) rejected: %s", self.job_name, rejected_rows, cleansed_rows,
                                dict(self.reject_counts))
            metrics["reject_path"] = self.write_rejects(rejected)
        metrics = self.profile_cleansed(cleansed, metrics) or metrics
        self.enforce_reject_threshold(rejected_rows, cleansed_rows)

        strategy = self.resolve_dedup_strategy()
        deduped, dup_count = deduplicate_with_strategy(valid, strategy, input_count=cleansed_rows - rejected_rows)
        metrics["duplicate_rows"] = dup_count
        final = self.persist(self.finalize(deduped))
        new_rows = final.count()
        metrics["written_rows"] = new_rows
        metrics["recon_balanced"] = (source_rows == metrics["filtered_rows"] + rejected_rows + dup_count + new_rows)
        if not metrics["recon_balanced"] and strategy is not None and getattr(strategy, "name", "") != "fuzzy_customer":
            self.logger.warning("%s: reconciliation does not balance: %s", self.job_name, dict(metrics))

        if self.check_late_arrivals and self.target_partition_col and new_rows:
            summary = self.late_handler.summarize(final, self.target_partition_col, self.run_date)
            metrics.update(self.late_handler.summary_metrics(summary))
            self.late_handler.record_audit(self.job_name, summary)

        metrics = self.post_validate(final, metrics) or metrics
        output = self.prepare_output(final, new_rows, metrics)
        if new_rows or not self.target_partition_col:
            self.write_table(output, self.target_table)
        else:
            self.logger.warning("%s: nothing left to write after rejects/dedup", self.job_name)
        if metrics.get("status") == STATUS_PARTIAL:
            metrics.setdefault("partial_reason", "see warnings in the job log")
        return metrics

    def enforce_reject_threshold(self, rejected_rows, total_rows):
        if not total_rows or not rejected_rows:
            return
        pct = reject_pct(rejected_rows, total_rows)
        limit = self.max_reject_pct()
        if pct > limit and not self.param("ignore_reject_threshold", False, cast=bool):
            raise DataQualityError("%s rejected %.2f%% of %d rows (limit %.2f%%): %s"
                                   % (self.job_name, pct, total_rows, limit, dict(self.reject_counts)),
                                   rule_id="%s_max_reject_pct" % self.feed,
                                   details={"rejected_rows": rejected_rows, "total_rows": total_rows,
                                            "reasons": dict(self.reject_counts)})

    # ------------------------------------------------------------------------------------
    # rejects
    # ------------------------------------------------------------------------------------
    def reject_path(self):
        base = self.paths.reject_dir(self.feed, self.ingest_date()) if self.paths is not None else \
            "/data/synthmart/reject/%s/%s" % (self.feed, self.ingest_date().replace("-", ""))
        return "%s/stage/%s" % (base.rstrip("/"), self.job_name)

    def write_rejects(self, rejected):
        """Rejected rows as JSON lines (one file) with run metadata; returns the path."""
        path = self.reject_path()
        if self.dry_run or not self.config.get_bool("staging.write_rejects", True) \
                or not self.param("write_rejects", True, cast=bool):
            self.logger.info("Not writing rejects of %s to %s (dry-run or disabled)", self.job_name, path)
            return path
        target = self.paths.qualify(path) if (self.paths is not None and path.startswith("/")) else path
        (rejected.withColumn("reject_run_id", F.lit(self.run_id))
                 .withColumn("reject_ts", F.current_timestamp())
                 .coalesce(1)
                 .write.mode("overwrite")
                 .json(target))
        self.logger.info("Wrote rejects of %s to %s", self.job_name, target)
        return path

    # ------------------------------------------------------------------------------------
    # merge with rows staged earlier for the same partitions
    # ------------------------------------------------------------------------------------
    def prepare_output(self, final, new_rows, metrics):
        """Frame handed to write_table; date partitioned targets merge with existing rows."""
        if self.merge_key_cols and self.target_partition_col and new_rows:
            output, kept = self.merge_with_existing(final)
            metrics["merged_existing_rows"] = kept
            return output
        return final

    def merge_with_existing(self, final):
        """Union ``final`` with the rows already in the target partitions it touches.

        Existing rows are dropped when their key is in the batch (newer version wins) or
        when they came from the delivery being re-staged (``ingest_marker_condition``).
        Returns ``(frame_to_write, kept_existing_rows)``.
        """
        column = self.target_partition_col
        dates = [row[0] for row in final.select(column).distinct().collect() if row[0] is not None]
        if not dates:
            return final, 0
        existing = self.read_table(self.target_table, {column: sorted(dates)})
        if not existing.take(1):
            return final, 0
        existing = conform_to_table(existing, self.target_table)
        merged = self.late_handler.rewrite_frame(existing, final, list(self.merge_key_cols),
                                                 drop_existing_where=self.ingest_marker_condition())
        merged = self.break_lineage(merged)
        kept = merged.count() - final.count()
        self.logger.info("%s: merged %d existing row(s) into partition(s) %s", self.job_name, kept, sorted(dates))
        return merged, kept

    def break_lineage(self, df):
        """Cut the plan so the target can be overwritten while it is also being read.

        Spark refuses ``INSERT OVERWRITE`` into a table the same plan reads from.
        ``local_checkpoint`` keeps the blocks on the executors (lost if dynamic allocation
        releases them - set ``staging.merge_lineage_mode: tmp_parquet`` for very large merges).
        """
        mode = str(self.config.get("staging.merge_lineage_mode", "local_checkpoint")).lower()
        if mode not in LINEAGE_MODES:
            raise ConfigError("staging.merge_lineage_mode must be one of %s" % (LINEAGE_MODES,))
        if mode == "none":
            return df
        if mode == "tmp_parquet" and self.paths is not None:
            path = self.paths.qualify(self.paths.tmp_dir(self.job_name, self.run_id) + "/merge")
            df.write.mode("overwrite").parquet(path)
            return self.spark.read.parquet(path)
        return df.localCheckpoint(eager=True)


class SqlStageJob(StageJob):
    """Staging through a SQL file; the last statement must return a profile result set."""

    sql_file = None
    #: value of reject_reason for loaded rows in the profile
    loaded_reason = "LOADED"

    def sql_params(self):
        return self.default_sql_params({"ingest_dt": self.ingest_date()})

    def transform(self, df):
        raise NotImplementedError("SQL driven staging does not transform in Spark")

    def execute(self):
        if not self.sql_file:
            raise ConfigError("%s does not define sql_file" % type(self).__name__)
        params = self.sql_params()
        self.logger.info("Running %s with %s", self.sql_file, dict(params))
        result = self.sql.run_file(self.sql_file, params)
        try:
            self.spark.catalog.refreshTable(self.target_table)
        except Exception as exc:  # pylint: disable=broad-except
            self.logger.debug("refreshTable(%s) failed: %s", self.target_table, exc)
        profile = self.collect_profile(result)
        metrics = collections.OrderedDict([("sql_file", self.sql_file)])
        metrics.update(self.interpret_profile(profile))
        metrics.update(self.validate_load(metrics) or {})
        self.refresh_impala(self.target_table)
        return metrics

    @staticmethod
    def collect_profile(result):
        """Rows of the profile result set as dicts (empty list when nothing came back)."""
        if result is None:
            return []
        return [row.asDict(recursive=False) for row in result.limit(1000).collect()]

    def interpret_profile(self, profile):
        return self.reject_metrics(profile)

    def reject_metrics(self, profile, reason_col="reject_reason", count_col="row_cnt"):
        """Loaded / rejected counts from a ``reject_reason, row_cnt`` profile + threshold check."""
        counts = collections.OrderedDict()
        for row in profile:
            reason = row.get(reason_col) or "UNKNOWN"
            counts[reason] = counts.get(reason, 0) + int(row.get(count_col) or 0)
        loaded = counts.pop(self.loaded_reason, 0)
        rejected = sum(counts.values())
        self.reject_counts = collections.OrderedDict(sorted(counts.items(), key=lambda kv: (-kv[1], kv[0])))
        metrics = collections.OrderedDict([
            ("ingest_dt", self.ingest_date()),
            ("loaded_rows", loaded),
            ("rejected_rows", rejected),
            ("reject_pct", reject_pct(rejected, loaded + rejected)),
        ])
        for reason, count in self.reject_counts.items():
            metrics["rejects.%s" % reason] = count
        if rejected:
            self.logger.warning("%s: %d row(s) rejected by %s: %s", self.job_name, rejected, self.sql_file,
                                dict(self.reject_counts))
        self.enforce_reject_threshold(rejected, loaded + rejected)
        return metrics

    def validate_load(self, metrics):
        """Checks on the loaded partition (read back through read_table)."""
        return {}
