"""
Base class for every Spark job in store_analytics.

A job is a small class that declares its lineage statically and implements ``execute()``::

    class DimStoreBuildJob(SparkJob):
        job_name = "build_dim_store"
        pipeline = "reference_data"
        input_tables = (Tables.STG_STORE, Tables.DIM_STORE)
        output_tables = (Tables.DIM_STORE,)
        spark_profile = "small"

        def execute(self):
            stores = self.read_table(Tables.STG_STORE)
            ...
            self.write_table(dim_df, Tables.DIM_STORE)
            return {"stores": n}

``run()`` is the template method: bind the log context, record RUNNING in
synth_audit.job_run_log, ``pre_checks()``, ``execute()``, record the outcome, publish
metrics to Graphite and return a :data:`JobResult`.  ``execute()`` returns a metrics
dict; ``{"status": STATUS_SKIPPED, "skip_reason": "..."}`` marks a skipped run (e.g. "not a
fiscal period end") and ``{"status": STATUS_PARTIAL, ...}`` a partially successful one.

Jobs do their Hive I/O only through :meth:`SparkJob.read_table`, :meth:`SparkJob.write_table`
and ``self.sql`` (SqlRunner) so the unit tests can stub it
(tests/sa_testkit/spark_helpers.stub_job_io).  Sibling helpers (hive_utils, impala_utils,
metrics_publisher, path_registry, table_registry) are imported lazily: the job module
stays importable on a box without the full deployment, and the tests can substitute them.
"""
import argparse
import collections
import datetime
import importlib
import logging
import sys

from store_analytics.common.audit import AuditLogger, new_run_id
from store_analytics.common.cli import build_job_arg_parser, params_from_args, resolve_run_date, validate_date_window
from store_analytics.common.config_loader import as_job_config, load_config, parse_bool
from store_analytics.common.constants import (
    EXIT_CONFIG_ERROR,
    EXIT_FAILURE,
    EXIT_SUCCESS,
    STATUS_FAILED,
    STATUS_PARTIAL,
    STATUS_SKIPPED,
    STATUS_SUCCESS,
)
from store_analytics.common.date_utils import compact, fiscal_period_id, format_date, parse_date, utc_now, yesterday
from store_analytics.common.exceptions import (
    ConfigError,
    JobExecutionError,
    PartitionNotFoundError,
    SchemaMismatchError,
    StoreAnalyticsError,
    describe_exception,
)
from store_analytics.common.logging_utils import JobLogContext, Timer, configure_logging, format_duration, get_logger, log_banner
from store_analytics.common.spark_session import get_spark_session, resolve_profile_name, stop_spark_session
from store_analytics.common.sql_runner import SqlRunner

LOGGER = logging.getLogger(__name__)

JobResult = collections.namedtuple("JobResult", "job_name run_id status start_ts end_ts metrics error")

HIVE_UTILS = "store_analytics.common.hive_utils"
IMPALA_UTILS = "store_analytics.common.impala_utils"
METRICS_PUBLISHER = "store_analytics.common.metrics_publisher"
PATH_REGISTRY = "store_analytics.common.path_registry"
TABLE_REGISTRY = "store_analytics.common.table_registry"

_VALID_STATUSES = (STATUS_SUCCESS, STATUS_PARTIAL, STATUS_SKIPPED, STATUS_FAILED)
_WRITE_MODES = ("overwrite", "append")


def optional_module(name):
    """Import a sibling helper module, returning None when it is not deployed."""
    try:
        return importlib.import_module(name)
    except ImportError as exc:
        missing = getattr(exc, "name", None)
        if missing and missing != name:
            LOGGER.warning("Module %s is present but failed to import (%s)", name, exc)
        else:
            LOGGER.debug("Optional module %s not available", name)
        return None


def _quoted(column):
    from pyspark.sql import functions as F
    return F.col("`{}`".format(str(column).replace("`", "``")))


def _sql_literal(value):
    if isinstance(value, (datetime.date, datetime.datetime)):
        value = format_date(value)
    return "'{}'".format(str(value).replace("\\", "\\\\").replace("'", "\\'"))


class SparkJob(object):
    """Template for store_analytics Spark jobs; see the module docstring."""

    job_name = None
    pipeline = None
    input_tables = ()
    output_tables = ()
    input_sources = ()
    output_paths = ()
    spark_profile = "medium"
    #: parameters that must be supplied (``--param name=value``); checked by pre_checks()
    required_params = ()
    #: refuse frames missing target columns instead of null-filling them in write_table
    strict_write_schema = False

    def __init__(self, spark, config, run_date, dry_run=False, params=None):
        if not self.job_name:
            raise ConfigError("%s must define job_name" % type(self).__name__)
        self.spark = spark
        self.config = as_job_config(config)
        self.env = self.config.env
        self.run_date = self._coerce_run_date(run_date)
        self.run_date_str = format_date(self.run_date)
        self.dry_run = bool(dry_run)
        self.params = self._normalize_params(params)
        self.logger = get_logger("store_analytics.jobs.%s" % self.job_name)
        self.run_id = new_run_id(self.job_name, self.run_date)
        self.paths = self._build_paths()
        self.sql = SqlRunner(spark, self.config, dry_run=self.dry_run)
        self.metrics = collections.OrderedDict()
        self.status = None
        self.result = None
        self._audit = None
        self._persisted = []
        self._tables_read = []
        self._tables_written = []

    # ------------------------------------------------------------------------------------
    # construction helpers
    # ------------------------------------------------------------------------------------
    def _coerce_run_date(self, run_date):
        if run_date is None:
            default = yesterday()
            LOGGER.warning("%s constructed without run_date; defaulting to %s", self.job_name, default)
            return default
        try:
            return parse_date(run_date)
        except ValueError as exc:
            raise ConfigError("invalid run_date for %s: %s" % (self.job_name, exc), key="run_date")

    @staticmethod
    def _normalize_key(name):
        return str(name).strip().replace("-", "_")

    def _normalize_params(self, params):
        normalized = collections.OrderedDict()
        for key, value in (params or {}).items():
            normalized[self._normalize_key(key)] = value
        return normalized

    def _build_paths(self):
        module = optional_module(PATH_REGISTRY)
        if module is None:
            self.logger.warning("path_registry unavailable; self.paths is None for %s", self.job_name)
            return None
        return module.HdfsPaths(self.config)

    @property
    def audit(self):
        if self._audit is None:
            self._audit = AuditLogger(self.spark, self.config, dry_run=self.dry_run)
        return self._audit

    @classmethod
    def describe(cls):
        """Static lineage of the job (used by the step registry docs and lineage extraction)."""
        return collections.OrderedDict([
            ("job_name", cls.job_name),
            ("class", "{}.{}".format(cls.__module__, cls.__name__)),
            ("pipeline", cls.pipeline),
            ("input_tables", list(cls.input_tables)),
            ("output_tables", list(cls.output_tables)),
            ("input_sources", list(cls.input_sources)),
            ("output_paths", list(cls.output_paths)),
            ("spark_profile", cls.spark_profile),
        ])

    def __repr__(self):
        return "<%s job_name=%s run_date=%s run_id=%s>" % (type(self).__name__, self.job_name,
                                                           self.run_date_str, self.run_id)

    # ------------------------------------------------------------------------------------
    # template method
    # ------------------------------------------------------------------------------------
    def run(self, raise_on_failure=False):
        """Run the job end to end and return a :data:`JobResult` (never raises unless asked)."""
        start_ts = utc_now()
        status, error, failure = STATUS_FAILED, None, None
        execute_metrics = {}
        timer = Timer()
        with JobLogContext(self.job_name, self.run_id, pipeline=self.pipeline or "-"):
            self._log_start()
            timer.start()
            try:
                self.audit.start(self.job_name, self.pipeline, self.run_date, input_tables=list(self.input_tables),
                                 output_tables=list(self.output_tables), run_id=self.run_id)
                self.pre_checks()
                status, execute_metrics = self._interpret(self.execute())
            except Exception as exc:  # pylint: disable=broad-except
                failure = exc
                status = STATUS_FAILED
                error = describe_exception(exc)
                self.logger.exception("Job %s failed: %s", self.job_name, error)
            finally:
                timer.stop()
                self._release_persisted()
            result = JobResult(self.job_name, self.run_id, status, start_ts, utc_now(),
                               self._final_metrics(execute_metrics, timer.elapsed), error)
            result = self._audit_finish(result)
            self.status = result.status
            self.result = result
            self._publish_metrics(result)
            self._post_run(result)
            self._log_finish(result)
        if raise_on_failure and result.status == STATUS_FAILED:
            if isinstance(failure, StoreAnalyticsError):
                raise failure
            raise JobExecutionError("job %s failed: %s" % (self.job_name, result.error),
                                    job_name=self.job_name, run_id=self.run_id) from failure
        return result

    def pre_checks(self):
        """Validate inputs before execute(); the default checks ``required_params``.

        Override (and call super) to verify upstream partitions, e.g.
        ``self.assert_partition_has_data(Tables.STG_POS_TRANSACTIONS, "business_dt")``.
        """
        missing = [name for name in self.required_params if self.param(name) in (None, "")]
        if missing:
            raise ConfigError("%s requires parameter(s): %s (pass --param name=value)"
                              % (self.job_name, ", ".join(missing)), key=missing[0])
        self.logger.debug("Lineage: inputs=%s sources=%s outputs=%s paths=%s", list(self.input_tables),
                          list(self.input_sources), list(self.output_tables), list(self.output_paths))

    def execute(self):
        """Do the work and return a metrics dict; implemented by every job."""
        raise NotImplementedError("%s must implement execute()" % type(self).__name__)

    def post_run(self, result):
        """Hook called after the outcome is audited (notifications, cleanup); default logs only."""
        self.logger.debug("post_run: %s %s", result.status, result.run_id)

    def _interpret(self, returned):
        if returned is None:
            return STATUS_SUCCESS, {}
        if not isinstance(returned, dict):
            raise JobExecutionError("%s.execute() must return a dict of metrics, got %s"
                                    % (type(self).__name__, type(returned).__name__),
                                    job_name=self.job_name, run_id=self.run_id)
        metrics = collections.OrderedDict(returned)
        status = str(metrics.pop("status", None) or STATUS_SUCCESS).upper()
        if status not in _VALID_STATUSES:
            raise JobExecutionError("execute() returned unknown status %r" % status,
                                    job_name=self.job_name, run_id=self.run_id)
        if status == STATUS_FAILED:
            raise JobExecutionError(str(metrics.get("error") or "execute() reported FAILED"),
                                    job_name=self.job_name, run_id=self.run_id)
        if status == STATUS_SKIPPED:
            self.logger.info("Skipping %s for %s: %s", self.job_name, self.run_date_str,
                             metrics.get("skip_reason", "no reason given"))
        elif status == STATUS_PARTIAL:
            self.logger.warning("%s finished PARTIAL: %s", self.job_name, metrics.get("partial_reason", metrics))
        return status, metrics

    def _final_metrics(self, execute_metrics, elapsed):
        merged = collections.OrderedDict(self.metrics)
        merged.update(execute_metrics or {})
        merged.setdefault("duration_sec", round(elapsed, 3))
        if self.dry_run:
            merged["dry_run"] = True
        if self._tables_read:
            merged.setdefault("tables_read", list(self._tables_read))
        if self._tables_written:
            merged.setdefault("tables_written", list(self._tables_written))
        if self.input_sources:
            merged.setdefault("input_sources", list(self.input_sources))
        if self.output_paths:
            merged.setdefault("output_paths", list(self.output_paths))
        try:
            from store_analytics.version import full_version
            merged.setdefault("code_version", full_version())
        except ImportError:
            merged.setdefault("code_version", "unknown")
        return merged

    def _audit_finish(self, result):
        try:
            self.audit.finish(result.run_id, result.status, metrics=result.metrics, error_message=result.error)
        except Exception as exc:  # pylint: disable=broad-except
            self.logger.error("Audit finish failed for %s: %s", result.run_id, exc)
            if self.config.get_bool("audit.fail_job_on_audit_error", False) and result.status != STATUS_FAILED:
                return result._replace(status=STATUS_FAILED, error=describe_exception(exc))
        return result

    def _publish_metrics(self, result):
        if self.dry_run or not self.config.get_bool("metrics.enabled", False):
            return False
        publisher = optional_module(METRICS_PUBLISHER)
        if publisher is None or not hasattr(publisher, "publish_job_result"):
            return False
        try:
            publisher.publish_job_result(result, config=self.config)
        except Exception as exc:  # pylint: disable=broad-except
            self.logger.warning("Publishing metrics for %s failed: %s", result.run_id, exc)
            return False
        return True

    def _post_run(self, result):
        try:
            self.post_run(result)
        except Exception as exc:  # pylint: disable=broad-except
            self.logger.warning("post_run hook of %s raised: %s", self.job_name, exc)

    def _log_start(self):
        log_banner(self.logger, "START %s" % self.job_name, pipeline=self.pipeline, env=self.env,
                   run_date=self.run_date_str, run_id=self.run_id, dry_run=self.dry_run,
                   params=dict(self.params) or "-")

    def _log_finish(self, result):
        level = logging.ERROR if result.status == STATUS_FAILED else logging.INFO
        self.logger.log(level, "END %s status=%s duration=%s%s", self.job_name, result.status,
                        format_duration(result.metrics.get("duration_sec")),
                        " error=%s" % result.error if result.error else "")

    # ------------------------------------------------------------------------------------
    # parameters and metrics
    # ------------------------------------------------------------------------------------
    def param(self, name, default=None, cast=None):
        """Job parameter ``name`` (``--param name=value``) with optional casting.

        ``cast`` may be any callable; ``bool`` understands true/false/yes/no/1/0,
        ``datetime.date`` (or ``"date"``) parses dates and ``list`` splits on commas.
        """
        key = self._normalize_key(name)
        value = self.params.get(key, default)
        if value is None or cast is None:
            return value
        try:
            if cast is bool:
                return parse_bool(value)
            if cast in (datetime.date, "date"):
                return parse_date(value)
            if cast in (list, "list"):
                if isinstance(value, (list, tuple)):
                    return list(value)
                return [item.strip() for item in str(value).split(",") if item.strip()]
            if cast in (int, float) and isinstance(value, str):
                return cast(value.strip())
            return cast(value)
        except (TypeError, ValueError) as exc:
            raise ConfigError("invalid value %r for parameter %r of %s: %s" % (value, key, self.job_name, exc),
                              key=key)

    def require_param(self, name, cast=None):
        value = self.param(name, cast=cast)
        if value in (None, ""):
            raise ConfigError("%s requires --param %s=..." % (self.job_name, name), key=name)
        return value

    def add_metric(self, name, value):
        self.metrics[name] = value
        return value

    def increment_metric(self, name, delta=1):
        self.metrics[name] = (self.metrics.get(name) or 0) + delta
        return self.metrics[name]

    def skip(self, reason, **metrics):
        """Return value for execute() when there is nothing to do."""
        result = collections.OrderedDict([("status", STATUS_SKIPPED), ("skip_reason", reason)])
        result.update(metrics)
        return result

    def default_sql_params(self, extra=None):
        """hivevars every SQL file can rely on, plus the job params and ``extra``."""
        params = collections.OrderedDict([
            ("run_date", self.run_date_str),
            ("run_date_compact", compact(self.run_date)),
            ("business_dt", self.run_date_str),
            ("fiscal_period_id", fiscal_period_id(self.run_date)),
            ("env", self.env),
            ("run_id", self.run_id),
        ])
        params.update(self.params)
        params.update(extra or {})
        return params

    def run_sql_file(self, relative_path, params=None):
        """``self.sql.run_file`` with :meth:`default_sql_params` merged in."""
        return self.sql.run_file(relative_path, self.default_sql_params(params))

    # ------------------------------------------------------------------------------------
    # reading
    # ------------------------------------------------------------------------------------
    def partition_filter(self, column, value=None):
        """``"sale_dt = '2024-01-15'"`` for ``value`` (default: the run date)."""
        if value is None:
            value = self.run_date_str
        return "{} = {}".format(column, _sql_literal(value))

    def partition_range_filter(self, column, start, end):
        return "{} BETWEEN {} AND {}".format(column, _sql_literal(start), _sql_literal(end))

    def _filter_expression(self, partition_filter):
        if isinstance(partition_filter, dict):
            clauses = []
            for column, value in partition_filter.items():
                if isinstance(value, (list, tuple, set)):
                    clauses.append("{} IN ({})".format(column, ", ".join(_sql_literal(v) for v in sorted(value))))
                else:
                    clauses.append(self.partition_filter(column, value))
            return " AND ".join(clauses)
        if isinstance(partition_filter, tuple) and len(partition_filter) == 2:
            return self.partition_filter(partition_filter[0], partition_filter[1])
        return partition_filter

    def read_table(self, table_name, partition_filter=None, columns=None):
        """``spark.table(table_name)`` with an optional partition predicate and column projection.

        ``partition_filter`` may be a SQL string, a Column, ``{"col": value | [values]}`` or
        a ``(column, value)`` tuple.
        """
        self._check_registered(table_name)
        frame = self.spark.table(table_name)
        condition = self._filter_expression(partition_filter) if partition_filter is not None else None
        if condition is not None:
            frame = frame.where(condition)
        if columns:
            frame = frame.select(*list(columns))
        if table_name not in self._tables_read:
            self._tables_read.append(table_name)
        self.logger.info("Reading %s%s%s", table_name, " where %s" % condition if condition is not None else "",
                         " (%d columns)" % len(columns) if columns else "")
        return frame

    def assert_partition_has_data(self, table_name, column, value=None):
        """Raise PartitionNotFoundError when the partition is missing or empty."""
        condition = self.partition_filter(column, value)
        if not self.read_table(table_name, condition).take(1):
            raise PartitionNotFoundError("no rows in %s for %s" % (table_name, condition),
                                         table=table_name, partition=condition)
        return True

    def _check_registered(self, table_name):
        registry = optional_module(TABLE_REGISTRY)
        metadata = getattr(registry, "TABLE_METADATA", None) if registry is not None else None
        if metadata and table_name not in metadata:
            self.logger.debug("%s is not in table_registry.TABLE_METADATA", table_name)

    # ------------------------------------------------------------------------------------
    # writing
    # ------------------------------------------------------------------------------------
    def _target_schema(self, table_name):
        try:
            return self.spark.table(table_name).schema
        except Exception as exc:
            raise JobExecutionError("cannot resolve target table %s: %s" % (table_name, describe_exception(exc)),
                                    job_name=self.job_name, run_id=self.run_id) from exc

    def _table_partition_columns(self, table_name):
        columns = None
        try:
            columns = [column.name for column in self.spark.catalog.listColumns(table_name) if column.isPartition]
        except Exception as exc:  # pylint: disable=broad-except
            self.logger.debug("listColumns(%s) failed: %s", table_name, exc)
        registry = optional_module(TABLE_REGISTRY)
        registered = None
        known = registry is not None and table_name in (getattr(registry, "TABLE_METADATA", None) or {})
        if known and hasattr(registry, "partition_columns"):
            try:
                registered = list(registry.partition_columns(table_name) or [])
            except Exception:  # pylint: disable=broad-except
                registered = None
        if columns is None:
            return registered or []
        if registered is not None and [c.lower() for c in registered] != [c.lower() for c in columns]:
            self.logger.warning("Partition columns of %s differ: metastore %s vs table_registry %s",
                                table_name, columns, registered)
        return columns

    def _align_to_target(self, df, table_name, target_schema, partition_cols):
        """Select ``df`` in target column order, null-filling missing data columns."""
        from pyspark.sql import functions as F
        source = dict((name.lower(), name) for name in df.columns)
        partition_lower = set(name.lower() for name in partition_cols)
        target_lower = set(field.name.lower() for field in target_schema.fields)
        expressions, missing = [], []
        for field in target_schema.fields:
            source_name = source.get(field.name.lower())
            if source_name is not None:
                expressions.append(_quoted(source_name).alias(field.name))
                continue
            if field.name.lower() in partition_lower:
                raise SchemaMismatchError("partition column %s missing from frame written to %s"
                                          % (field.name, table_name), table=table_name,
                                          differences=[{"column_name": field.name, "change_type": "REMOVED"}])
            missing.append(field.name)
            expressions.append(F.lit(None).cast(field.dataType).alias(field.name))
        extra = [name for name in df.columns if name.lower() not in target_lower]
        if missing:
            if self.strict_write_schema:
                raise SchemaMismatchError("frame written to %s lacks columns %s" % (table_name, ", ".join(missing)),
                                          table=table_name,
                                          differences=[{"column_name": c, "change_type": "REMOVED"} for c in missing])
            self.logger.warning("%s: filling %d missing column(s) with NULL: %s", table_name, len(missing),
                                ", ".join(missing))
        if extra:
            self.logger.warning("%s: dropping %d column(s) not in the table: %s", table_name, len(extra),
                                ", ".join(extra))
        return df.select(*expressions)

    def _enable_dynamic_partitions(self):
        hive_utils = optional_module(HIVE_UTILS)
        if hive_utils is not None and hasattr(hive_utils, "set_dynamic_partition_conf"):
            hive_utils.set_dynamic_partition_conf(self.spark, self.config)
        else:
            self.spark.conf.set("hive.exec.dynamic.partition", "true")
            self.spark.conf.set("hive.exec.dynamic.partition.mode",
                                str(self.config.get("hive.dynamic_partition_mode", "nonstrict")))
            self.spark.conf.set("hive.exec.max.dynamic.partitions",
                                str(self.config.get("hive.max_dynamic_partitions", 5000)))
        # without this an overwrite of a datasource table drops every partition, not just ours
        self.spark.conf.set("spark.sql.sources.partitionOverwriteMode",
                            str(self.config.get("spark.partition_overwrite_mode", "dynamic")))

    def _prepare_for_write(self, df, partition_cols):
        output_files = self.param("output_files", cast=int)
        if output_files:
            return df.coalesce(max(1, output_files))
        if partition_cols and self.config.get_bool("spark.repartition_by_partition_cols", False):
            return df.repartition(*[_quoted(column) for column in partition_cols])
        return df

    def write_table(self, df, table_name, mode="overwrite", partition_cols=None):
        """Insert ``df`` into an existing Hive table.

        Columns are matched to the table by name (case-insensitive), missing data columns
        are null-filled (or rejected with ``strict_write_schema``), extra columns dropped,
        then the frame is written with ``insertInto`` which maps columns BY POSITION --
        the select above is what keeps a reordered frame from loading margin_amt into
        tax_amt (RDE-842).  Partitioned tables use dynamic partitions, so an overwrite
        replaces only the partitions present in ``df``.
        """
        if mode not in _WRITE_MODES:
            raise ValueError("write mode must be one of %s, got %r" % (_WRITE_MODES, mode))
        target_schema = self._target_schema(table_name)
        table_partitions = self._table_partition_columns(table_name)
        if partition_cols and table_partitions and [c.lower() for c in partition_cols] != \
                [c.lower() for c in table_partitions]:
            self.logger.warning("%s is partitioned by %s, not %s; using the table definition",
                                table_name, table_partitions, list(partition_cols))
        partitions = list(table_partitions or partition_cols or [])
        aligned = self._align_to_target(df, table_name, target_schema, partitions)
        if table_name not in self._tables_written:
            self._tables_written.append(table_name)

        if self.dry_run:
            self.logger.info("[dry-run] not writing %s (%s, %d columns, partitions=%s)", table_name, mode,
                             len(target_schema.fields), partitions or "-")
            return None

        if partitions:
            self._enable_dynamic_partitions()
        aligned = self._prepare_for_write(aligned, partitions)
        rows = None
        if self.config.get_bool("audit.count_rows_on_write", False):
            aligned = self.persist(aligned)
            rows = aligned.count()
        with Timer() as timer:
            aligned.write.insertInto(table_name, overwrite=(mode == "overwrite"))
        self.logger.info("Wrote %s row(s) to %s (%s) in %s", rows if rows is not None else "?", table_name,
                         mode, format_duration(timer.elapsed))
        if rows is not None:
            self.metrics["rows_written.%s" % table_name] = rows
        self.metrics["write_seconds.%s" % table_name] = round(timer.elapsed, 3)
        try:
            self.spark.catalog.refreshTable(table_name)
        except Exception as exc:  # pylint: disable=broad-except
            self.logger.debug("refreshTable(%s) failed: %s", table_name, exc)
        if self.config.get_bool("impala.refresh_after_write", True):
            self.refresh_impala(table_name)
        return None

    def refresh_impala(self, table_name):
        """``REFRESH <table>`` in Impala so the BI layer sees new files/partitions.

        Failures are logged and counted, not raised (the data is safely in Hive), unless
        ``impala.fail_on_refresh_error`` is set.
        """
        if not self.config.get_bool("impala.refresh_after_write", True):
            self.logger.debug("Impala refresh disabled; not refreshing %s", table_name)
            return None
        impala_utils = optional_module(IMPALA_UTILS)
        if impala_utils is None or not hasattr(impala_utils, "refresh_table"):
            self.logger.warning("impala_utils unavailable; %s not refreshed in Impala", table_name)
            return None
        try:
            impala_utils.refresh_table(table_name, config=self.config, dry_run=self.dry_run)
        except Exception as exc:  # pylint: disable=broad-except
            if self.config.get_bool("impala.fail_on_refresh_error", False):
                raise
            self.logger.warning("Impala REFRESH %s failed; Impala lags until the next refresh: %s",
                                table_name, describe_exception(exc))
            self.increment_metric("impala_refresh_failures")
            return None
        self.increment_metric("impala_refreshes")
        return None

    # ------------------------------------------------------------------------------------
    # caching
    # ------------------------------------------------------------------------------------
    def persist(self, df, storage_level=None):
        """Persist ``df`` and unpersist it automatically when the run ends."""
        if storage_level is None:
            from pyspark import StorageLevel
            storage_level = StorageLevel.MEMORY_AND_DISK
        persisted = df.persist(storage_level)
        self._persisted.append(persisted)
        return persisted

    def _release_persisted(self):
        while self._persisted:
            frame = self._persisted.pop()
            try:
                frame.unpersist()
            except Exception as exc:  # pylint: disable=broad-except
                self.logger.debug("unpersist failed: %s", exc)

    # ------------------------------------------------------------------------------------
    # command line
    # ------------------------------------------------------------------------------------
    @classmethod
    def _description(cls):
        doc = (cls.__doc__ or "").strip()
        first = doc.splitlines()[0].strip() if doc else ""
        return first or "Run store_analytics job {}".format(cls.job_name)

    @classmethod
    def exit_code(cls, result):
        if result is None or result.status == STATUS_FAILED:
            return EXIT_FAILURE
        if result.status == STATUS_PARTIAL:
            LOGGER.warning("%s finished PARTIAL; exiting 0 so downstream actions run", result.job_name)
        return EXIT_SUCCESS

    @classmethod
    def main(cls, argv=None):
        """Command-line entry point: ``sys.exit(MyJob.main())``.

        Parses the standard flags, loads configuration, configures logging, builds the
        SparkSession with the resolved profile, runs the job and maps the status to an
        exit code (FAILED -> 1, configuration problems -> 2).
        """
        parser = build_job_arg_parser(cls._description())
        args = parser.parse_args(argv)
        try:
            validate_date_window(args)
            params = params_from_args(args)
        except (ValueError, argparse.ArgumentTypeError) as exc:
            parser.error(str(exc))
        try:
            config = load_config(args.env, args.config_dir)
            profile = resolve_profile_name(cls.job_name, config, requested=args.spark_profile,
                                           fallback=cls.spark_profile)
        except ConfigError as exc:
            sys.stderr.write("store_analytics: configuration error: %s\n" % exc)
            return EXIT_CONFIG_ERROR
        configure_logging(config, level=args.log_level)
        run_date = resolve_run_date(args)
        spark = None
        try:
            spark = get_spark_session(cls.job_name, config, profile=profile)
            job = cls(spark, config, run_date, dry_run=args.dry_run, params=params)
            result = job.run()
        except Exception as exc:  # pylint: disable=broad-except
            LOGGER.exception("Job %s could not be run: %s", cls.job_name, describe_exception(exc))
            return EXIT_FAILURE
        finally:
            if spark is not None and config.get_bool("spark.stop_session_on_exit", True):
                stop_spark_session(spark)
        return cls.exit_code(result)
