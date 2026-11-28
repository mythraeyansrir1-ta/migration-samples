"""
Base class of every report job.

``ReportJob.execute()`` is a fixed sequence::

    schedule gate  ->  build_report()  ->  render (html/csv/xlsx/json)  ->  copy to the HDFS
    export dir  ->  distribute (e-mail / SFTP)  ->  metrics

Subclasses implement :meth:`ReportJob.build_report` and return a
:class:`~store_analytics.reporting.report_formatter.ReportDocument`.  Report settings come from
``reports.<report_name>`` in config/reports.yaml (see :func:`load_report_spec`).

SQL built by reports
--------------------
Some reports read marts through Impala (the flash reports, the KPI view) where the job has to
send SQL text instead of using the DataFrame API.  Table and column names that end up in such
text are checked with :func:`_validate_identifier` -- a strict whitelist regex -- before they
are formatted into the statement, and literal values go through :func:`sql_literal`.  Only
names from code or config ever reach :func:`build_select`; never pass user input as a column.
"""
import datetime
import logging
import os
import re
from collections import OrderedDict, namedtuple

from store_analytics.common.config_loader import parse_bool
from store_analytics.common.constants import STATUS_PARTIAL
from store_analytics.common.date_utils import (
    compact,
    fiscal_period_id,
    format_date,
    is_fiscal_period_end,
    is_month_end,
    is_week_end,
    parse_date,
)
from store_analytics.common.exceptions import ConfigError, JobExecutionError
from store_analytics.common.job_base import SparkJob
from store_analytics.reporting.report_formatter import (
    FORMATS,
    ReportDocument,
    render_outputs,
    table_from_frame,
)

LOG = logging.getLogger(__name__)

SCHEDULES = ("daily", "weekly", "period_end", "monthly", "on_demand")
#: keys of the ``reports`` config section that are not report definitions
RESERVED_KEYS = ("defaults", "sftp_targets", "distribution")
DEFAULT_LOCAL_REPORT_DIR = "/var/tmp/synthmart/reports"
DEFAULT_MAX_ROWS = 5000

_IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,127}$")
_QUALIFIED_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,127}(\.[A-Za-z_][A-Za-z0-9_]{0,127})?$")
_OPERATORS = ("=", "<>", "<", "<=", ">", ">=", "IN", "NOT IN", "LIKE", "IS NULL", "IS NOT NULL", "BETWEEN")
_SQL_KEYWORDS = frozenset(("select", "from", "where", "drop", "insert", "delete", "update", "union", "table",
                           "alter", "create", "grant", "revoke", "truncate", "exec", "execute"))

ReportSpec = namedtuple("ReportSpec", "name title source formats recipients cc sftp_target schedule owner "
                                      "max_rows engine options")


# -------------------------------------------------------------------------------------------
# config
# -------------------------------------------------------------------------------------------
def report_names(config):
    """Configured report names (``reports.*`` minus the reserved keys)."""
    section = config.get("reports") or {}
    return sorted(name for name in section if name not in RESERVED_KEYS)


def load_report_spec(config, report_name):
    """:class:`ReportSpec` for ``report_name`` merged over ``reports.defaults``."""
    section = config.get("reports") or {}
    if report_name in RESERVED_KEYS:
        raise ConfigError("%s is a reserved key of the reports section" % report_name, key="reports")
    entry = section.get(report_name)
    if entry is None:
        raise ConfigError("report %r is not configured in reports.yaml (configured: %s)"
                          % (report_name, ", ".join(report_names(config)) or "none"),
                          key="reports.%s" % report_name)
    merged = dict(section.get("defaults") or {})
    merged.update(entry)
    formats = [str(f).lower() for f in (merged.get("formats") or ["html"])]
    unknown = [f for f in formats if f not in FORMATS]
    if unknown:
        raise ConfigError("report %s: unsupported format(s) %s" % (report_name, ", ".join(unknown)),
                          key="reports.%s.formats" % report_name)
    schedule = str(merged.get("schedule") or "daily").lower()
    if schedule not in SCHEDULES:
        raise ConfigError("report %s: schedule must be one of %s, got %r" % (report_name, SCHEDULES, schedule),
                          key="reports.%s.schedule" % report_name)
    known = set(ReportSpec._fields) | {"title", "cc"}
    options = dict((k, v) for k, v in merged.items() if k not in known)
    return ReportSpec(
        name=report_name,
        title=merged.get("title") or report_name.replace("_", " ").title(),
        source=merged.get("source"),
        formats=tuple(formats),
        recipients=tuple(merged.get("recipients") or ()),
        cc=tuple(merged.get("cc") or ()),
        sftp_target=merged.get("sftp_target"),
        schedule=schedule,
        owner=merged.get("owner"),
        max_rows=int(merged.get("max_rows") or DEFAULT_MAX_ROWS),
        engine=str(merged.get("engine") or "spark").lower(),
        options=options,
    )


# -------------------------------------------------------------------------------------------
# SQL text helpers
# -------------------------------------------------------------------------------------------
def _validate_identifier(name, what="column"):
    """Return ``name`` when it is a plain SQL identifier, else raise ValueError.

    Letters, digits and underscores, starting with a letter or underscore, at most 128
    characters, and not a statement keyword.  Used for every table/column name that is
    formatted into SQL text.
    """
    text = str(name or "")
    if not _IDENTIFIER_RE.match(text) or text.lower() in _SQL_KEYWORDS:
        raise ValueError("invalid %s name for report SQL: %r" % (what, name))
    return text


def _validate_table(name):
    text = str(name or "")
    if not _QUALIFIED_RE.match(text):
        raise ValueError("invalid table name for report SQL: %r" % (name,))
    for part in text.split("."):
        _validate_identifier(part, "table")
    return text


def sql_literal(value):
    """SQL literal for a filter value (strings quoted and escaped, dates ISO, numbers bare)."""
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "TRUE" if value else "FALSE"
    if isinstance(value, (int, float)):
        return repr(value)
    if isinstance(value, (datetime.date, datetime.datetime)):
        value = format_date(value)
    text = str(value).replace("\\", "\\\\").replace("'", "\\'")
    return "'%s'" % text


def build_where(filters):
    """``filters``: list of ``(column, operator, value)``; returns the predicate text or ''."""
    clauses = []
    for column, operator, value in filters or []:
        column = _validate_identifier(column)
        operator = str(operator).upper().strip()
        if operator not in _OPERATORS:
            raise ValueError("unsupported operator %r" % operator)
        if operator in ("IS NULL", "IS NOT NULL"):
            clauses.append("%s %s" % (column, operator))
        elif operator in ("IN", "NOT IN"):
            values = list(value or [])
            if not values:
                raise ValueError("%s needs at least one value for column %s" % (operator, column))
            clauses.append("%s %s (%s)" % (column, operator, ", ".join(sql_literal(v) for v in values)))
        elif operator == "BETWEEN":
            low, high = value
            clauses.append("%s BETWEEN %s AND %s" % (column, sql_literal(low), sql_literal(high)))
        else:
            clauses.append("%s %s %s" % (column, operator, sql_literal(value)))
    return " AND ".join(clauses)


def build_select(table, columns, filters=None, order_by=None, limit=None):
    """``SELECT`` text over whitelisted identifiers (Impala and Spark compatible)."""
    table = _validate_table(table)
    select_list = ", ".join(_validate_identifier(c) for c in columns) if columns else "*"
    sql = "SELECT %s FROM %s" % (select_list, table)
    where = build_where(filters)
    if where:
        sql += " WHERE " + where
    if order_by:
        terms = []
        for term in order_by:
            name, _, direction = str(term).partition(" ")
            direction = direction.strip().upper() or "ASC"
            if direction not in ("ASC", "DESC"):
                raise ValueError("invalid sort direction %r" % direction)
            terms.append("%s %s" % (_validate_identifier(name), direction))
        sql += " ORDER BY " + ", ".join(terms)
    if limit is not None:
        sql += " LIMIT %d" % int(limit)
    return sql


# -------------------------------------------------------------------------------------------
# job
# -------------------------------------------------------------------------------------------
class ReportJob(SparkJob):
    """Template for report jobs; subclasses set ``report_name`` and implement build_report()."""

    report_name = None
    spark_profile = "reporting"

    def __init__(self, spark, config, run_date, dry_run=False, params=None):
        super(ReportJob, self).__init__(spark, config, run_date, dry_run=dry_run, params=params)
        if not self.report_name:
            raise ConfigError("%s must define report_name" % type(self).__name__)
        self.spec = load_report_spec(self.config, self.report_name)
        self._distributor = None

    # -- configuration helpers ----------------------------------------------------------
    def option(self, name, default=None, cast=None):
        """Report option from reports.yaml, overridable with ``--param name=value``.

        ``cast`` defaults to ``bool`` when ``default`` is a bool, so ``--param x=false`` works.
        """
        if cast is None and isinstance(default, bool):
            cast = bool
        value = self.param(name)
        if value in (None, ""):
            value = self.spec.options.get(name, default)
        if value is None or cast is None:
            return value
        if cast is bool:
            return parse_bool(value)
        return cast(value)

    @property
    def engine(self):
        return str(self.param("engine") or self.spec.engine).lower()

    @property
    def formats(self):
        requested = self.param("formats", cast=list)
        return tuple(requested) if requested else self.spec.formats

    # -- schedule -----------------------------------------------------------------------
    def schedule_gate(self):
        """Reason to skip today's run, or None.  ``--param force=true`` always runs."""
        if self.param("force", False, cast=bool):
            return None
        schedule = self.spec.schedule
        if schedule == "weekly" and not is_week_end(self.run_date):
            return "weekly report runs on the fiscal week end (Saturday); %s is not one" % self.run_date_str
        if schedule == "period_end" and not is_fiscal_period_end(self.run_date):
            return "period-end report; %s is not the last day of %s" % (self.run_date_str,
                                                                        fiscal_period_id(self.run_date))
        if schedule == "monthly" and not is_month_end(self.run_date):
            return "monthly report runs on the last calendar day of the month"
        if schedule == "on_demand" and not self.param("requested_by"):
            return "on-demand report needs --param requested_by=<user>"
        return None

    # -- template -----------------------------------------------------------------------
    def build_report(self):
        """Return the :class:`ReportDocument` for the run date (or None when there is no data)."""
        raise NotImplementedError("%s must implement build_report()" % type(self).__name__)

    def execute(self):
        reason = self.schedule_gate()
        if reason:
            return self.skip(reason, report=self.report_name)
        document = self.build_report()
        if document is None:
            return self.skip("no data for %s on %s" % (self.report_name, self.run_date_str),
                             report=self.report_name)
        if not document.tables:
            raise JobExecutionError("report %s produced no sections" % self.report_name,
                                    job_name=self.job_name, run_id=self.run_id)
        document.metadata.setdefault("run_id", self.run_id)
        document.metadata.setdefault("env", self.env)
        document.metadata.setdefault("engine", self.engine)
        outputs = render_outputs(document, self.local_output_dir(), self.formats)
        exported = self.publish_to_hdfs(outputs)
        metrics = OrderedDict([
            ("report", self.report_name),
            ("sections", len(document.tables)),
            ("report_rows", document.row_count),
            ("files_rendered", sum(len(v) for v in outputs.values())),
            ("files_exported", len(exported)),
        ])
        for table in document.tables:
            metrics["rows.%s" % table.name] = len(table)
        if self.param("distribute", True, cast=bool):
            result = self.distribute(document, outputs)
            metrics["emailed"] = result.emailed
            metrics["sftp_files"] = len(result.sftp_files)
            if result.errors:
                metrics["status"] = STATUS_PARTIAL
                metrics["partial_reason"] = "; ".join(result.errors)[:500]
        else:
            metrics["emailed"] = False
            self.logger.info("Distribution disabled for this run (--param distribute=false)")
        metrics.update(self.extra_metrics(document))
        return metrics

    def extra_metrics(self, document):
        """Report specific metrics added to the audit record; default none."""
        return {}

    # -- document helpers ---------------------------------------------------------------
    def new_document(self, subtitle=None, title=None):
        return ReportDocument(self.report_name, title or self.spec.title, self.run_date, subtitle=subtitle,
                              metadata=OrderedDict([("job_name", self.job_name),
                                                    ("fiscal_period_id", fiscal_period_id(self.run_date))]))

    def section(self, name, title, df, column_formats=None, max_rows=None, note=None, column_labels=None):
        return table_from_frame(name, title, df, column_formats=column_formats,
                                max_rows=max_rows or self.spec.max_rows, note=note, column_labels=column_labels)

    def latest_partition_value(self, table_name, column, on_or_before=None, max_lag_days=None):
        """Newest ``column`` value of ``table_name`` not after ``on_or_before`` (default run date)."""
        from pyspark.sql import functions as F
        bound = format_date(parse_date(on_or_before)) if on_or_before else self.run_date_str
        frame = self.read_table(table_name, "%s <= '%s'" % (_validate_identifier(column), bound), columns=[column])
        latest = frame.agg(F.max(F.col(column)).alias("latest")).collect()[0]["latest"]
        if latest is None:
            return None
        if max_lag_days is not None:
            lag = (parse_date(bound) - parse_date(str(latest)[:10])).days
            if lag > int(max_lag_days):
                self.logger.warning("Latest %s of %s is %s, %d days before %s (limit %s)", column, table_name,
                                    latest, lag, bound, max_lag_days)
                return None
        return str(latest)

    # -- Impala -------------------------------------------------------------------------
    def _impala(self):
        import importlib
        return importlib.import_module("store_analytics.common.impala_utils")

    def query_impala_file(self, relative_path, params=None):
        """Render a ``sql/`` file (``${hivevar:...}``) and run it through impala-shell.

        Returns a list of row dicts (all values strings or None).
        """
        from store_analytics.common.sql_runner import strip_comments
        text = strip_comments(self.sql.rendered(relative_path, dict(params or {})))
        impala = self._impala()
        output = impala.run_impala_query(text, config=self.config, dry_run=False, delimited=True)
        rows = impala.parse_delimited_output(output)
        self.logger.info("Impala %s returned %d row(s)", relative_path, len(rows))
        return rows

    def query_impala(self, table, columns, filters=None, order_by=None, limit=None):
        sql = build_select(table, columns, filters=filters, order_by=order_by, limit=limit)
        impala = self._impala()
        rows = impala.parse_delimited_output(impala.run_impala_query(sql, config=self.config, delimited=True))
        self.logger.info("Impala query on %s returned %d row(s)", table, len(rows))
        return rows

    # -- output -------------------------------------------------------------------------
    def local_output_dir(self):
        root = self.config.get("paths.local_report_dir") or DEFAULT_LOCAL_REPORT_DIR
        override = self.param("local_output_dir")
        if override:
            return str(override)
        return os.path.join(root, self.report_name, compact(self.run_date))

    def export_dir(self):
        if self.paths is None:
            return "/data/synthmart/exports/%s/%s" % (self.report_name, compact(self.run_date))
        return self.paths.export_dir(self.report_name, self.run_date)

    def export_enabled(self):
        return self.param("export_to_hdfs", self.config.get_bool("reports.distribution.export_to_hdfs", True),
                          cast=bool)

    def publish_to_hdfs(self, outputs):
        """Copy the rendered files to ``/data/synthmart/exports/<report>/<yyyymmdd>/``."""
        if not self.export_enabled():
            return []
        from store_analytics.common.hdfs_utils import HdfsClient
        client = HdfsClient(self.config, dry_run=self.dry_run)
        target = self.export_dir()
        client.mkdir(target)
        exported = []
        for paths in outputs.values():
            for path in paths:
                remote = "%s/%s" % (target.rstrip("/"), os.path.basename(path))
                client.put(path, remote, overwrite=True)
                exported.append(remote)
        self.logger.info("Exported %d file(s) to %s", len(exported), target)
        return exported

    @property
    def distributor(self):
        if self._distributor is None:
            from store_analytics.reporting.report_distribution import ReportDistributor
            self._distributor = ReportDistributor(self.config, dry_run=self.dry_run)
        return self._distributor

    def email_subject(self, document):
        return "%s - %s" % (document.title, self.run_date_str)

    def distribute(self, document, outputs):
        return self.distributor.distribute(self.spec, document, outputs, subject=self.email_subject(document),
                                           run_date=self.run_date)
