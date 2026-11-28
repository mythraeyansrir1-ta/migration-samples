"""
Partition health and data freshness checks.

``PartitionHealthJob`` (job ``dq_partition_health``) walks the partitioned warehouse tables and
for the trailing window looks for

* MISSING partitions - an expected value (every day, every Sunday week start, every month,
  every fiscal period, depending on the partition column) that the metastore does not know;
* EMPTY partitions - registered, but the directory holds no data (0 files or 0 bytes);
* ORPHAN registrations - registered, but the directory is gone (manual ``hdfs dfs -rm``);
* SMALL_FILES - many files far below the HDFS block size, a candidate for maint_compaction.

``DataFreshnessJob`` (job ``dq_freshness``) checks ``sla.freshness`` in config/sla.yaml: the
newest partition of each table may lag the run date by at most ``max_lag_days``.

Both append to ``synth_audit.dq_check_results`` (rule types PARTITION_HEALTH and
PARTITION_FRESHNESS) and alert on CRITICAL findings.
"""
import subprocess
from collections import OrderedDict

from store_analytics.common import hive_utils, partition_utils
from store_analytics.common.constants import DQ_ERROR, DQ_FAIL, DQ_PASS, DQ_WARN
from store_analytics.common.date_utils import (
    add_days,
    fiscal_period_from_id,
    fiscal_periods_between,
    format_date,
    format_fiscal_period_id,
    month_end,
    parse_date,
    parse_month_id,
    utc_now,
)
from store_analytics.common.dq_framework import DqResult, results_to_dataframe, summarize
from store_analytics.common.job_base import SparkJob
from store_analytics.common.table_registry import Tables, all_tables, get_metadata, table_location

HEALTH_RULE_TYPE = "PARTITION_HEALTH"
FRESHNESS_RULE_TYPE = "PARTITION_FRESHNESS"
DEFAULT_LAYERS = ("raw", "stage", "core", "features", "mart")
WEEKLY_COLUMNS = ("week_start_dt", "as_of_week")
MONTHLY_COLUMNS = ("snapshot_month", "promo_end_month")
PERIOD_COLUMNS = ("fiscal_period_id", "period_id")
#: default look-back in days per partition frequency
LOOKBACK_DAYS = {"daily": 7, "weekly": 28, "monthly": 92, "period": 120}
#: a missing or empty partition of these stops the morning reports
CRITICAL_TABLES = (
    Tables.STG_POS_TRANSACTIONS, Tables.STG_POS_LINE_ITEMS, Tables.FACT_SALES_LINE, Tables.FACT_SALES_TXN,
    Tables.MART_DAILY_STORE_SALES, Tables.MART_EXEC_KPI_DASHBOARD,
)
#: feeds that only deliver on trading days / when there is something to send
SPARSE_TABLES = (Tables.RAW_PRICE_HISTORY, Tables.RAW_PROMOTIONS, Tables.STG_PRICE_HISTORY, Tables.STG_FX_RATES,
                 Tables.MART_PROMO_EFFECTIVENESS, Tables.MART_DEMAND_FORECAST)
SMALL_FILE_MB = 32
SMALL_FILE_MIN_COUNT = 50
FILES_CHECKED_PER_TABLE = 3


def partition_frequency(column):
    if column in WEEKLY_COLUMNS:
        return "weekly"
    if column in MONTHLY_COLUMNS:
        return "monthly"
    if column in PERIOD_COLUMNS:
        return "period"
    return "daily"


def expected_values(column, start, end):
    """Partition values ``column`` should have for ``[start, end]``."""
    frequency = partition_frequency(column)
    if frequency == "period":
        return [format_fiscal_period_id(p.fiscal_year, p.fiscal_period) for p in fiscal_periods_between(start, end)
                if p.period_end <= parse_date(end)]
    if frequency == "weekly":
        values = partition_utils.expected_partitions(start, end, "weekly")
        # the current week's partition is only written on the fiscal week end
        return [v for v in values if add_days(parse_date(v), 6) <= parse_date(end)]
    if frequency == "monthly":
        return [v for v in partition_utils.expected_partitions(start, end, "monthly")
                if month_end(parse_month_id(v)) <= parse_date(end)]
    return partition_utils.expected_partitions(start, end, "daily")


def partition_as_of_date(column, value):
    """Date up to which a partition value carries data (week end, month end, period end)."""
    frequency = partition_frequency(column)
    if frequency == "weekly":
        return add_days(parse_date(value), 6)
    if frequency == "monthly":
        return month_end(parse_month_id(value))
    if frequency == "period":
        return fiscal_period_from_id(value).period_end
    return parse_date(value)


def hdfs_count_summary(path):
    """``{"dirs", "files", "bytes"}`` of ``path`` from ``hdfs dfs -count``.

    Calls the client directly instead of hdfs_utils.HdfsClient.count: the wrapper retries
    transient NameNode errors for minutes per call and this check issues a few hundred
    calls per run (RDE-1460).  Raises CalledProcessError when the path does not exist.
    """
    output = subprocess.check_output("hdfs dfs -count " + path, shell=True, stderr=subprocess.STDOUT)
    if isinstance(output, bytes):
        output = output.decode("utf-8", "replace")
    for line in output.splitlines():
        parts = line.split()
        if len(parts) >= 4 and parts[0].isdigit():
            return {"dirs": int(parts[0]), "files": int(parts[1]), "bytes": int(parts[2])}
    raise ValueError("unexpected hdfs dfs -count output for %s: %r" % (path, output[:200]))


def _result(rule_suffix, rule_type, table, column, severity, failed, observed, threshold, details, total=None):
    status = DQ_PASS
    if failed:
        status = DQ_FAIL if severity == "CRITICAL" else DQ_WARN
    clean = OrderedDict((k, str(v)) for k, v in details.items() if v is not None)
    if rule_type == HEALTH_RULE_TYPE:
        rule_id = "partition_health.%s.%s" % (table, rule_suffix)
    else:
        rule_id = "freshness.%s" % table
    return DqResult(rule_id, rule_type, table, column, severity, status, observed, threshold, None, total, [], clean)


class PartitionHealthJob(SparkJob):
    """Find missing, empty, orphaned and fragmented partitions of the warehouse tables."""

    job_name = "dq_partition_health"
    pipeline = "data_quality"
    # metastore partitions + HDFS directory statistics; no table data is read
    input_tables = ()
    input_sources = ("hdfs:/data/synthmart/raw", "hdfs:/data/synthmart/warehouse", "hdfs:/user/hive/warehouse")
    output_tables = (Tables.AUDIT_DQ_CHECK_RESULTS,)
    spark_profile = "small"

    def __init__(self, spark, config, run_date, dry_run=False, params=None):
        super(PartitionHealthJob, self).__init__(spark, config, run_date, dry_run=dry_run, params=params)
        self.results = []

    def tables_in_scope(self):
        explicit = self.param("tables", cast=list)
        if explicit:
            return explicit
        tables = []
        for layer in self.param("layers", cast=list) or list(DEFAULT_LAYERS):
            tables.extend(t for t in all_tables(layer=layer, include_views=False)
                          if get_metadata(t)["partition_cols"])
        return tables

    def severity_of(self, table):
        return "CRITICAL" if table in CRITICAL_TABLES else "WARN"

    def window(self, column):
        days = self.param("lookback_days", cast=int) or LOOKBACK_DAYS[partition_frequency(column)]
        return add_days(self.run_date, -(days - 1)), self.run_date

    def registered_values(self, table, column):
        partitions = hive_utils.list_table_partitions(self.spark, table)
        values = []
        for spec in partitions:
            value = spec.get(column)
            if value not in (None, "", partition_utils.HIVE_DEFAULT_PARTITION) and value not in values:
                values.append(value)
        return sorted(values)

    def check_missing(self, table, column, registered):
        start, end = self.window(column)
        expected = expected_values(column, start, end)
        missing = partition_utils.missing_partitions(registered, expected)
        severity = "WARN" if table in SPARSE_TABLES else self.severity_of(table)
        return _result("missing", HEALTH_RULE_TYPE, table, column, severity, bool(missing), float(len(missing)), 0.0,
                       OrderedDict([("window", "%s..%s" % (format_date(start), format_date(end))),
                                    ("expected", len(expected)),
                                    ("missing_values", ",".join(missing[:31]) or None)]), total=len(expected))

    def check_files(self, table, column, registered):
        results = []
        location = table_location(table, self.config)
        start, end = self.window(column)
        in_window = [v for v in registered if v >= expected_floor(column, start)]
        small_mb = float(self.param("small_file_mb") or SMALL_FILE_MB)
        for value in sorted(in_window, reverse=True)[:FILES_CHECKED_PER_TABLE]:
            path = "%s/%s" % (location.rstrip("/"), partition_utils.build_partition_path({column: value}))
            severity = self.severity_of(table)
            try:
                stats = hdfs_count_summary(path)
            except (subprocess.CalledProcessError, ValueError, OSError) as exc:
                self.logger.warning("%s=%s of %s is registered but %s is not readable: %s", column, value, table,
                                    path, exc)
                results.append(_result("orphan", HEALTH_RULE_TYPE, table, column, severity, True, 1.0, 0.0,
                                       OrderedDict([("partition", value), ("path", path)])))
                continue
            if stats["files"] == 0 or stats["bytes"] == 0:
                results.append(_result("empty", HEALTH_RULE_TYPE, table, column, severity, True, 0.0, 1.0,
                                       OrderedDict([("partition", value), ("path", path),
                                                    ("files", stats["files"]), ("bytes", stats["bytes"])])))
                continue
            avg_mb = stats["bytes"] / float(stats["files"]) / 1048576.0
            fragmented = stats["files"] >= SMALL_FILE_MIN_COUNT and avg_mb < small_mb
            results.append(_result("small_files", HEALTH_RULE_TYPE, table, column, "INFO" if not fragmented
                                   else "WARN", fragmented, round(avg_mb, 3), small_mb,
                                   OrderedDict([("partition", value), ("files", stats["files"]),
                                                ("bytes", stats["bytes"]),
                                                ("hint", "run maint_compaction" if fragmented else None)]),
                                   total=stats["files"]))
        return results

    def check_table(self, table):
        meta = get_metadata(table)
        column = meta["partition_cols"][0]
        try:
            registered = self.registered_values(table, column)
        except Exception as exc:  # pylint: disable=broad-except
            self.logger.error("SHOW PARTITIONS %s failed: %s", table, exc)
            return [DqResult("partition_health.%s.missing" % table, HEALTH_RULE_TYPE, table, column,
                             self.severity_of(table), DQ_ERROR, None, None, None, None, [],
                             OrderedDict([("error", str(exc)[:500])]))]
        results = [self.check_missing(table, column, registered)]
        if self.param("check_files", default=True, cast=bool) and registered:
            results.extend(self.check_files(table, column, registered))
        return results

    def execute(self):
        tables = self.tables_in_scope()
        results = []
        for table in tables:
            results.extend(self.check_table(table))
        self.results = results
        self.write_table(results_to_dataframe(self.spark, results, self.run_id, self.run_date),
                         Tables.AUDIT_DQ_CHECK_RESULTS, mode="append")
        notify_results(self, results, "Partition health")
        summary = summarize(results)
        return OrderedDict([
            ("tables_checked", len(tables)),
            ("missing_partitions", int(sum(r.observed_value or 0 for r in results
                                           if r.rule_id.endswith(".missing") and r.status != DQ_ERROR))),
            ("empty_partitions", sum(1 for r in results if r.rule_id.endswith(".empty"))),
            ("orphan_partitions", sum(1 for r in results if r.rule_id.endswith(".orphan"))),
            ("fragmented_partitions", sum(1 for r in results if r.rule_id.endswith(".small_files")
                                          and r.status != DQ_PASS)),
            ("blocking", summary["blocking"]),
        ])


def expected_floor(column, start):
    """Smallest partition value inside a window starting at ``start`` (string comparable)."""
    frequency = partition_frequency(column)
    if frequency == "monthly":
        return format_date(start, "%Y-%m")
    if frequency == "period":
        periods = fiscal_periods_between(start, start)
        return format_fiscal_period_id(periods[0].fiscal_year, periods[0].fiscal_period) if periods else ""
    if frequency == "weekly":
        return format_date(add_days(start, -6))
    return format_date(start)


def notify_results(job, results, title):
    bad = [r for r in results if r.status in (DQ_FAIL, DQ_ERROR, DQ_WARN)]
    if not bad or not job.param("notify", default=True, cast=bool):
        return None
    from store_analytics.monitoring.alerting import AlertManager, format_alert_body, render_html_table

    rows = [OrderedDict([("check", r.rule_id), ("severity", r.severity), ("status", r.status),
                         ("observed", r.observed_value), ("threshold", r.threshold_value),
                         ("detail", "; ".join("%s=%s" % kv for kv in list(r.details.items())[:3]))]) for r in bad]
    severity = "CRITICAL" if any(r.severity == "CRITICAL" and r.status in (DQ_FAIL, DQ_ERROR) for r in bad) \
        else "WARN"
    body = format_alert_body("%s %s" % (title, job.run_date_str), "%d finding(s)." % len(bad),
                             [("Findings", render_html_table(rows))])
    AlertManager(job.config, dry_run=job.dry_run).notify(severity, "%s %s: %d finding(s)"
                                                         % (title, job.run_date_str, len(bad)), body)
    return severity


class DataFreshnessJob(SparkJob):
    """Check that the newest partition of each table in sla.freshness is recent enough."""

    job_name = "dq_freshness"
    pipeline = "data_quality"
    input_tables = (
        Tables.STG_POS_TRANSACTIONS, Tables.STG_ECOM_ORDERS, Tables.STG_CLICKSTREAM_EVENTS, Tables.STG_CUSTOMER_CDC,
        Tables.STG_INVENTORY_SNAPSHOT, Tables.STG_FX_RATES, Tables.FACT_SALES_LINE, Tables.FACT_SALES_TXN,
        Tables.FACT_RETURNS, Tables.FACT_INVENTORY_DAILY, Tables.FACT_WEB_SESSIONS, Tables.BRIDGE_PRICE_PROMO_DAILY,
        Tables.FEAT_CUSTOMER_RFM_DAILY, Tables.FEAT_PRODUCT_DEMAND, Tables.FEAT_CUSTOMER_LTV_HISTORY,
        Tables.MART_DAILY_STORE_SALES, Tables.MART_CUSTOMER_MODEL_SCORES, Tables.MART_CUSTOMER_360,
        Tables.MART_DEMAND_FORECAST, Tables.MART_INVENTORY_HEALTH, Tables.MART_EXEC_KPI_DASHBOARD,
    )
    output_tables = (Tables.AUDIT_DQ_CHECK_RESULTS,)
    spark_profile = "small"

    def __init__(self, spark, config, run_date, dry_run=False, params=None):
        super(DataFreshnessJob, self).__init__(spark, config, run_date, dry_run=dry_run, params=params)
        self.results = []

    def freshness_specs(self):
        specs = self.config.get("sla.freshness") or {}
        wanted = self.param("tables", cast=list)
        return OrderedDict((t, s) for t, s in specs.items() if not wanted or t in wanted)

    def check_table(self, table, spec):
        column = spec.get("partition_column")
        max_lag = int(spec.get("max_lag_days", 1))
        severity = str(spec.get("severity", "WARN")).upper()
        try:
            latest = partition_utils.latest_partition(self.spark, table, column)
        except Exception as exc:  # pylint: disable=broad-except
            self.logger.error("Latest partition of %s unknown: %s", table, exc)
            return DqResult("freshness.%s" % table, FRESHNESS_RULE_TYPE, table, column, severity, DQ_ERROR, None,
                            float(max_lag), None, None, [], OrderedDict([("error", str(exc)[:500])]))
        if latest is None:
            return _result(None, FRESHNESS_RULE_TYPE, table, column, severity, True, None, float(max_lag),
                           OrderedDict([("reason", "no partitions")]))
        as_of = partition_as_of_date(column, latest)
        lag = (self.run_date - as_of).days
        return _result(None, FRESHNESS_RULE_TYPE, table, column, severity, lag > max_lag, float(lag), float(max_lag),
                       OrderedDict([("latest_partition", latest), ("data_as_of", format_date(as_of))]))

    def execute(self):
        specs = self.freshness_specs()
        if not specs:
            return self.skip("sla.freshness is empty")
        results = [self.check_table(table, spec) for table, spec in specs.items()]
        self.results = results
        self.write_table(results_to_dataframe(self.spark, results, self.run_id, self.run_date),
                         Tables.AUDIT_DQ_CHECK_RESULTS, mode="append")
        notify_results(self, results, "Data freshness")
        stale = [r.table_name for r in results if r.status != DQ_PASS]
        return OrderedDict([("tables_checked", len(results)), ("tables_stale", len(stale)),
                            ("stale_tables", ",".join(stale)),
                            ("checked_at", utc_now().strftime("%Y-%m-%d %H:%M:%S"))])


if __name__ == "__main__":
    import sys
    sys.exit(PartitionHealthJob.main())
