"""
Layer-to-layer row count reconciliation (job ``dq_reconciliation``).

For one business date the job follows every record count through the pipeline and writes one
row per hop into ``synth_audit.row_count_reconciliation`` (partition ``business_dt``):

``landing -> raw``   control file RECORD_COUNT (or ``records_read`` of ``_INGEST_STATS.json``
                     for feeds without control files) against the rows in the raw partition;
                     ``records_rejected`` of the ingest stats is the expected loss.
``raw -> stage``     rows in the raw partition against the staged rows carrying that
                     ``ingest_dt``; the expected loss comes from the staging job's audit metrics
                     (filtered_rows + rejected_rows + duplicate_rows, see stage_base).
``stage -> core``    staged POS lines / headers / returns of the business date against the facts
                     built from them; VOID and NO_SALE receipts (and lines of such receipts) never
                     reach the facts and are counted as expected loss.  Web/app orders are
                     followed item by item (``size(items)``) into the ECOM lines of the fact;
                     cancelled, payment-failed and fraud-rejected orders are expected loss.

``variance = target - (source - reject)``; the hop passes while ``abs(variance)`` is within
``tolerance_pct`` of the source, warns up to twice the tolerance and fails beyond.  A source
that cannot be determined (no control file, no stats, table missing) gives status ERROR.

Tolerances default to :data:`DEFAULT_TOLERANCES` and can be overridden per hop with
``--param tolerance.<recon_id prefix>=<pct>`` (e.g. ``tolerance.raw_to_stage=0.5``).  Failing
hops are mailed to the team (WARN); with ``--param fail_on_mismatch=true`` the job fails too.
"""
import json
from collections import OrderedDict, namedtuple

from store_analytics.common.constants import DQ_ERROR, DQ_FAIL, DQ_PASS, DQ_WARN
from store_analytics.common.date_utils import add_days, compact, format_date, utc_now
from store_analytics.common.exceptions import HdfsCommandError, StoreAnalyticsError
from store_analytics.common.job_base import SparkJob
from store_analytics.common.schema_registry import get_table_schema
from store_analytics.common.table_registry import Tables

ControlRecord = namedtuple("ControlRecord", "feed_code business_date record_count md5 generated_ts")

#: feed -> (feed code, raw table, raw partition column, ships a control file)
FEEDS = OrderedDict([
    ("pos_transactions", ("POS_TXN", Tables.RAW_POS_TRANSACTIONS, "ingest_dt", True)),
    ("pos_line_items", ("POS_LINE", Tables.RAW_POS_LINE_ITEMS, "ingest_dt", True)),
    ("ecom_orders", ("ECOM_ORDERS", Tables.RAW_ECOM_ORDERS, "ingest_dt", False)),
    ("clickstream", ("CLICKSTREAM", Tables.RAW_CLICKSTREAM_EVENTS, "ingest_dt", False)),
    ("customer_master", ("CUST_CDC", Tables.RAW_CUSTOMER_MASTER, "ingest_dt", True)),
    ("loyalty_events", ("LOYALTY_EVENTS", Tables.RAW_LOYALTY_EVENTS, "ingest_dt", False)),
    ("product_catalog", ("PRODUCT_CATALOG", Tables.RAW_PRODUCT_CATALOG, "ingest_dt", False)),
    ("price_history", ("PRICE_CHANGES", Tables.RAW_PRICE_HISTORY, "ingest_dt", False)),
    ("inventory_snapshot", ("WMS_INV_SNAP", Tables.RAW_INVENTORY_SNAPSHOT, "snapshot_dt", False)),
    ("shipments", ("SHIPMENTS", Tables.RAW_SHIPMENTS, "ingest_dt", False)),
    ("promotions", ("PROMOTIONS", Tables.RAW_PROMOTIONS, "ingest_dt", False)),
    ("returns", ("RETURNS", Tables.RAW_RETURNS, "ingest_dt", False)),
])

#: feed -> (stage table, staging job name, column holding the raw ingest date)
STAGE_HOPS = OrderedDict([
    ("pos_transactions", (Tables.STG_POS_TRANSACTIONS, "stage_pos_transactions", "ingest_dt")),
    ("pos_line_items", (Tables.STG_POS_LINE_ITEMS, "stage_pos_line_items", "ingest_dt")),
    ("ecom_orders", (Tables.STG_ECOM_ORDERS, "stage_ecom_orders", "ingest_dt")),
    ("customer_master", (Tables.STG_CUSTOMER_CDC, "stage_customer_cdc", "ingest_dt")),
    ("loyalty_events", (Tables.STG_LOYALTY_EVENTS, "stage_loyalty_events", "ingest_dt")),
    ("returns", (Tables.STG_RETURNS, "stage_returns", "ingest_dt")),
])

DEFAULT_TOLERANCES = {
    "landing_to_raw": 0.0,
    "raw_to_stage": 0.1,
    "stage_to_core": 0.05,
}
EXCLUDED_TXN_TYPES = ("VOID", "NO_SALE")
#: same list as engineering.core.fact_sales_builder.EXCLUDED_ORDER_STATUSES (kept in sync by hand)
EXCLUDED_ORDER_STATUSES = ("CANCELLED", "PAYMENT_FAILED", "FRAUD_REJECTED")
ECOM_SOURCE_SYSTEMS = ("ECOM_WEBSTORE", "ECOM_APP")
STAGE_LOSS_METRICS = ("filtered_rows", "rejected_rows", "duplicate_rows")


def parse_control_record(text):
    """Parse ``FEED_CODE|BUSINESS_DATE|RECORD_COUNT|MD5|GENERATED_TS`` (first non-blank line).

    Same layout ingestion.file_landing_validator reads; duplicated here so the reconciler has
    no dependency on the ingestion package (it runs from the DQ workflow on its own).
    """
    lines = [line.strip() for line in (text or "").splitlines() if line.strip()]
    if not lines:
        raise ValueError("empty control file")
    parts = lines[0].split("|")
    if len(parts) < 3:
        raise ValueError("control record has %d field(s), expected 5: %r" % (len(parts), lines[0][:80]))
    try:
        count = int(parts[2])
    except ValueError:
        raise ValueError("RECORD_COUNT is not a number: %r" % parts[2])
    return ControlRecord(parts[0], parts[1], count, parts[3] if len(parts) > 3 else None,
                         parts[4] if len(parts) > 4 else None)


def ingest_stat(stats, key):
    """Day total of an ``_INGEST_STATS.json`` counter (clickstream nests per-hour stats)."""
    if not stats:
        return None
    if stats.get(key) is not None:
        return int(stats[key])
    hours = stats.get("hours") or {}
    values = [int(h[key]) for h in hours.values() if isinstance(h, dict) and h.get(key) is not None]
    return sum(values) if values else None


def classify_variance(source, target, reject, tolerance_pct):
    """``(variance, variance_pct, status)`` for one hop (see module docstring)."""
    if source is None or target is None:
        return None, None, DQ_ERROR
    expected = source - (reject or 0)
    variance = target - expected
    if source == 0:
        variance_pct = 0.0 if variance == 0 else 100.0
    else:
        variance_pct = round(100.0 * abs(variance) / source, 6)
    if variance_pct <= tolerance_pct:
        status = DQ_PASS
    elif variance_pct <= 2 * tolerance_pct or (tolerance_pct == 0 and abs(variance) <= 1 and source >= 1000):
        status = DQ_WARN
    else:
        status = DQ_FAIL
    return variance, variance_pct, status


class RowCountReconciliationJob(SparkJob):
    """Reconcile record counts landing -> raw -> stage -> core for one business date."""

    job_name = "dq_reconciliation"
    pipeline = "data_quality"
    input_tables = (
        Tables.RAW_POS_TRANSACTIONS, Tables.RAW_POS_LINE_ITEMS, Tables.RAW_ECOM_ORDERS,
        Tables.RAW_CLICKSTREAM_EVENTS, Tables.RAW_CUSTOMER_MASTER, Tables.RAW_LOYALTY_EVENTS,
        Tables.RAW_PRODUCT_CATALOG, Tables.RAW_PRICE_HISTORY, Tables.RAW_INVENTORY_SNAPSHOT, Tables.RAW_SHIPMENTS,
        Tables.RAW_PROMOTIONS, Tables.RAW_RETURNS,
        Tables.STG_POS_TRANSACTIONS, Tables.STG_POS_LINE_ITEMS, Tables.STG_ECOM_ORDERS, Tables.STG_CUSTOMER_CDC,
        Tables.STG_LOYALTY_EVENTS, Tables.STG_RETURNS,
        Tables.FACT_SALES_LINE, Tables.FACT_SALES_TXN, Tables.FACT_RETURNS,
        Tables.AUDIT_JOB_RUN_LOG,
    )
    output_tables = (Tables.AUDIT_ROW_COUNT_RECON,)
    input_sources = ("hdfs:/data/synthmart/control",)
    spark_profile = "small"

    def __init__(self, spark, config, run_date, dry_run=False, params=None):
        super(RowCountReconciliationJob, self).__init__(spark, config, run_date, dry_run=dry_run, params=params)
        self._hdfs = None
        self._stage_metrics = None
        self.rows = []

    # ------------------------------------------------------------------------------------
    # sources
    # ------------------------------------------------------------------------------------
    @property
    def hdfs(self):
        if self._hdfs is None:
            from store_analytics.common.hdfs_utils import HdfsClient
            self._hdfs = HdfsClient(self.config, dry_run=self.dry_run)
        return self._hdfs

    def selected_feeds(self):
        feeds = self.param("feeds", cast=list) or list(FEEDS)
        unknown = [f for f in feeds if f not in FEEDS]
        if unknown:
            raise StoreAnalyticsError("unknown feed(s) for reconciliation: %s" % ", ".join(unknown))
        return feeds

    def tolerance(self, hop):
        value = self.param("tolerance.%s" % hop)
        if value in (None, ""):
            value = self.config.get("dq.reconciliation_tolerance_pct.%s" % hop, DEFAULT_TOLERANCES[hop])
        return float(value)

    def read_control_record(self, feed, feed_code):
        path = self.paths.control_file(feed, feed_code, self.run_date)
        try:
            if not self.hdfs.exists(path):
                self.logger.warning("Control file %s missing", path)
                return None
            return parse_control_record(self.hdfs.cat(path))
        except (HdfsCommandError, ValueError) as exc:
            self.logger.warning("Cannot read control file %s: %s", path, exc)
            return None

    def read_ingest_stats(self, feed):
        path = self.paths.ingest_stats_file(feed, self.run_date)
        try:
            if not self.hdfs.exists(path):
                return None
            return json.loads(self.hdfs.cat(path))
        except (HdfsCommandError, ValueError) as exc:
            self.logger.warning("Cannot read %s: %s", path, exc)
            return None

    def count(self, table, condition):
        try:
            return self.read_table(table, condition).count()
        except Exception as exc:  # pylint: disable=broad-except
            self.logger.warning("Count of %s where %s failed: %s", table, condition, exc)
            return None

    def stage_job_metrics(self):
        """``{job_name: {metric: value}}`` of the latest successful staging runs for the date."""
        if self._stage_metrics is not None:
            return self._stage_metrics
        from pyspark.sql import Window
        from pyspark.sql import functions as F

        names = [hop[1] for hop in STAGE_HOPS.values()]
        window_end = format_date(add_days(self.run_date, 3))
        runs = (self.read_table(Tables.AUDIT_JOB_RUN_LOG,
                                self.partition_range_filter("run_dt", self.run_date, window_end))
                .where(F.col("job_name").isin(names))
                .where(F.col("run_date") == self.run_date_str)
                .where(F.col("status").isin("SUCCESS", "PARTIAL")))
        latest = Window.partitionBy("job_name").orderBy(F.col("end_ts").desc_nulls_last(), F.col("load_ts").desc())
        rows = (runs.withColumn("_rn", F.row_number().over(latest)).where(F.col("_rn") == 1)
                .select("job_name", "metrics").collect())
        self._stage_metrics = dict((row["job_name"], dict(row["metrics"] or {})) for row in rows)
        return self._stage_metrics

    # ------------------------------------------------------------------------------------
    # hops
    # ------------------------------------------------------------------------------------
    def _row(self, recon_id, feed, source_layer, target_layer, source_object, target_object, source, target,
             reject, hop):
        tolerance = self.tolerance(hop)
        variance, variance_pct, status = classify_variance(source, target, reject, tolerance)
        now = utc_now()
        row = OrderedDict([
            ("recon_id", "%s.%s.%s" % (hop, feed, compact(self.run_date)) if recon_id is None else recon_id),
            ("feed_name", feed), ("source_layer", source_layer), ("target_layer", target_layer),
            ("source_object", source_object), ("target_object", target_object),
            ("source_count", source), ("target_count", target), ("reject_count", reject),
            ("variance", variance), ("variance_pct", variance_pct), ("tolerance_pct", tolerance),
            ("status", status), ("checked_ts", now), ("load_ts", now), ("business_dt", self.run_date_str),
        ])
        log = self.logger.info if status == DQ_PASS else self.logger.warning
        log("RECON %-15s %-20s source=%s target=%s reject=%s variance=%s (%s%%) %s", hop, feed, source, target,
            reject, variance, variance_pct, status)
        return row

    def landing_to_raw(self, feed):
        feed_code, raw_table, partition_col, has_control = FEEDS[feed]
        stats = self.read_ingest_stats(feed)
        control = self.read_control_record(feed, feed_code) if has_control else None
        source = control.record_count if control is not None else ingest_stat(stats, "records_read")
        if control is not None and stats and ingest_stat(stats, "records_read") not in (None, control.record_count):
            self.logger.warning("%s: control file says %d records, ingestion read %s", feed, control.record_count,
                                ingest_stat(stats, "records_read"))
        reject = ingest_stat(stats, "records_rejected") or 0
        target = self.count(raw_table, self.partition_filter(partition_col))
        source_object = (self.paths.control_file(feed, feed_code, self.run_date) if control is not None
                         else self.paths.ingest_stats_file(feed, self.run_date))
        return self._row(None, feed, "landing", "raw", source_object, raw_table, source, target, reject,
                         "landing_to_raw")

    def raw_to_stage(self, feed):
        stage_table, stage_job, ingest_col = STAGE_HOPS[feed]
        _, raw_table, partition_col, _ = FEEDS[feed]
        source = self.count(raw_table, self.partition_filter(partition_col))
        target = self.count(stage_table, self.partition_filter(ingest_col))
        metrics = self.stage_job_metrics().get(stage_job)
        reject = None
        if metrics:
            reject = sum(int(float(metrics.get(name) or 0)) for name in STAGE_LOSS_METRICS)
        else:
            self.logger.warning("No successful %s run recorded for %s; expected loss unknown", stage_job,
                                self.run_date_str)
        return self._row(None, feed, "raw", "stage", raw_table, stage_table, source, target, reject,
                         "raw_to_stage")

    def stage_to_core(self):
        from pyspark.sql import functions as F

        rows = []
        day = self.partition_filter("business_dt")
        headers = self.read_table(Tables.STG_POS_TRANSACTIONS, day).select("txn_id", "txn_type")
        lines = self.read_table(Tables.STG_POS_LINE_ITEMS, day).select("txn_id")
        header_total = headers.count()
        excluded_headers = headers.where(F.upper(F.col("txn_type")).isin(*EXCLUDED_TXN_TYPES)).count()
        fact_txn = self.count(Tables.FACT_SALES_TXN, "%s AND channel = 'STORE'" % self.partition_filter("sale_dt"))
        rows.append(self._row(None, "pos_transactions", "stage", "core", Tables.STG_POS_TRANSACTIONS,
                              Tables.FACT_SALES_TXN, header_total, fact_txn, excluded_headers, "stage_to_core"))

        kept = headers.where(~F.upper(F.col("txn_type")).isin(*EXCLUDED_TXN_TYPES)).select("txn_id").distinct()
        line_total = lines.count()
        matched = lines.join(kept, "txn_id", "left_semi").count()
        fact_lines = self.count(Tables.FACT_SALES_LINE, "%s AND source_system = 'POS_STORELINE'"
                                % self.partition_filter("sale_dt"))
        rows.append(self._row(None, "pos_line_items", "stage", "core", Tables.STG_POS_LINE_ITEMS,
                              Tables.FACT_SALES_LINE, line_total, fact_lines, line_total - matched, "stage_to_core"))

        returns = self.count(Tables.STG_RETURNS, self.partition_filter("return_dt"))
        fact_returns = self.count(Tables.FACT_RETURNS, self.partition_filter("return_dt"))
        rows.append(self._row(None, "returns", "stage", "core", Tables.STG_RETURNS, Tables.FACT_RETURNS, returns,
                              fact_returns, 0, "stage_to_core"))
        return rows

    def stage_to_core_ecom(self):
        from pyspark.sql import functions as F

        orders = self.read_table(Tables.STG_ECOM_ORDERS, self.partition_filter("order_dt"),
                                 columns=["order_id", "order_status", "items"])
        counted = orders.select(
            F.coalesce(F.size(F.col("items")), F.lit(0)).alias("n_items"),
            F.upper(F.coalesce(F.col("order_status"), F.lit(""))).isin(*EXCLUDED_ORDER_STATUSES).alias("excluded"))
        totals = counted.agg(
            F.sum(F.when(F.col("n_items") > 0, F.col("n_items")).otherwise(0)).alias("items"),
            F.sum(F.when(F.col("excluded") & (F.col("n_items") > 0), F.col("n_items")).otherwise(0)).alias("excluded"),
        ).collect()[0]
        condition = "%s AND source_system IN (%s)" % (self.partition_filter("sale_dt"),
                                                      ", ".join("'%s'" % s for s in ECOM_SOURCE_SYSTEMS))
        fact_lines = self.count(Tables.FACT_SALES_LINE, condition)
        return self._row(None, "ecom_orders", "stage", "core", Tables.STG_ECOM_ORDERS, Tables.FACT_SALES_LINE,
                         int(totals["items"] or 0), fact_lines, int(totals["excluded"] or 0), "stage_to_core")

    # ------------------------------------------------------------------------------------
    # job
    # ------------------------------------------------------------------------------------
    def write_rows(self, rows):
        schema = get_table_schema(Tables.AUDIT_ROW_COUNT_RECON, include_partitions=True)
        frame = self.spark.createDataFrame([tuple(row[f.name] for f in schema.fields) for row in rows], schema)
        self.write_table(frame, Tables.AUDIT_ROW_COUNT_RECON, mode="append")

    def notify(self, rows):
        bad = [r for r in rows if r["status"] in (DQ_FAIL, DQ_ERROR)]
        if not bad or not self.param("notify", default=True, cast=bool):
            return False
        from store_analytics.monitoring.alerting import AlertManager, format_alert_body, render_html_table

        columns = ("feed_name", "source_layer", "target_layer", "source_count", "target_count", "reject_count",
                   "variance", "variance_pct", "status")
        body = format_alert_body(
            "Row count reconciliation %s" % self.run_date_str,
            "%d of %d hop(s) do not reconcile." % (len(bad), len(rows)),
            [("Hops outside tolerance", render_html_table(bad, columns))])
        return AlertManager(self.config, dry_run=self.dry_run).notify(
            "WARN", "Row count reconciliation %s: %d hop(s) off" % (self.run_date_str, len(bad)), body)

    def execute(self):
        feeds = self.selected_feeds()
        layers = self.param("layers", cast=list) or ["landing_to_raw", "raw_to_stage", "stage_to_core"]
        rows = []
        if "landing_to_raw" in layers:
            rows.extend(self.landing_to_raw(feed) for feed in feeds)
        if "raw_to_stage" in layers:
            rows.extend(self.raw_to_stage(feed) for feed in feeds if feed in STAGE_HOPS)
        if "stage_to_core" in layers and ("pos_transactions" in feeds or "pos_line_items" in feeds):
            rows.extend(self.stage_to_core())
        if "stage_to_core" in layers and "ecom_orders" in feeds:
            rows.append(self.stage_to_core_ecom())
        if not rows:
            return self.skip("nothing to reconcile for feeds %s / layers %s" % (feeds, layers))
        self.rows = rows
        self.write_rows(rows)
        self.notify(rows)

        counts = OrderedDict((status, sum(1 for r in rows if r["status"] == status))
                             for status in (DQ_PASS, DQ_WARN, DQ_FAIL, DQ_ERROR))
        metrics = OrderedDict([("hops_checked", len(rows))])
        for status, value in counts.items():
            metrics["hops_%s" % status.lower()] = value
        metrics["control_root"] = self.paths.control_root
        if (counts[DQ_FAIL] or counts[DQ_ERROR]) and self.param("fail_on_mismatch", default=False, cast=bool):
            metrics["status"] = "FAILED"
            metrics["error"] = "%d reconciliation hop(s) failed" % (counts[DQ_FAIL] + counts[DQ_ERROR])
        elif counts[DQ_FAIL] or counts[DQ_ERROR]:
            metrics["status"] = "PARTIAL"
            metrics["partial_reason"] = "%d hop(s) outside tolerance" % (counts[DQ_FAIL] + counts[DQ_ERROR])
        return metrics


if __name__ == "__main__":
    import sys
    sys.exit(RowCountReconciliationJob.main())
