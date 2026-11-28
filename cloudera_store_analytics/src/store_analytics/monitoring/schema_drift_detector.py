"""
Schema drift detection (job ``dq_schema_drift``).

Compares what the metastore says about each warehouse table with the column contract in
``common.schema_registry`` (which mirrors sql/ddl), and the header row of today's delimited
landing files with the raw table layout.  Drift used to be found by the loads themselves -
an ``ALTER TABLE ... ADD COLUMNS`` done by hand in prod in 2023 shifted every positional
insert into synth_core.fact_returns for two days (RDE-1602, see the schema drift notebook).

Classification of a difference (``compare_schemas(check_order=True)``):

=================  =========  ==========================================================
change             severity   why
=================  =========  ==========================================================
REMOVED            CRITICAL   jobs selecting the column fail; inserts null-fill it
TYPE_CHANGED       CRITICAL   unless widening (INT -> BIGINT, DECIMAL scale up): WARN
POSITION_CHANGED   CRITICAL   positional INSERT ... SELECT in the legacy HQL loads
ADDED              WARN       new column is NULL for everything Spark writes
missing table      CRITICAL   recorded as ERROR
=================  =========  ==========================================================

The Avro schema deployed for ``synth_raw.loyalty_events_raw`` (``avro.schema.url``) is checked
field by field against the raw table contract as well: the loyalty platform evolves its
schema without notice and Hive silently reads renamed fields as NULL.

One result row per difference (plus one PASS row per clean table) is appended to
``synth_audit.dq_check_results`` with rule_type ``SCHEMA_DRIFT`` and rule_id
``schema_drift.<table>``.  CRITICAL drift pages on-call.

Parameters: ``layers`` (default raw,stage,core,features,mart,audit), ``tables``,
``check_landing`` (default true), ``ignore_columns`` (comma list, e.g. temporary backfill
columns agreed with the owners).
"""
import json
import posixpath
from collections import OrderedDict

from store_analytics.common.constants import DQ_ERROR, DQ_FAIL, DQ_PASS, DQ_WARN
from store_analytics.common.dq_framework import DqResult, results_to_dataframe, summarize
from store_analytics.common.exceptions import HdfsCommandError
from store_analytics.common.job_base import SparkJob
from store_analytics.common.schema_registry import (
    CHANGE_ADDED,
    canonical_type,
    CHANGE_POSITION_CHANGED,
    CHANGE_REMOVED,
    CHANGE_TYPE_CHANGED,
    column_names,
    compare_schemas,
    get_table_schema,
    is_widening,
)
from store_analytics.common.table_registry import Tables, all_tables

RULE_TYPE = "SCHEMA_DRIFT"
LANDING_RULE_TYPE = "LANDING_HEADER"
AVRO_RULE_TYPE = "AVRO_SCHEMA"
#: raw table -> deployed Avro schema name (``/apps/synthmart/schemas/<name>.avsc``)
AVRO_TABLES = OrderedDict([(Tables.RAW_LOYALTY_EVENTS, "loyalty_event")])
#: Avro primitive -> Hive type as Hive's AvroSerDe maps it (enums are read as STRING)
AVRO_HIVE_TYPES = {"string": "STRING", "enum": "STRING", "long": "BIGINT", "int": "INT", "double": "DOUBLE",
                   "float": "FLOAT", "boolean": "BOOLEAN", "bytes": "BINARY"}
DEFAULT_LAYERS = ("raw", "stage", "core", "features", "mart", "audit")

#: delimited feeds with a header row: feed -> (raw table, delimiter, landing file regex)
LANDING_HEADER_FEEDS = OrderedDict([
    ("pos_transactions", (Tables.RAW_POS_TRANSACTIONS, "|", r"POS_TXN_S\d{4}_\d{8}\.csv$")),
    ("pos_line_items", (Tables.RAW_POS_LINE_ITEMS, "|", r"POS_LINE_S\d{4}_\d{8}\.csv$")),
    ("customer_master", (Tables.RAW_CUSTOMER_MASTER, "|", r"CUST_CDC_\d{8}\.dat$")),
    ("product_catalog", (Tables.RAW_PRODUCT_CATALOG, ",", r"PRODUCT_CATALOG_\d{8}\.csv$")),
    ("price_history", (Tables.RAW_PRICE_HISTORY, ",", r"PRICE_CHANGES_\d{8}\.csv$")),
    ("shipments", (Tables.RAW_SHIPMENTS, ",", r"SHIPMENTS_\d{8}\.csv$")),
    ("returns", (Tables.RAW_RETURNS, "|", r"RETURNS_\d{8}\.dat$")),
])


def classify_change(change):
    """``(severity, note)`` for one ``compare_schemas`` difference."""
    kind = change["change_type"]
    if kind == CHANGE_REMOVED:
        return "CRITICAL", "column missing from the metastore definition"
    if kind == CHANGE_ADDED:
        return "WARN", "column not in schema_registry / DDL"
    if kind == CHANGE_POSITION_CHANGED:
        return "CRITICAL", "column order differs; positional HQL inserts would shift values"
    if kind == CHANGE_TYPE_CHANGED:
        try:
            widening = is_widening(change["expected_type"], change["observed_type"])
        except Exception:  # pylint: disable=broad-except
            widening = False
        if widening:
            return "WARN", "type widened %s -> %s" % (change["expected_type"], change["observed_type"])
        return "CRITICAL", "type changed %s -> %s" % (change["expected_type"], change["observed_type"])
    return "WARN", "unclassified change %s" % kind


def parse_header(line, delimiter):
    """Column names of a landing header line (quotes and BOM stripped, lower case)."""
    text = (line or "").lstrip("﻿").rstrip("\r\n")
    return [part.strip().strip('"').strip().lower() for part in text.split(delimiter)]


def avro_field_type(field_type):
    """Hive type of an Avro field type (unions with null collapse to the non-null branch)."""
    if isinstance(field_type, list):
        branches = [t for t in field_type if t != "null"]
        if len(branches) != 1:
            return "UNION"
        field_type = branches[0]
    if isinstance(field_type, dict):
        logical = field_type.get("logicalType")
        if logical in ("timestamp-millis", "timestamp-micros"):
            return "TIMESTAMP"
        if logical == "date":
            return "DATE"
        if logical == "decimal":
            return "DECIMAL(%s,%s)" % (field_type.get("precision", 10), field_type.get("scale", 0))
        field_type = field_type.get("type")
    return AVRO_HIVE_TYPES.get(str(field_type), str(field_type).upper())


def compare_avro_fields(avro_schema, expected_columns):
    """``compare_schemas``-style differences between an .avsc record and ``[(column, type)]``."""
    fields = OrderedDict((f["name"].lower(), avro_field_type(f.get("type"))) for f in avro_schema.get("fields", []))
    changes = []
    for name, expected_type in expected_columns:
        observed = fields.get(name.lower())
        if observed is None:
            changes.append({"column_name": name, "change_type": CHANGE_REMOVED, "expected_type": expected_type,
                            "observed_type": None})
        elif canonical_type(observed) != canonical_type(expected_type) and observed != "UNION":
            changes.append({"column_name": name, "change_type": CHANGE_TYPE_CHANGED, "expected_type": expected_type,
                            "observed_type": observed})
    known = set(n.lower() for n, _ in expected_columns)
    for name, observed in fields.items():
        if name not in known:
            changes.append({"column_name": name, "change_type": CHANGE_ADDED, "expected_type": None,
                            "observed_type": observed})
    return changes


def drift_result(table, column, severity, change_type, note, expected=None, observed=None, rule_type=RULE_TYPE):
    status = DQ_FAIL if severity == "CRITICAL" else DQ_WARN
    details = OrderedDict([("change_type", change_type), ("note", note)])
    if expected is not None:
        details["expected_type"] = expected
    if observed is not None:
        details["observed_type"] = observed
    prefix = {RULE_TYPE: "schema_drift", LANDING_RULE_TYPE: "landing_header",
              AVRO_RULE_TYPE: "avro_schema"}.get(rule_type, "schema_drift")
    return DqResult("%s.%s" % (prefix, table), rule_type, table, column, severity, status, 1.0, 0.0, None, None,
                    [], details)


class SchemaDriftJob(SparkJob):
    """Compare metastore schemas and landing headers with the schema registry."""

    job_name = "dq_schema_drift"
    pipeline = "data_quality"
    # reads metastore schemas of every registered table (no data), hence no input_tables
    input_tables = ()
    output_tables = (Tables.AUDIT_DQ_CHECK_RESULTS,)
    input_sources = ("hdfs:/data/synthmart/landing", "hdfs:/apps/synthmart/schemas/loyalty_event.avsc")
    spark_profile = "small"

    def __init__(self, spark, config, run_date, dry_run=False, params=None):
        super(SchemaDriftJob, self).__init__(spark, config, run_date, dry_run=dry_run, params=params)
        self.results = []
        self._hdfs = None

    def tables_in_scope(self):
        explicit = self.param("tables", cast=list)
        if explicit:
            return explicit
        layers = self.param("layers", cast=list) or list(DEFAULT_LAYERS)
        tables = []
        for layer in layers:
            tables.extend(all_tables(layer=layer, include_views=False))
        return tables

    def ignored_columns(self):
        return set(c.lower() for c in (self.param("ignore_columns", cast=list) or []))

    def observed_schema(self, table):
        """Schema the metastore reports (data columns + partition columns, as spark.table)."""
        return self.read_table(table).schema

    def check_table(self, table):
        try:
            observed = self.observed_schema(table)
        except Exception as exc:  # pylint: disable=broad-except
            self.logger.error("Cannot resolve %s: %s", table, exc)
            return [DqResult("schema_drift.%s" % table, RULE_TYPE, table, None, "CRITICAL", DQ_ERROR, None, None,
                             None, None, [], OrderedDict([("error", str(exc).splitlines()[0][:500] if str(exc)
                                                           else type(exc).__name__)]))]
        expected = get_table_schema(table, include_partitions=True)
        ignored = self.ignored_columns()
        changes = [c for c in compare_schemas(expected, observed, check_order=True)
                   if c["column_name"].lower() not in ignored]
        if not changes:
            return [DqResult("schema_drift.%s" % table, RULE_TYPE, table, None, "INFO", DQ_PASS, 0.0, 0.0, None,
                             len(expected.fields), [], OrderedDict([("columns", str(len(expected.fields)))]))]
        results = []
        for change in changes:
            severity, note = classify_change(change)
            results.append(drift_result(table, change["column_name"], severity, change["change_type"], note,
                                        change.get("expected_type"), change.get("observed_type")))
        self.logger.warning("Schema drift on %s: %s", table,
                            ", ".join("%s %s" % (c["change_type"], c["column_name"]) for c in changes))
        return results

    # -- landing headers ---------------------------------------------------------------------
    @property
    def hdfs(self):
        if self._hdfs is None:
            from store_analytics.common.hdfs_utils import HdfsClient
            self._hdfs = HdfsClient(self.config)
        return self._hdfs

    def check_landing_header(self, feed):
        raw_table, delimiter, pattern = LANDING_HEADER_FEEDS[feed]
        landing = self.paths.landing_dir(feed, self.run_date)
        try:
            files = self.hdfs.list_files(landing, pattern=pattern)
        except HdfsCommandError as exc:
            self.logger.info("Landing directory %s not readable (%s); already archived?", landing, exc)
            return []
        if not files:
            self.logger.info("No landing files for %s in %s (archived after ingest)", feed, landing)
            return []
        expected = column_names(raw_table)
        results = []
        for path in files[:3]:
            text = self.hdfs.cat(path)
            header = parse_header(text.splitlines()[0] if text else "", delimiter)
            name = posixpath.basename(path)
            if header == [c.lower() for c in expected]:
                continue
            missing = [c for c in expected if c.lower() not in header]
            extra = [c for c in header if c not in [e.lower() for e in expected]]
            if missing or extra:
                note = "%s: missing %s, unexpected %s" % (name, missing or "-", extra or "-")
                results.append(drift_result(raw_table, ",".join(missing + extra)[:200], "CRITICAL",
                                            "HEADER_COLUMNS", note, rule_type=LANDING_RULE_TYPE))
            else:
                results.append(drift_result(raw_table, None, "CRITICAL", "HEADER_ORDER",
                                            "%s: same columns in a different order" % name,
                                            rule_type=LANDING_RULE_TYPE))
        if not results:
            results.append(DqResult("landing_header.%s" % raw_table, LANDING_RULE_TYPE, raw_table, None, "INFO",
                                    DQ_PASS, 0.0, 0.0, None, len(files), [],
                                    OrderedDict([("files_checked", str(min(len(files), 3)))])))
        return results

    # -- Avro schemas ------------------------------------------------------------------------
    def check_avro_schema(self, table, schema_name):
        from store_analytics.common.schema_registry import ddl_columns

        path = self.paths.schema_file(schema_name)
        try:
            avro_schema = json.loads(self.hdfs.cat(path))
        except (HdfsCommandError, ValueError) as exc:
            self.logger.error("Cannot read Avro schema %s: %s", path, exc)
            return [DqResult("avro_schema.%s" % table, AVRO_RULE_TYPE, table, None, "CRITICAL", DQ_ERROR, None, None,
                             None, None, [], OrderedDict([("error", str(exc)[:500]), ("path", path)]))]
        changes = compare_avro_fields(avro_schema, ddl_columns(table))
        if not changes:
            return [DqResult("avro_schema.%s" % table, AVRO_RULE_TYPE, table, None, "INFO", DQ_PASS, 0.0, 0.0, None,
                             len(avro_schema.get("fields", [])), [], OrderedDict([("path", path)]))]
        results = []
        for change in changes:
            severity, note = classify_change(change)
            if change["change_type"] == CHANGE_ADDED:
                note = "field in %s not mapped to a table column (dropped on read)" % posixpath.basename(path)
            results.append(drift_result(table, change["column_name"], severity, change["change_type"], note,
                                        change.get("expected_type"), change.get("observed_type"),
                                        rule_type=AVRO_RULE_TYPE))
        return results

    # -- job ---------------------------------------------------------------------------------
    def execute(self):
        tables = self.tables_in_scope()
        results = []
        for table in tables:
            results.extend(self.check_table(table))
        if self.param("check_landing", default=True, cast=bool):
            for feed in LANDING_HEADER_FEEDS:
                results.extend(self.check_landing_header(feed))
        if self.param("check_avro", default=True, cast=bool):
            for table, schema_name in AVRO_TABLES.items():
                results.extend(self.check_avro_schema(table, schema_name))
        self.results = results
        self.write_table(results_to_dataframe(self.spark, results, self.run_id, self.run_date),
                         Tables.AUDIT_DQ_CHECK_RESULTS, mode="append")
        summary = summarize(results)
        drifted = sorted(set(r.table_name for r in results if r.status != DQ_PASS))
        critical = [r for r in results if r.severity == "CRITICAL" and r.status in (DQ_FAIL, DQ_ERROR)]
        if drifted and self.param("notify", default=True, cast=bool):
            self.notify(results, critical)
        return OrderedDict([
            ("tables_checked", len(tables)),
            ("tables_drifted", len(drifted)),
            ("differences", sum(1 for r in results if r.status in (DQ_WARN, DQ_FAIL))),
            ("critical_differences", len(critical)),
            ("errors", summary["errors"]),
            ("drifted_tables", ",".join(drifted)),
        ])

    def notify(self, results, critical):
        from store_analytics.monitoring.alerting import AlertManager, format_alert_body, render_html_table

        rows = [OrderedDict([("table", r.table_name), ("column", r.column_name or ""), ("severity", r.severity),
                             ("change", r.details.get("change_type", r.status)),
                             ("note", r.details.get("note") or r.details.get("error", ""))])
                for r in results if r.status != DQ_PASS]
        severity = "CRITICAL" if critical else "WARN"
        body = format_alert_body("Schema drift detected %s" % self.run_date_str,
                                 "%d difference(s) against schema_registry / sql/ddl." % len(rows),
                                 [("Differences", render_html_table(rows))])
        AlertManager(self.config, dry_run=self.dry_run).notify(
            severity, "Schema drift on %d table(s)" % len(set(r["table"] for r in rows)), body)


if __name__ == "__main__":
    import sys
    sys.exit(SchemaDriftJob.main())
