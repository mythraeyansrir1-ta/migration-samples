# -*- coding: utf-8 -*-
"""
Registry of every Hive table and view in the SynthMart Retail Analytics Data Mart.

Jobs never spell table names out: they reference ``Tables.<CONST>`` in their
``input_tables`` / ``output_tables`` declarations, which keeps lineage extraction trivial
and confines a rename to this module plus the DDL under ``sql/ddl``.  ``TABLE_METADATA``
carries the physical facts the maintenance jobs need (layer, managed/external, storage
format, partitioning, bucketing, default location).  Column definitions live in
``common.schema_registry``.

Layer conventions (docs/data_model.md):

=================  ==========================================================================
synth_raw          EXTERNAL tables over the landed files, partitioned by ``ingest_dt``
                   (clickstream adds ``ingest_hour``; the WMS snapshot uses ``snapshot_dt``)
synth_stage        MANAGED parquet, typed and de-duplicated copies of the feeds
synth_core         EXTERNAL parquet under /data/synthmart/warehouse/core (dimensions + facts)
synth_features     EXTERNAL parquet under /data/synthmart/warehouse/features
synth_mart         MANAGED parquet, served to reporting through Impala
synth_audit        EXTERNAL parquet under /data/synthmart/audit, except the ACID
                   ``sla_breach_log`` (ORC, written through beeline - Spark 2.4 cannot write ACID)
=================  ==========================================================================

Change history
--------------
2019-04  jt   first cut: a dict of table names in jobs/common.py
2020-02  pk   RDE-412  moved here, TABLE_METADATA added for the partition purge job
2021-06  am   RDE-977  synth_features layer, feature tables moved off synth_core
2022-03  am   RDE-1180 bucketing metadata (dim_customer, customer_rfm_daily, basket_affinity_pairs)
2023-02  sr   RDE-1432 audit tables relocated to /data/synthmart/audit, sla_breach_log is ACID
2023-10  dl   RDE-1604 view metadata (engine, base tables) for the Impala refresh list
"""
import copy
import logging
import re
from collections import OrderedDict

from store_analytics.common.path_registry import HdfsPaths, lookup_config_value

logger = logging.getLogger(__name__)

LAYERS = ("raw", "stage", "core", "features", "mart", "audit")

#: Layer -> Hive database.  Mirrors ``hive.databases`` in config/base.yaml.
DATABASES = {
    "raw": "synth_raw",
    "stage": "synth_stage",
    "core": "synth_core",
    "features": "synth_features",
    "mart": "synth_mart",
    "audit": "synth_audit",
}

_DB_TO_LAYER = dict((db, layer) for layer, db in DATABASES.items())
_IDENTIFIER_RE = re.compile(r"^[a-z_][a-z0-9_]*$")

# SerDe classes used by the raw layer (see sql/ddl/raw/*.hql)
LAZY_SIMPLE_SERDE = "org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe"
JSON_SERDE = "org.apache.hive.hcatalog.data.JsonSerDe"
OPEN_CSV_SERDE = "org.apache.hadoop.hive.serde2.OpenCSVSerde"
REGEX_SERDE = "org.apache.hadoop.hive.serde2.RegexSerDe"
AVRO_SERDE = "org.apache.hadoop.hive.serde2.avro.AvroSerDe"

#: Fixed-width WMS layout expressed as the RegexSerDe input.regex (5,10,7x5,19,5 = 74 chars).
INVENTORY_SNAPSHOT_REGEX = r"^(.{5})(.{10})(.{7})(.{7})(.{7})(.{7})(.{7})(.{19})(.{5})$"
LOYALTY_EVENT_SCHEMA_URL = "hdfs://nameservice1/apps/synthmart/schemas/loyalty_event.avsc"

# retention in days per layer, keys of the ``retention`` section of base.yaml
_RETENTION_KEYS = {
    "raw": "raw_days",
    "stage": "stage_days",
    "core": "core_days",
    "features": "core_days",
    "mart": "core_days",
    "audit": "audit_days",
}
_DEFAULT_RETENTION = {"raw_days": 400, "stage_days": 120, "core_days": 2555, "audit_days": 730}


class UnknownTableError(KeyError):
    """Raised when a name is not registered in ``TABLE_METADATA``."""

    def __str__(self):
        # KeyError.__str__ repr()s the argument, which reads badly in job logs
        return str(self.args[0]) if self.args else "unknown table"


class Tables(object):
    """Fully-qualified names of the 60 tables and 8 views (keep in step with sql/ddl)."""

    # --- synth_raw (12) ------------------------------------------------------------------
    RAW_POS_TRANSACTIONS = "synth_raw.pos_transactions_raw"
    RAW_POS_LINE_ITEMS = "synth_raw.pos_line_items_raw"
    RAW_ECOM_ORDERS = "synth_raw.ecom_orders_raw"
    RAW_CLICKSTREAM_EVENTS = "synth_raw.clickstream_events_raw"
    RAW_CUSTOMER_MASTER = "synth_raw.customer_master_raw"
    RAW_LOYALTY_EVENTS = "synth_raw.loyalty_events_raw"
    RAW_PRODUCT_CATALOG = "synth_raw.product_catalog_raw"
    RAW_PRICE_HISTORY = "synth_raw.price_history_raw"
    RAW_INVENTORY_SNAPSHOT = "synth_raw.inventory_snapshot_raw"
    RAW_SHIPMENTS = "synth_raw.shipments_raw"
    RAW_PROMOTIONS = "synth_raw.promotions_raw"
    RAW_RETURNS = "synth_raw.returns_raw"

    # --- synth_stage (14) ----------------------------------------------------------------
    STG_POS_TRANSACTIONS = "synth_stage.stg_pos_transactions"
    STG_POS_LINE_ITEMS = "synth_stage.stg_pos_line_items"
    STG_ECOM_ORDERS = "synth_stage.stg_ecom_orders"
    STG_CLICKSTREAM_EVENTS = "synth_stage.stg_clickstream_events"
    STG_CUSTOMER_CDC = "synth_stage.stg_customer_cdc"
    STG_LOYALTY_EVENTS = "synth_stage.stg_loyalty_events"
    STG_PRODUCT = "synth_stage.stg_product"
    STG_PRICE_HISTORY = "synth_stage.stg_price_history"
    STG_INVENTORY_SNAPSHOT = "synth_stage.stg_inventory_snapshot"
    STG_SHIPMENTS = "synth_stage.stg_shipments"
    STG_PROMOTIONS = "synth_stage.stg_promotions"
    STG_RETURNS = "synth_stage.stg_returns"
    STG_STORE = "synth_stage.stg_store"
    STG_FX_RATES = "synth_stage.stg_fx_rates"

    # --- synth_core (13) -----------------------------------------------------------------
    DIM_DATE = "synth_core.dim_date"
    DIM_STORE = "synth_core.dim_store"
    DIM_PRODUCT = "synth_core.dim_product"
    DIM_CUSTOMER = "synth_core.dim_customer"
    DIM_SUPPLIER = "synth_core.dim_supplier"
    DIM_PROMOTION = "synth_core.dim_promotion"
    FACT_SALES_LINE = "synth_core.fact_sales_line"
    FACT_SALES_TXN = "synth_core.fact_sales_txn"
    FACT_RETURNS = "synth_core.fact_returns"
    FACT_INVENTORY_DAILY = "synth_core.fact_inventory_daily"
    FACT_LOYALTY_LEDGER = "synth_core.fact_loyalty_ledger"
    FACT_WEB_SESSIONS = "synth_core.fact_web_sessions"
    BRIDGE_PRICE_PROMO_DAILY = "synth_core.bridge_price_promo_daily"

    # --- synth_features (7) --------------------------------------------------------------
    FEAT_CUSTOMER_RFM_DAILY = "synth_features.customer_rfm_daily"
    FEAT_CUSTOMER_BEHAVIOR = "synth_features.customer_behavior_features"
    FEAT_CUSTOMER_LTV_HISTORY = "synth_features.customer_ltv_history"
    FEAT_PRODUCT_DEMAND = "synth_features.product_demand_features"
    FEAT_STORE_PERFORMANCE = "synth_features.store_performance_features"
    FEAT_BASKET_AFFINITY_PAIRS = "synth_features.basket_affinity_pairs"
    FEAT_PRICE_ELASTICITY = "synth_features.price_elasticity_features"

    # --- synth_mart (10) -----------------------------------------------------------------
    MART_DAILY_STORE_SALES = "synth_mart.daily_store_sales"
    MART_WEEKLY_CATEGORY_PERFORMANCE = "synth_mart.weekly_category_performance"
    MART_CUSTOMER_360 = "synth_mart.customer_360"
    MART_CUSTOMER_MODEL_SCORES = "synth_mart.customer_model_scores"
    MART_DEMAND_FORECAST = "synth_mart.demand_forecast"
    MART_PROMO_EFFECTIVENESS = "synth_mart.promo_effectiveness"
    MART_INVENTORY_HEALTH = "synth_mart.inventory_health"
    MART_MARGIN_SUMMARY = "synth_mart.margin_summary"
    MART_MARKET_BASKET_RECS = "synth_mart.market_basket_recommendations"
    MART_EXEC_KPI_DASHBOARD = "synth_mart.exec_kpi_dashboard"

    # --- synth_audit (4) -----------------------------------------------------------------
    AUDIT_JOB_RUN_LOG = "synth_audit.job_run_log"
    AUDIT_DQ_CHECK_RESULTS = "synth_audit.dq_check_results"
    AUDIT_ROW_COUNT_RECON = "synth_audit.row_count_reconciliation"
    AUDIT_SLA_BREACH_LOG = "synth_audit.sla_breach_log"

    # --- views (8) -----------------------------------------------------------------------
    V_SALES_ENRICHED = "synth_core.v_sales_enriched"
    V_CUSTOMER_CURRENT = "synth_core.v_customer_current"
    V_PRODUCT_CURRENT = "synth_core.v_product_current"
    V_INVENTORY_POSITION_LATEST = "synth_core.v_inventory_position_latest"
    V_CUSTOMER_FEATURES_LATEST = "synth_features.v_customer_features_latest"
    V_EXEC_KPI_LATEST = "synth_mart.v_exec_kpi_latest"
    V_STORE_SALES_WOW = "synth_mart.v_store_sales_wow"
    V_DQ_FAILURES_RECENT = "synth_audit.v_dq_failures_recent"


# -------------------------------------------------------------------------------------------
# TABLE_METADATA
# -------------------------------------------------------------------------------------------
_LAYER_DEFAULTS = {
    "raw": {"external": True, "format": "TEXTFILE"},
    "stage": {"external": False, "format": "PARQUET"},
    "core": {"external": True, "format": "PARQUET"},
    "features": {"external": True, "format": "PARQUET"},
    "mart": {"external": False, "format": "PARQUET"},
    "audit": {"external": True, "format": "PARQUET"},
}

TABLE_METADATA = OrderedDict()


def _register(name, partition_cols=(), bucket_cols=(), num_buckets=None, sort_cols=(),
              description="", **extra):
    """Add one table to TABLE_METADATA, filling the per-layer defaults."""
    db, table = name.split(".")
    layer = _DB_TO_LAYER[db]
    entry = {
        "layer": layer,
        "kind": "table",
        "external": _LAYER_DEFAULTS[layer]["external"],
        "format": _LAYER_DEFAULTS[layer]["format"],
        "serde": None,
        "partition_cols": tuple(partition_cols),
        "bucket_cols": tuple(bucket_cols),
        "sort_cols": tuple(sort_cols),
        "num_buckets": num_buckets,
        "location": None,
        "transactional": False,
        "description": description,
    }
    entry.update(extra)
    if entry["bucket_cols"] and not entry["num_buckets"]:
        raise ValueError("bucketed table %s needs num_buckets" % name)
    TABLE_METADATA[name] = entry
    return entry


def _register_raw(name, feed, serde, delimiter=None, header=True, partition_cols=("ingest_dt",),
                  description="", **extra):
    return _register(name, partition_cols=partition_cols, feed=feed, serde=serde,
                     field_delim=delimiter, skip_header=header, description=description, **extra)


def _register_view(name, base_tables, engine="hive", description=""):
    db, table = name.split(".")
    TABLE_METADATA[name] = {
        "layer": _DB_TO_LAYER[db],
        "kind": "view",
        "external": False,
        "format": None,
        "serde": None,
        "partition_cols": (),
        "bucket_cols": (),
        "sort_cols": (),
        "num_buckets": None,
        "location": None,
        "transactional": False,
        "engine": engine,
        "base_tables": tuple(base_tables),
        "description": description,
    }


# synth_raw ----------------------------------------------------------------------------------
_register_raw(Tables.RAW_POS_TRANSACTIONS, "pos_transactions", LAZY_SIMPLE_SERDE, "|",
              description="POS StoreLine transaction headers as landed")
_register_raw(Tables.RAW_POS_LINE_ITEMS, "pos_line_items", LAZY_SIMPLE_SERDE, "|",
              description="POS StoreLine transaction lines as landed")
_register_raw(Tables.RAW_ECOM_ORDERS, "ecom_orders", JSON_SERDE, header=False,
              description="Web store / app orders, nested JSON lines")
_register_raw(Tables.RAW_CLICKSTREAM_EVENTS, "clickstream", JSON_SERDE, header=False,
              partition_cols=("ingest_dt", "ingest_hour"),
              description="Hourly web and app click events")
_register_raw(Tables.RAW_CUSTOMER_MASTER, "customer_master", LAZY_SIMPLE_SERDE, "|",
              description="CRM customer CDC extract (also the target of the full-refresh fallback)")
_register_raw(Tables.RAW_LOYALTY_EVENTS, "loyalty_events", AVRO_SERDE, header=False, format="AVRO",
              table_properties={"avro.schema.url": LOYALTY_EVENT_SCHEMA_URL},
              description="SynthRewards points ledger events (Avro)")
_register_raw(Tables.RAW_PRODUCT_CATALOG, "product_catalog", OPEN_CSV_SERDE, ",",
              serde_properties={"separatorChar": ",", "quoteChar": '"'},
              description="Merchandising product catalog, quoted CSV")
_register_raw(Tables.RAW_PRICE_HISTORY, "price_history", LAZY_SIMPLE_SERDE, ",",
              description="Price change feed; store_id ALL means chain-wide")
_register_raw(Tables.RAW_INVENTORY_SNAPSHOT, "inventory_snapshot", REGEX_SERDE, header=False,
              partition_cols=("snapshot_dt",),
              serde_properties={"input.regex": INVENTORY_SNAPSHOT_REGEX},
              description="WMS end-of-day inventory snapshot, fixed width")
_register_raw(Tables.RAW_SHIPMENTS, "shipments", LAZY_SIMPLE_SERDE, ",",
              description="Inbound DC-to-store shipments")
_register_raw(Tables.RAW_PROMOTIONS, "promotions", JSON_SERDE, header=False,
              description="Promotion master records")
_register_raw(Tables.RAW_RETURNS, "returns", LAZY_SIMPLE_SERDE, "|",
              description="Returns management system extract (store and online)")

# synth_stage --------------------------------------------------------------------------------
_register(Tables.STG_POS_TRANSACTIONS, ("business_dt",), description="Typed, de-duplicated POS headers")
_register(Tables.STG_POS_LINE_ITEMS, ("business_dt",), description="Typed POS lines")
_register(Tables.STG_ECOM_ORDERS, ("order_dt",), description="Typed e-commerce orders, items kept nested")
_register(Tables.STG_CLICKSTREAM_EVENTS, ("event_dt",), description="Enriched click events with bot flag")
_register(Tables.STG_CUSTOMER_CDC, ("ingest_dt",), description="Masked customer CDC records")
_register(Tables.STG_LOYALTY_EVENTS, ("event_dt",), description="Typed loyalty events")
_register(Tables.STG_PRODUCT, description="Current product catalog snapshot")
_register(Tables.STG_PRICE_HISTORY, ("ingest_dt",), description="Typed price changes")
_register(Tables.STG_INVENTORY_SNAPSHOT, ("snapshot_dt",), description="Parsed WMS snapshot")
_register(Tables.STG_SHIPMENTS, ("ship_dt",), description="Shipments with transit days and late flag")
_register(Tables.STG_PROMOTIONS, description="Current promotion master")
_register(Tables.STG_RETURNS, ("return_dt",), description="Typed returns")
_register(Tables.STG_STORE, description="ERP store master (JDBC extract)")
_register(Tables.STG_FX_RATES, ("rate_dt",), description="Daily FX rates incl. carried-forward days")

# synth_core ---------------------------------------------------------------------------------
_register(Tables.DIM_DATE, description="Calendar with 4-5-4 fiscal attributes")
_register(Tables.DIM_STORE, description="Store dimension (SCD1)")
_register(Tables.DIM_PRODUCT, description="Product dimension (SCD2)")
_register(Tables.DIM_CUSTOMER, bucket_cols=("loyalty_id",), sort_cols=("loyalty_id",), num_buckets=64,
          description="Customer dimension (SCD2, soft deletes)")
_register(Tables.DIM_SUPPLIER, description="Supplier dimension from the ERP")
_register(Tables.DIM_PROMOTION, description="Promotion dimension")
_register(Tables.FACT_SALES_LINE, ("sale_dt",), description="Sales at line grain, all channels")
_register(Tables.FACT_SALES_TXN, ("sale_dt",), description="Sales at transaction / order grain")
_register(Tables.FACT_RETURNS, ("return_dt",), description="Returns matched to original sales")
_register(Tables.FACT_INVENTORY_DAILY, ("snapshot_dt",), description="Daily store x SKU inventory position")
_register(Tables.FACT_LOYALTY_LEDGER, ("event_dt",), description="Loyalty points ledger with running balance")
_register(Tables.FACT_WEB_SESSIONS, ("session_dt",), description="Sessionised web / app visits")
_register(Tables.BRIDGE_PRICE_PROMO_DAILY, ("calendar_dt",),
          description="Daily SKU x store effective price and promotion grid")

# synth_features -----------------------------------------------------------------------------
_register(Tables.FEAT_CUSTOMER_RFM_DAILY, ("snapshot_dt",), bucket_cols=("customer_sk",), num_buckets=32,
          description="Recency / frequency / monetary scores per customer")
_register(Tables.FEAT_CUSTOMER_BEHAVIOR, ("snapshot_dt",), description="Channel, category, web and loyalty behaviour")
_register(Tables.FEAT_CUSTOMER_LTV_HISTORY, ("snapshot_month",),
          description="Monthly customer value history (heavy rebuild job)")
_register(Tables.FEAT_PRODUCT_DEMAND, ("week_start_dt",), description="Weekly SKU x store demand features")
_register(Tables.FEAT_STORE_PERFORMANCE, ("fiscal_period_id",), description="Fiscal period store KPIs and clusters")
_register(Tables.FEAT_BASKET_AFFINITY_PAIRS, ("period_id",), bucket_cols=("antecedent_sku",), num_buckets=256,
          description="SKU pair support / confidence / lift per store cluster")
_register(Tables.FEAT_PRICE_ELASTICITY, ("as_of_week",), description="Log-log price elasticity estimates")

# synth_mart ---------------------------------------------------------------------------------
_register(Tables.MART_DAILY_STORE_SALES, ("sale_dt",), description="Daily store x channel sales with LY")
_register(Tables.MART_WEEKLY_CATEGORY_PERFORMANCE, ("week_start_dt",), description="Weekly category KPIs")
_register(Tables.MART_CUSTOMER_360, ("snapshot_dt",), description="One row per customer for CRM")
_register(Tables.MART_CUSTOMER_MODEL_SCORES, ("score_dt", "model_family"),
          description="Churn / propensity scores, champion and challenger")
_register(Tables.MART_DEMAND_FORECAST, ("forecast_run_dt",), description="8-week SKU x store demand forecast")
_register(Tables.MART_PROMO_EFFECTIVENESS, ("promo_end_month",), description="Promotion uplift and ROI")
_register(Tables.MART_INVENTORY_HEALTH, ("snapshot_dt",), description="Stock-out risk and replenishment advice")
_register(Tables.MART_MARGIN_SUMMARY, ("fiscal_period_id",), description="Finance margin bridge by period")
_register(Tables.MART_MARKET_BASKET_RECS, ("period_id",), description="Top-N product recommendations")
_register(Tables.MART_EXEC_KPI_DASHBOARD, ("report_dt",), description="Executive KPI tiles with RAG status")

# synth_audit --------------------------------------------------------------------------------
_register(Tables.AUDIT_JOB_RUN_LOG, ("run_dt",), description="One row per job run")
_register(Tables.AUDIT_DQ_CHECK_RESULTS, ("check_dt",), description="Data quality rule outcomes")
_register(Tables.AUDIT_ROW_COUNT_RECON, ("business_dt",), description="Layer to layer row count reconciliation")
_register(Tables.AUDIT_SLA_BREACH_LOG, ("sla_dt",), bucket_cols=("breach_id",), num_buckets=4,
          external=False, format="ORC", transactional=True,
          description="SLA breaches (Hive ACID, maintained through beeline)")

# views --------------------------------------------------------------------------------------
_register_view(Tables.V_SALES_ENRICHED,
               (Tables.FACT_SALES_LINE, Tables.DIM_PRODUCT, Tables.DIM_STORE, Tables.DIM_DATE,
                Tables.DIM_PROMOTION),
               description="Sales lines with product, store, fiscal and promotion attributes")
_register_view(Tables.V_CUSTOMER_CURRENT, (Tables.DIM_CUSTOMER,),
               description="Current, non-deleted customers")
_register_view(Tables.V_PRODUCT_CURRENT, (Tables.DIM_PRODUCT,), description="Current product versions")
_register_view(Tables.V_INVENTORY_POSITION_LATEST,
               (Tables.FACT_INVENTORY_DAILY, Tables.V_PRODUCT_CURRENT, Tables.DIM_STORE),
               description="Latest inventory snapshot with product and store attributes")
_register_view(Tables.V_CUSTOMER_FEATURES_LATEST,
               (Tables.FEAT_CUSTOMER_RFM_DAILY, Tables.FEAT_CUSTOMER_BEHAVIOR, Tables.FEAT_CUSTOMER_LTV_HISTORY),
               description="Latest feature snapshot per customer for scoring")
# Impala views: their SQL is Impala dialect (created by impala-shell), so Spark may refuse to expand them
_register_view(Tables.V_EXEC_KPI_LATEST, (Tables.MART_EXEC_KPI_DASHBOARD,), engine="impala",
               description="Exec KPI rows of the latest report_dt")
_register_view(Tables.V_STORE_SALES_WOW, (Tables.MART_DAILY_STORE_SALES,), engine="impala",
               description="Weekly store sales with week-over-week change")
_register_view(Tables.V_DQ_FAILURES_RECENT, (Tables.AUDIT_DQ_CHECK_RESULTS,),
               description="FAIL / ERROR data quality results of the last 7 days")


def _default_location(name, meta, paths):
    if meta["kind"] == "view":
        return None
    db, table = name.split(".")
    if meta["layer"] == "raw":
        return paths.raw_table_dir(meta["feed"])
    if meta["external"]:
        return paths.warehouse_table_dir(meta["layer"], table)
    return paths.managed_table_dir(db, table)


def _fill_default_locations():
    paths = HdfsPaths()
    for name, meta in TABLE_METADATA.items():
        meta["location"] = _default_location(name, meta, paths)


_fill_default_locations()


# -------------------------------------------------------------------------------------------
# helpers
# -------------------------------------------------------------------------------------------
def normalize_name(name):
    """Lower-case, strip whitespace and back-ticks: ```Synth_Core`.Dim_Date`` -> ``synth_core.dim_date``."""
    if name is None:
        raise ValueError("table name must not be None")
    cleaned = str(name).strip().replace("`", "").lower()
    if not cleaned:
        raise ValueError("table name must not be empty")
    return cleaned


def database_for_layer(layer):
    """``"core"`` -> ``"synth_core"``; a database name is passed through."""
    key = normalize_name(layer)
    if key in DATABASES:
        return DATABASES[key]
    if key in _DB_TO_LAYER:
        return key
    raise ValueError("unknown layer %r (expected one of %s)" % (layer, ", ".join(LAYERS)))


def _layer_key(layer):
    return _DB_TO_LAYER[database_for_layer(layer)]


def fq(layer, table):
    """Build a fully-qualified name: ``fq("core", "dim_date") == "synth_core.dim_date"``."""
    db = database_for_layer(layer)
    tbl = normalize_name(table)
    if "." in tbl:
        raise ValueError("table %r is already qualified" % table)
    if not _IDENTIFIER_RE.match(tbl):
        raise ValueError("invalid table identifier %r" % table)
    return "%s.%s" % (db, tbl)


def split_name(name):
    """``"synth_core.dim_date"`` -> ``("synth_core", "dim_date")``.

    An unqualified name resolves to Hive's ``default`` database, the same way beeline
    would resolve it.
    """
    cleaned = normalize_name(name)
    parts = cleaned.split(".")
    if len(parts) == 1:
        return "default", parts[0]
    if len(parts) != 2 or not parts[0] or not parts[1]:
        raise ValueError("cannot split table name %r" % (name,))
    return parts[0], parts[1]


def _lookup(name):
    key = normalize_name(name)
    try:
        return TABLE_METADATA[key]
    except KeyError:
        raise UnknownTableError("table %r is not registered in table_registry" % (name,))


def is_known_table(name):
    """True for any registered table or view."""
    try:
        return normalize_name(name) in TABLE_METADATA
    except ValueError:
        return False


def get_metadata(name):
    """A copy of the TABLE_METADATA entry (callers may modify it freely)."""
    return copy.deepcopy(_lookup(name))


def partition_columns(name):
    """Partition columns in DDL order, ``()`` for unpartitioned tables and views."""
    return tuple(_lookup(name)["partition_cols"])


def bucketing(name):
    """``(bucket_cols, num_buckets, sort_cols)``; ``((), None, ())`` when not bucketed."""
    meta = _lookup(name)
    return tuple(meta["bucket_cols"]), meta["num_buckets"], tuple(meta["sort_cols"])


def is_view(name):
    """True for registered views; unregistered names (scratch tables) are not views."""
    key = normalize_name(name)
    meta = TABLE_METADATA.get(key)
    return bool(meta) and meta["kind"] == "view"


def layer_of(name):
    """Layer key (``raw`` ... ``audit``) of a table, derived from its database.

    Works for unregistered names in a known database as well, e.g. the ``tmp_*`` scratch
    tables the heavy SQL creates in synth_features.
    """
    key = normalize_name(name)
    meta = TABLE_METADATA.get(key)
    if meta:
        return meta["layer"]
    db, _ = split_name(key)
    if db in _DB_TO_LAYER:
        return _DB_TO_LAYER[db]
    raise UnknownTableError("cannot determine the layer of %r" % (name,))


def all_tables(layer=None, include_views=False):
    """Registered names in catalog order, optionally limited to one layer."""
    wanted = _layer_key(layer) if layer is not None else None
    result = []
    for name, meta in TABLE_METADATA.items():
        if wanted is not None and meta["layer"] != wanted:
            continue
        if meta["kind"] == "view" and not include_views:
            continue
        result.append(name)
    return result


def all_views(layer=None):
    return [name for name in all_tables(layer, include_views=True) if TABLE_METADATA[name]["kind"] == "view"]


def table_location(name, config=None, qualified=False):
    """HDFS location of a table for the given configuration (``None`` for views).

    The static ``TABLE_METADATA[...]["location"]`` uses the base.yaml roots; this function
    honours environment overrides of the ``hdfs`` section.
    """
    key = normalize_name(name)
    meta = _lookup(key)
    if meta["kind"] == "view":
        return None
    paths = HdfsPaths(config)
    location = _default_location(key, meta, paths)
    return paths.qualify(location) if qualified else location


def raw_table_for_feed(feed):
    """``"pos_transactions"`` -> ``Tables.RAW_POS_TRANSACTIONS``."""
    wanted = str(feed).strip().lower()
    for name, meta in TABLE_METADATA.items():
        if meta["layer"] == "raw" and meta.get("feed") == wanted:
            return name
    raise UnknownTableError("no raw table registered for feed %r" % (feed,))


def tables_partitioned_by(column):
    """Tables having ``column`` among their partition columns (used by the purge job)."""
    col = str(column).strip().lower()
    return [name for name, meta in TABLE_METADATA.items() if col in meta["partition_cols"]]


def bucketed_tables():
    return [name for name, meta in TABLE_METADATA.items() if meta["bucket_cols"]]


def view_dependencies(view, recursive=False):
    """Base objects of a view; with ``recursive`` views are expanded down to tables."""
    meta = _lookup(view)
    if meta["kind"] != "view":
        raise ValueError("%s is not a view" % view)
    direct = list(meta["base_tables"])
    if not recursive:
        return direct
    resolved = []
    for base in direct:
        if is_view(base):
            for inner in view_dependencies(base, recursive=True):
                if inner not in resolved:
                    resolved.append(inner)
        elif base not in resolved:
            resolved.append(base)
    return resolved


def views_over(table, recursive=True):
    """Views that read ``table`` (directly, or through other views when ``recursive``)."""
    key = normalize_name(table)
    return [name for name in all_views() if key in view_dependencies(name, recursive=recursive)]


def retention_days(name, config=None):
    """Partition retention in days for a partitioned table, ``None`` otherwise.

    Driven by the ``retention`` section (raw_days, stage_days, core_days, audit_days); the
    feature and mart layers follow ``core_days``.
    """
    meta = _lookup(name)
    if meta["kind"] == "view" or not meta["partition_cols"]:
        return None
    key = _RETENTION_KEYS[meta["layer"]]
    value = lookup_config_value(config, "retention.%s" % key, _DEFAULT_RETENTION[key])
    try:
        return int(value)
    except (TypeError, ValueError):
        logger.warning("retention.%s=%r is not an integer, using %s", key, value, _DEFAULT_RETENTION[key])
        return _DEFAULT_RETENTION[key]


def summary_by_layer():
    """``{layer: {"tables": n, "views": n}}`` in layer order (60 tables / 8 views overall)."""
    result = OrderedDict((layer, {"tables": 0, "views": 0}) for layer in LAYERS)
    for meta in TABLE_METADATA.values():
        bucket = "views" if meta["kind"] == "view" else "tables"
        result[meta["layer"]][bucket] += 1
    return result
