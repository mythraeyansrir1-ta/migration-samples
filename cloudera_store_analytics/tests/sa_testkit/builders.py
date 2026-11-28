"""
Typed DataFrame builders over the canonical sample rows.

Every builder takes ``(spark, rows=None)``: without ``rows`` it returns the sample data of
``sa_testkit.sample_rows``; with ``rows`` it builds the same typed frame from the given dicts
(missing columns are null, values are coerced to the column types).  Frames carry the
table's partition columns last, like ``spark.table``.  ``dim_date_df`` takes a date range
instead of rows.

``frames_for(spark, job.input_tables)`` returns ``{table: DataFrame}`` ready for
``spark_helpers.stub_job_io``.
"""
import datetime

from store_analytics.common.table_registry import Tables, normalize_name

from sa_testkit import sample_rows
from sa_testkit.spark_helpers import table_df


def _build(spark, table, rows, default_rows):
    return table_df(spark, table, default_rows() if rows is None else rows)


def dim_date_df(spark, start=datetime.date(2023, 1, 1), end=datetime.date(2024, 2, 29), rows=None):
    """DIM_DATE for ``start``..``end`` (inclusive); the default covers FY2023 plus LY dates."""
    data = rows if rows is not None else sample_rows.dim_date_rows(start, end)
    return table_df(spark, Tables.DIM_DATE, data)


# -- dimensions -----------------------------------------------------------------------------
def dim_store_df(spark, rows=None):
    return _build(spark, Tables.DIM_STORE, rows, sample_rows.dim_store_rows)


def dim_product_df(spark, rows=None):
    """All SCD2 versions (SKU0000124 has two)."""
    return _build(spark, Tables.DIM_PRODUCT, rows, sample_rows.dim_product_rows)


def dim_customer_df(spark, rows=None):
    """All SCD2 versions, including the soft-deleted L000100710."""
    return _build(spark, Tables.DIM_CUSTOMER, rows, sample_rows.dim_customer_rows)


def dim_supplier_df(spark, rows=None):
    return _build(spark, Tables.DIM_SUPPLIER, rows, sample_rows.dim_supplier_rows)


def dim_promotion_df(spark, rows=None):
    return _build(spark, Tables.DIM_PROMOTION, rows, sample_rows.dim_promotion_rows)


def v_customer_current_df(spark, rows=None):
    return _build(spark, Tables.V_CUSTOMER_CURRENT, rows, sample_rows.v_customer_current_rows)


def v_product_current_df(spark, rows=None):
    return _build(spark, Tables.V_PRODUCT_CURRENT, rows, sample_rows.v_product_current_rows)


# -- stage ----------------------------------------------------------------------------------
def stg_pos_transactions_df(spark, rows=None):
    return _build(spark, Tables.STG_POS_TRANSACTIONS, rows, sample_rows.stg_pos_transactions_rows)


def stg_pos_line_items_df(spark, rows=None):
    return _build(spark, Tables.STG_POS_LINE_ITEMS, rows, sample_rows.stg_pos_line_items_rows)


def stg_ecom_orders_df(spark, rows=None):
    return _build(spark, Tables.STG_ECOM_ORDERS, rows, sample_rows.stg_ecom_orders_rows)


def stg_clickstream_events_df(spark, rows=None):
    return _build(spark, Tables.STG_CLICKSTREAM_EVENTS, rows, sample_rows.stg_clickstream_events_rows)


def stg_customer_cdc_df(spark, rows=None):
    return _build(spark, Tables.STG_CUSTOMER_CDC, rows, sample_rows.stg_customer_cdc_rows)


def stg_loyalty_events_df(spark, rows=None):
    return _build(spark, Tables.STG_LOYALTY_EVENTS, rows, sample_rows.stg_loyalty_events_rows)


def stg_product_df(spark, rows=None):
    return _build(spark, Tables.STG_PRODUCT, rows, sample_rows.stg_product_rows)


def stg_price_history_df(spark, rows=None):
    return _build(spark, Tables.STG_PRICE_HISTORY, rows, sample_rows.stg_price_history_rows)


def stg_inventory_snapshot_df(spark, rows=None):
    return _build(spark, Tables.STG_INVENTORY_SNAPSHOT, rows, sample_rows.stg_inventory_snapshot_rows)


def stg_shipments_df(spark, rows=None):
    return _build(spark, Tables.STG_SHIPMENTS, rows, sample_rows.stg_shipments_rows)


def stg_promotions_df(spark, rows=None):
    return _build(spark, Tables.STG_PROMOTIONS, rows, sample_rows.stg_promotions_rows)


def stg_returns_df(spark, rows=None):
    return _build(spark, Tables.STG_RETURNS, rows, sample_rows.stg_returns_rows)


def stg_store_df(spark, rows=None):
    return _build(spark, Tables.STG_STORE, rows, sample_rows.stg_store_rows)


def fx_rates_df(spark, rows=None):
    """STG_FX_RATES: CAD<->USD daily close for 2024-01-11..15, weekend carried forward."""
    return _build(spark, Tables.STG_FX_RATES, rows, sample_rows.stg_fx_rates_rows)


# -- core facts -----------------------------------------------------------------------------
def fact_sales_line_df(spark, rows=None):
    return _build(spark, Tables.FACT_SALES_LINE, rows, sample_rows.fact_sales_line_rows)


def fact_sales_txn_df(spark, rows=None):
    return _build(spark, Tables.FACT_SALES_TXN, rows, sample_rows.fact_sales_txn_rows)


def fact_returns_df(spark, rows=None):
    return _build(spark, Tables.FACT_RETURNS, rows, sample_rows.fact_returns_rows)


def fact_inventory_daily_df(spark, rows=None):
    return _build(spark, Tables.FACT_INVENTORY_DAILY, rows, sample_rows.fact_inventory_daily_rows)


def fact_loyalty_ledger_df(spark, rows=None):
    return _build(spark, Tables.FACT_LOYALTY_LEDGER, rows, sample_rows.fact_loyalty_ledger_rows)


# -- raw ------------------------------------------------------------------------------------
def raw_df(spark, feed_or_table, rows=None):
    """Raw (string) landing representation of a feed: ``raw_df(spark, "returns")``."""
    from store_analytics.common.schema_registry import raw_table_for
    table = raw_table_for(feed_or_table)
    return table_df(spark, table, sample_rows.rows_for(table) if rows is None else rows)


# -- registry -------------------------------------------------------------------------------
BUILDERS = {
    Tables.DIM_DATE: dim_date_df,
    Tables.DIM_STORE: dim_store_df,
    Tables.DIM_PRODUCT: dim_product_df,
    Tables.DIM_CUSTOMER: dim_customer_df,
    Tables.DIM_SUPPLIER: dim_supplier_df,
    Tables.DIM_PROMOTION: dim_promotion_df,
    Tables.V_CUSTOMER_CURRENT: v_customer_current_df,
    Tables.V_PRODUCT_CURRENT: v_product_current_df,
    Tables.STG_POS_TRANSACTIONS: stg_pos_transactions_df,
    Tables.STG_POS_LINE_ITEMS: stg_pos_line_items_df,
    Tables.STG_ECOM_ORDERS: stg_ecom_orders_df,
    Tables.STG_CLICKSTREAM_EVENTS: stg_clickstream_events_df,
    Tables.STG_CUSTOMER_CDC: stg_customer_cdc_df,
    Tables.STG_LOYALTY_EVENTS: stg_loyalty_events_df,
    Tables.STG_PRODUCT: stg_product_df,
    Tables.STG_PRICE_HISTORY: stg_price_history_df,
    Tables.STG_INVENTORY_SNAPSHOT: stg_inventory_snapshot_df,
    Tables.STG_SHIPMENTS: stg_shipments_df,
    Tables.STG_PROMOTIONS: stg_promotions_df,
    Tables.STG_RETURNS: stg_returns_df,
    Tables.STG_STORE: stg_store_df,
    Tables.STG_FX_RATES: fx_rates_df,
    Tables.FACT_SALES_LINE: fact_sales_line_df,
    Tables.FACT_SALES_TXN: fact_sales_txn_df,
    Tables.FACT_RETURNS: fact_returns_df,
    Tables.FACT_INVENTORY_DAILY: fact_inventory_daily_df,
    Tables.FACT_LOYALTY_LEDGER: fact_loyalty_ledger_df,
}


def build(spark, table_name, rows=None):
    """Builder lookup by table name; raw tables are served from their landing sample rows."""
    name = normalize_name(table_name)
    if name in BUILDERS:
        return BUILDERS[name](spark, rows=rows)
    if name.startswith("synth_raw."):
        return raw_df(spark, name, rows)
    if rows is not None:
        return table_df(spark, name, rows)
    raise KeyError("no sample builder for %s; pass rows=[...] or add it to sa_testkit.builders" % name)


def frames_for(spark, table_names, allow_empty=False, **rows_by_table):
    """``{table: DataFrame}`` for ``table_names`` (typically ``job.input_tables``).

    Keyword arguments override the rows of single tables by short name:
    ``frames_for(spark, tables, dim_store=[...])``.  With ``allow_empty`` tables without
    sample data become empty typed frames instead of raising.
    """
    frames = {}
    for table in table_names:
        name = normalize_name(table)
        short = name.split(".", 1)[1]
        rows = rows_by_table.get(short)
        try:
            frames[name] = build(spark, name, rows)
        except KeyError:
            if not allow_empty:
                raise
            frames[name] = table_df(spark, name, [])
    return frames


def core_sales_frames(spark):
    """Inputs of the sales fact build: POS + e-commerce stage, dimensions and FX rates."""
    return frames_for(spark, (Tables.STG_POS_TRANSACTIONS, Tables.STG_POS_LINE_ITEMS, Tables.STG_ECOM_ORDERS,
                              Tables.DIM_STORE, Tables.DIM_PRODUCT, Tables.DIM_CUSTOMER, Tables.DIM_DATE,
                              Tables.DIM_PROMOTION, Tables.STG_FX_RATES))
