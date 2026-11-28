"""
Sales fact build: ``synth_core.fact_sales_line`` and ``synth_core.fact_sales_txn``.

Step ``core.fact_sales`` of the daily_sales pipeline (wf_stage_core_daily, after the
dimension builds).  One run produces the sale_dt partition of the run date plus every
earlier partition that received late arriving records in the current load window.

Flow
----
1. ``build_pos_lines``       POS headers + lines from staging, SALE and RETURN only (VOID and
                              NO_SALE receipts never reach the fact)
2. ``build_ecom_lines``      e-commerce orders exploded into lines (``posexplode`` of the
                              ``items`` array), cancelled / failed orders removed
3. ``unify_channels``        one line layout for STORE, WEB and APP; ``sales_line_id``
4. ``attach_dimension_keys`` store (SCD1), product and customer (SCD2 as-of ``sale_ts``),
                              promotion, date keys; unit cost of the product version
5. ``resolve_tax_codes`` / ``derive_tax_regions``  inputs of BR-02
6. ``allocate_transaction_discounts``  receipt coupons spread over the lines (BR-03)
7. ``compute_line_tax``      tax per line on the net amount (BR-02)
8. ``apply_fx_conversion``   fx_rate_to_usd, net_amt_usd, unit cost in transaction currency
9. ``compute_margins``       cost_amt, margin_amt (BR-04)
10. ``build_txn_header``     fact_sales_txn rolled up from the lines
11. ``reconcile_with_pos_totals``  rebuilt receipts vs. the POS header totals

Late arrivals
-------------
Registers re-send receipts after network outages, so a stage partition business_dt=D-3 can
get new rows in the load of day D.  The run asks ``IncrementalLoadManager`` for the ingest
window since the last successful run (watermark ``build_fact_sales``), finds stage rows
ingested in that window for earlier business dates and lets ``LateArrivingHandler`` decide
which partitions inside ``business.late_arrival_window_days`` (7) are rebuilt.  Rebuilt
partitions are produced completely from stage (all rows of that business date), so the
dynamic partition overwrite in ``write_table`` replaces them safely.  Rows older than the
window are only counted and logged; they are replayed with
``scripts/replay_failed_partitions.py`` (``--param mode=range``).

Amounts are kept in the transaction currency (CAD for S0109 and the other Canadian stores);
``net_amt_usd`` is the base currency value used by the marts.  ``unit_cost`` comes from
dim_product in USD and is converted into the transaction currency with the day's rate.

Parameters (``--param``)
------------------------
mode=daily|range           ``range`` rebuilds --start-date..--end-date without late detection
extra_dates=a,b            additional business dates to rebuild in daily mode
late_arrivals=true|false   switch late arrival detection off (DR reruns)
max_recon_mismatch_pct     tolerated share of receipts not matching the POS totals (default 0.5)
max_unknown_product_pct    tolerated share of lines without product key (default 0.1)
skip_reconciliation=true   skip the POS total reconciliation (performance tests only)
"""
import collections
import datetime
from decimal import Decimal

from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType

from store_analytics.common.business_rules import DEFAULT_TAX_RATES, EXEMPT_TAX_CODES, STANDARD_TAX_CODE
from store_analytics.common.constants import (
    BASE_CURRENCY,
    ONLINE_DC_STORE_ID,
    SOURCE_SYSTEM_CHANNEL,
    STATUS_PARTIAL,
)
from store_analytics.common.dataframe_utils import (
    add_audit_columns,
    coalesce_by_estimated_size,
    deduplicate,
    to_decimal,
    union_all_by_name,
)
from store_analytics.common.date_utils import add_days, date_range, format_date, parse_date
from store_analytics.common.exceptions import ConfigError, DataQualityError
from store_analytics.common.job_base import SparkJob
from store_analytics.common.table_registry import Tables
from store_analytics.engineering.core.currency_conversion import convert_to_base, load_fx_rates
from store_analytics.engineering.core.surrogate_keys import UNKNOWN_SK, lookup_surrogate_key

MONEY = DecimalType(18, 2)
COST = DecimalType(18, 4)
RATE = DecimalType(18, 8)
TAX_RATE = DecimalType(9, 6)

#: receipt types that produce fact rows; VOID / NO_SALE only matter for cashier audits
SALES_TXN_TYPES = ("SALE", "RETURN")
#: e-commerce order states that never became revenue
EXCLUDED_ORDER_STATUSES = ("CANCELLED", "PAYMENT_FAILED", "FRAUD_REJECTED")
#: channel -> source system for e-commerce orders (inverse of constants.SOURCE_SYSTEM_CHANNEL)
ECOM_SOURCE_SYSTEMS = dict((channel, system) for system, channel in SOURCE_SYSTEM_CHANNEL.items()
                           if channel != "STORE")

#: Tax code of e-commerce items.  The webstore order feed carries no tax code and the catalog
#: feed has none either (RDE-1190, open since 2021); POS lines carry the register's code.
#: Until the catalog delivers it: attributes['tax_code'] of the product, then the department
#: default below, then STD.  Pharmacy is EXEMPT for vitamins/OTC; prescriptions (RX) are never
#: sold online.
DEPT_DEFAULT_TAX_CODES = collections.OrderedDict([
    ("D10", "FOOD"),
    ("D80", "EXEMPT"),
])

#: tax region used for Canadian stores and Canadian ship-to addresses (HST)
CANADA_TAX_REGION = "CA"

#: columns of fact_sales_line in table order (partition column last)
FACT_LINE_COLUMNS = (
    "sales_line_id", "txn_id", "line_nbr", "channel", "store_sk", "store_id", "product_sk", "sku_id",
    "customer_sk", "loyalty_id", "date_sk", "sale_ts", "qty", "unit_price", "gross_amt", "line_discount_amt",
    "allocated_txn_discount_amt", "net_amt", "tax_amt", "unit_cost", "cost_amt", "margin_amt", "promo_id",
    "promo_sk", "currency_cd", "fx_rate_to_usd", "net_amt_usd", "is_return", "is_late_arrival",
    "source_system", "load_ts", "sale_dt",
)
FACT_TXN_COLUMNS = (
    "txn_id", "channel", "store_sk", "store_id", "customer_sk", "loyalty_id", "date_sk", "sale_ts",
    "line_count", "unit_count", "gross_amt", "discount_amt", "net_amt", "tax_amt", "cost_amt", "margin_amt",
    "net_amt_usd", "tender_type", "has_promo", "distinct_category_cnt", "is_return_txn", "load_ts", "sale_dt",
)

#: unified line layout produced by build_pos_lines / build_ecom_lines
LINE_COLUMNS = (
    "txn_id", "line_nbr", "channel", "store_id", "sku_id", "loyalty_id", "sale_ts", "business_dt", "qty",
    "unit_price", "gross_amt", "line_discount_amt", "txn_discount_amt", "promo_id", "tax_code",
    "ship_region_cd", "ship_country_cd", "currency_cd", "source_system", "tender_type", "txn_type",
    "ingest_dt", "is_late_arrival",
)

DEFAULT_LATE_WINDOW_DAYS = 7
#: how far back the late-arrival scan looks for rows beyond the window (reported, not loaded)
LATE_SCAN_DAYS = 31
DEFAULT_MAX_RECON_MISMATCH_PCT = 0.5
DEFAULT_MAX_UNKNOWN_PRODUCT_PCT = 0.1
DEFAULT_RECON_TOLERANCE = Decimal("0.02")


# ---------------------------------------------------------------------------------------------
# small column helpers
# ---------------------------------------------------------------------------------------------
def _money(column):
    """Round half-up to cents as DECIMAL(18,2) (BR-01)."""
    return to_decimal(column, 18, 2)


def _zero_money():
    return F.lit(0).cast(MONEY)


def _nz(column):
    """NULL-safe money column (missing discounts count as 0)."""
    return F.coalesce(column, _zero_money())


def _sales_line_id(txn_col="txn_id", line_col="line_nbr"):
    """``<txn_id>-<line_nbr padded to 3>`` - stable across reruns, unique per channel."""
    return F.concat_ws("-", F.col(txn_col), F.lpad(F.col(line_col).cast("string"), 3, "0"))


def _date_sk(ts_col):
    return F.date_format(F.col(ts_col), "yyyyMMdd").cast("int")


def _decimal_literal_map(mapping, data_type=TAX_RATE):
    """``create_map`` of string keys to decimal literals (all values cast to one type)."""
    entries = []
    for key, value in mapping.items():
        entries.append(F.lit(str(key).upper()))
        entries.append(F.lit(str(value)).cast(data_type))
    if not entries:
        return None
    return F.create_map(*entries)


def _string_literal_map(mapping):
    entries = []
    for key, value in mapping.items():
        entries.extend([F.lit(str(key)), F.lit(str(value))])
    return F.create_map(*entries) if entries else None


# ---------------------------------------------------------------------------------------------
# 1-3: line extraction per channel
# ---------------------------------------------------------------------------------------------
def build_pos_lines(txn_df, lines_df, txn_types=SALES_TXN_TYPES):
    """POS receipt lines in the unified line layout (:data:`LINE_COLUMNS`).

    ``txn_df`` / ``lines_df`` are stg_pos_transactions / stg_pos_line_items rows of the
    business dates being built.  Only receipts of ``txn_types`` are kept.  If a receipt was
    loaded twice (re-send on two ingest days) the most recently loaded header and line win.
    ``txn_discount_amt`` carries the header ``discount_amt`` (line discounts + coupons);
    :func:`allocate_transaction_discounts` derives the coupon part from it.
    """
    headers = txn_df.where(F.upper(F.col("txn_type")).isin(*[t.upper() for t in txn_types]))
    headers = deduplicate(headers, ["txn_id"], ["load_ts", "ingest_dt"], keep="last")
    lines = deduplicate(lines_df, ["txn_id", "line_nbr"], ["load_ts", "ingest_dt"], keep="last")

    h = headers.select(
        F.col("txn_id"),
        F.col("store_id").alias("h_store_id"),
        F.col("txn_ts"),
        F.col("business_dt").alias("h_business_dt"),
        F.col("loyalty_id"),
        F.upper(F.col("txn_type")).alias("txn_type"),
        F.col("tender_type"),
        F.col("discount_amt").alias("txn_discount_amt"),
        F.col("currency_cd"),
        F.col("source_system"),
        F.col("ingest_dt").alias("h_ingest_dt"),
    )
    l = lines.select(
        F.col("txn_id"),
        F.col("line_nbr"),
        F.col("store_id").alias("l_store_id"),
        F.col("sku_id"),
        F.col("qty"),
        F.col("unit_price"),
        F.col("ext_price"),
        F.col("line_discount_amt"),
        F.col("promo_id"),
        F.col("tax_code"),
    )
    joined = l.join(h, on="txn_id", how="inner")
    business_dt = F.coalesce(F.col("h_business_dt"), F.date_format(F.col("txn_ts"), "yyyy-MM-dd"))
    gross = F.coalesce(F.col("ext_price"), _money(F.col("qty") * F.col("unit_price")))
    return joined.select(
        F.col("txn_id"),
        F.col("line_nbr").cast("int").alias("line_nbr"),
        F.lit("STORE").alias("channel"),
        F.coalesce(F.col("h_store_id"), F.col("l_store_id")).alias("store_id"),
        F.col("sku_id"),
        F.when(F.trim(F.col("loyalty_id")) == "", F.lit(None)).otherwise(F.col("loyalty_id")).alias("loyalty_id"),
        F.col("txn_ts").alias("sale_ts"),
        business_dt.alias("business_dt"),
        F.col("qty").cast("int").alias("qty"),
        F.col("unit_price").cast(MONEY).alias("unit_price"),
        gross.cast(MONEY).alias("gross_amt"),
        _nz(F.col("line_discount_amt").cast(MONEY)).alias("line_discount_amt"),
        F.col("txn_discount_amt").cast(MONEY).alias("txn_discount_amt"),
        F.when(F.trim(F.col("promo_id")) == "", F.lit(None)).otherwise(F.col("promo_id")).alias("promo_id"),
        F.upper(F.col("tax_code")).alias("tax_code"),
        F.lit(None).cast("string").alias("ship_region_cd"),
        F.lit(None).cast("string").alias("ship_country_cd"),
        F.coalesce(F.col("currency_cd"), F.lit(BASE_CURRENCY)).alias("currency_cd"),
        F.coalesce(F.col("source_system"), F.lit("POS_STORELINE")).alias("source_system"),
        F.col("tender_type"),
        F.col("txn_type"),
        F.col("h_ingest_dt").alias("ingest_dt"),
        (F.coalesce(F.col("h_ingest_dt"), business_dt) > business_dt).alias("is_late_arrival"),
    )


def find_orphan_lines(txn_df, lines_df):
    """Stage lines whose receipt header is missing (header rejected in staging or not yet landed)."""
    return lines_df.join(txn_df.select("txn_id").distinct(), on="txn_id", how="left_anti")


def build_ecom_lines(orders_df, excluded_statuses=EXCLUDED_ORDER_STATUSES, default_store_id=ONLINE_DC_STORE_ID):
    """E-commerce order items in the unified line layout.

    Items are exploded with their position (``line_nbr`` = position + 1, the same numbering
    the webstore uses on the invoice).  Orders without items or in ``excluded_statuses`` are
    dropped.  Web orders carry no basket-level coupon in the feed, so ``txn_discount_amt``
    stays NULL and the allocation step books nothing for them.
    """
    orders = orders_df.where(~F.upper(F.coalesce(F.col("order_status"), F.lit(""))).isin(
        *[s.upper() for s in excluded_statuses]))
    orders = orders.where(F.col("items").isNotNull() & (F.size(F.col("items")) > 0))
    orders = deduplicate(orders, ["order_id"], ["load_ts", "ingest_dt"], keep="last")
    exploded = orders.select(
        F.col("order_id"),
        F.col("order_ts"),
        F.col("order_dt"),
        F.col("loyalty_id"),
        F.upper(F.col("channel")).alias("channel"),
        F.col("ship_to"),
        F.col("payment_method"),
        F.col("currency_cd"),
        F.col("fulfillment_store_id"),
        F.col("ingest_dt"),
        F.posexplode(F.col("items")).alias("item_pos", "item"),
    )
    business_dt = F.coalesce(F.col("order_dt"), F.date_format(F.col("order_ts"), "yyyy-MM-dd"))
    source_map = _string_literal_map(ECOM_SOURCE_SYSTEMS)
    return exploded.select(
        F.col("order_id").alias("txn_id"),
        (F.col("item_pos") + 1).cast("int").alias("line_nbr"),
        F.col("channel"),
        F.coalesce(F.col("fulfillment_store_id"), F.lit(default_store_id)).alias("store_id"),
        F.col("item.sku_id").alias("sku_id"),
        F.col("loyalty_id"),
        F.col("order_ts").alias("sale_ts"),
        business_dt.alias("business_dt"),
        F.col("item.qty").cast("int").alias("qty"),
        F.col("item.unit_price").cast(MONEY).alias("unit_price"),
        _money(F.col("item.qty") * F.col("item.unit_price")).alias("gross_amt"),
        _nz(F.col("item.discount_amt").cast(MONEY)).alias("line_discount_amt"),
        F.lit(None).cast(MONEY).alias("txn_discount_amt"),
        F.col("item.promo_id").alias("promo_id"),
        F.lit(None).cast("string").alias("tax_code"),
        F.col("ship_to.region_cd").alias("ship_region_cd"),
        F.col("ship_to.country_cd").alias("ship_country_cd"),
        F.coalesce(F.col("currency_cd"), F.lit(BASE_CURRENCY)).alias("currency_cd"),
        F.coalesce(source_map[F.col("channel")], F.lit("ECOM_WEBSTORE")).alias("source_system"),
        F.col("payment_method").alias("tender_type"),
        F.lit("SALE").alias("txn_type"),
        F.col("ingest_dt"),
        (F.coalesce(F.col("ingest_dt"), business_dt) > business_dt).alias("is_late_arrival"),
    )


def unify_channels(pos_lines, ecom_lines):
    """Union of the channel line frames with the ``sales_line_id`` key and ``is_return`` flag."""
    frames = [frame for frame in (pos_lines, ecom_lines) if frame is not None]
    if not frames:
        raise ValueError("unify_channels needs at least one line frame")
    unified = union_all_by_name(frames)
    unified = unified.select(*[c for c in LINE_COLUMNS if c in unified.columns])
    return (unified
            .withColumn("sales_line_id", _sales_line_id())
            .withColumn("is_return", F.coalesce(F.col("qty"), F.lit(0)) < 0))


def duplicate_line_ids(lines_df):
    """``sales_line_id`` values occurring more than once (txn id collisions between sources)."""
    return lines_df.groupBy("sales_line_id").count().where(F.col("count") > 1)


# ---------------------------------------------------------------------------------------------
# 4-5: dimension keys and tax inputs
# ---------------------------------------------------------------------------------------------
def attach_dimension_keys(lines_df, stores_df, products_df, customers_df, promotions_df=None):
    """Surrogate keys and the dimension attributes the later steps need.

    * ``store_sk``    dim_store is SCD1 - plain key lookup
    * ``product_sk``  dim_product SCD2, version valid at ``sale_ts`` (a price/cost change on
                      the day of the sale is honoured to the second)
    * ``customer_sk`` dim_customer SCD2 as-of ``sale_ts``; anonymous lines get UNKNOWN_SK
    * ``promo_sk``    NULL without promo id, UNKNOWN_SK for promo ids dim_promotion lacks
    * ``date_sk``     yyyyMMdd of the sale timestamp (dim_date key convention)

    Product attributes (``unit_cost`` in USD, department, category, attributes map) are
    taken from the matched version; store attributes (region, country, currency) from
    dim_store.  Missing keys are UNKNOWN_SK (-1), never NULL, so the marts keep the rows.
    """
    keyed = lookup_surrogate_key(lines_df, stores_df, ["store_id"], ["store_id"], "store_sk",
                                 default=UNKNOWN_SK)
    keyed = lookup_surrogate_key(keyed, products_df, ["sku_id"], ["sku_id"], "product_sk",
                                 default=UNKNOWN_SK, as_of_col="sale_ts")
    keyed = lookup_surrogate_key(keyed, customers_df, ["loyalty_id"], ["loyalty_id"], "customer_sk",
                                 default=UNKNOWN_SK, as_of_col="sale_ts")
    keyed = keyed.withColumn("customer_sk", F.when(F.col("loyalty_id").isNull(), F.lit(UNKNOWN_SK).cast("bigint"))
                             .otherwise(F.col("customer_sk")))
    if promotions_df is not None:
        keyed = lookup_surrogate_key(keyed, promotions_df, ["promo_id"], ["promo_id"], "promo_sk",
                                     default=UNKNOWN_SK)
        keyed = keyed.withColumn("promo_sk", F.when(F.col("promo_id").isNull(), F.lit(None).cast("bigint"))
                                 .otherwise(F.col("promo_sk")))
    else:
        keyed = keyed.withColumn("promo_sk", F.lit(None).cast("bigint"))

    product_attrs = products_df.select(
        F.col("product_sk").alias("_p_sk"),
        F.col("unit_cost").cast(COST).alias("unit_cost_usd"),
        F.col("dept_cd"),
        F.col("category_cd"),
        F.col("attributes").alias("product_attributes"),
    ).dropDuplicates(["_p_sk"])
    store_attrs = stores_df.select(
        F.col("store_sk").alias("_s_sk"),
        F.col("region_cd").alias("store_region_cd"),
        F.col("address.country_cd").alias("store_country_cd"),
        F.col("currency_cd").alias("store_currency_cd"),
    ).dropDuplicates(["_s_sk"])
    enriched = (keyed
                .join(F.broadcast(product_attrs), F.col("product_sk") == F.col("_p_sk"), "left")
                .drop("_p_sk")
                .join(F.broadcast(store_attrs), F.col("store_sk") == F.col("_s_sk"), "left")
                .drop("_s_sk"))
    return enriched.withColumn("date_sk", _date_sk("sale_ts"))


def resolve_tax_codes(lines_df, dept_defaults=None):
    """Fill ``tax_code`` for lines without one (all e-commerce items, see DEPT_DEFAULT_TAX_CODES)."""
    defaults = DEPT_DEFAULT_TAX_CODES if dept_defaults is None else dept_defaults
    dept_map = _string_literal_map(defaults)
    from_attributes = F.upper(F.col("product_attributes").getItem("tax_code")) \
        if "product_attributes" in lines_df.columns else F.lit(None).cast("string")
    candidates = [F.when(F.trim(F.col("tax_code")) != "", F.upper(F.col("tax_code"))), from_attributes]
    if dept_map is not None and "dept_cd" in lines_df.columns:
        candidates.append(dept_map[F.col("dept_cd")])
    candidates.append(F.lit(STANDARD_TAX_CODE))
    return lines_df.withColumn("tax_code", F.coalesce(*candidates))


def derive_tax_regions(lines_df):
    """``tax_region`` key of BR-02.

    Store sales are taxed where the store is (``CA`` - HST - for Canadian stores, else the
    store's region); web/app orders where they are shipped to, falling back to the
    fulfilment store when the ship-to region is missing (click & collect).
    """
    store_region = F.when(F.upper(F.col("store_country_cd")) == "CA", F.lit(CANADA_TAX_REGION)) \
        .otherwise(F.col("store_region_cd"))
    ship_region = F.when(F.upper(F.col("ship_country_cd")) == "CA", F.lit(CANADA_TAX_REGION)) \
        .otherwise(F.col("ship_region_cd"))
    region = F.when(F.col("channel") == "STORE", store_region) \
        .otherwise(F.coalesce(ship_region, store_region))
    return lines_df.withColumn("tax_region", F.upper(region))


# ---------------------------------------------------------------------------------------------
# 6-9: amounts
# ---------------------------------------------------------------------------------------------
def allocate_transaction_discounts(lines_df):
    """BR-03 with window functions: spread receipt-level coupons over the receipt's lines.

    Input columns: ``txn_id``, ``line_nbr``, ``gross_amt``, ``line_discount_amt`` and
    ``txn_discount_amt`` (the header discount = line discounts + coupons; NULL for orders
    without a basket discount).  The coupon (``txn_discount_amt`` minus the line discounts)
    is split pro rata to the positive line amounts after line discounts, each share rounded
    to cents; the rounding remainder goes to the largest line (lowest ``line_nbr`` on ties),
    so the shares add up to the coupon exactly.  With no positive line the coupon is split
    evenly.  Same result as ``business_rules.allocate_discount`` (verified in
    Jupyter_Notebooks/engineering/fact_sales_build_prototype).

    Adds ``allocated_txn_discount_amt`` DECIMAL(18,2); all input columns are kept.
    """
    by_txn = Window.partitionBy("txn_id")
    by_size = Window.partitionBy("txn_id").orderBy(F.col("_alloc_weight").desc(), F.col("line_nbr").asc())
    base = _nz(F.col("gross_amt")) - _nz(F.col("line_discount_amt"))
    staged = (lines_df
              .withColumn("_alloc_weight", F.when(base > 0, base).otherwise(_zero_money()))
              .withColumn("_alloc_total", F.sum("_alloc_weight").over(by_txn))
              .withColumn("_alloc_lines", F.count(F.lit(1)).over(by_txn))
              .withColumn("_alloc_coupon", F.coalesce(
                  (F.col("txn_discount_amt") - F.sum(_nz(F.col("line_discount_amt"))).over(by_txn)).cast(MONEY),
                  _zero_money())))
    share = F.when(F.col("_alloc_coupon") == 0, _zero_money()) \
        .when(F.col("_alloc_total") > 0,
              _money(F.col("_alloc_coupon") * F.col("_alloc_weight") / F.col("_alloc_total"))) \
        .otherwise(_money(F.col("_alloc_coupon") / F.col("_alloc_lines")))
    staged = staged.withColumn("_alloc_share", share.cast(MONEY))
    staged = staged.withColumn("_alloc_remainder",
                               (F.col("_alloc_coupon") - F.sum("_alloc_share").over(by_txn)).cast(MONEY))
    allocated = F.col("_alloc_share") + F.when(F.row_number().over(by_size) == 1, F.col("_alloc_remainder")) \
        .otherwise(_zero_money())
    return (staged
            .withColumn("allocated_txn_discount_amt", allocated.cast(MONEY))
            .drop("_alloc_weight", "_alloc_total", "_alloc_lines", "_alloc_coupon", "_alloc_share",
                  "_alloc_remainder"))


def tax_rate_column(tax_rates=None, tax_code_col="tax_code", region_col="tax_region"):
    """Column with the BR-02 rate: own rate of a non-standard code, else region, else default."""
    rates = collections.OrderedDict((str(k).upper(), v) for k, v in (tax_rates or DEFAULT_TAX_RATES).items())
    for code in EXEMPT_TAX_CODES:
        rates.setdefault(code, Decimal("0"))
    default_rate = F.lit(str(rates.get("DEFAULT", DEFAULT_TAX_RATES["default"]))).cast(TAX_RATE)
    rate_map = _decimal_literal_map(rates)
    code = F.upper(F.coalesce(F.col(tax_code_col), F.lit(STANDARD_TAX_CODE)))
    by_code = F.when(code != STANDARD_TAX_CODE, rate_map[code])
    by_region = rate_map[F.upper(F.col(region_col))]
    return F.coalesce(by_code, by_region, default_rate)


def compute_line_tax(lines_df, tax_rates=None):
    """``net_amt`` and ``tax_amt`` per line (BR-02, rounded half-up per line).

    net = gross - line discount - allocated coupon.  Returns have negative amounts and get
    negative tax.  Requires ``tax_code`` and ``tax_region`` (see :func:`resolve_tax_codes`,
    :func:`derive_tax_regions`).
    """
    net = (_nz(F.col("gross_amt")) - _nz(F.col("line_discount_amt"))
           - _nz(F.col("allocated_txn_discount_amt"))).cast(MONEY)
    with_net = lines_df.withColumn("net_amt", net)
    return (with_net
            .withColumn("tax_rate", tax_rate_column(tax_rates))
            .withColumn("tax_amt", _money(F.col("net_amt") * F.col("tax_rate"))))


def apply_fx_conversion(lines_df, fx_df, base_currency=BASE_CURRENCY):
    """Base-currency values: ``fx_rate_to_usd``, ``net_amt_usd`` and ``unit_cost``.

    The rate of the business date is attached through ``currency_conversion.convert_to_base``
    (weekend/holiday rates are carried forward by FxRatesJdbcExtractJob and
    stg_fx_rates_backfill.hql).  ``unit_cost`` arrives in USD from dim_product and is
    converted into the transaction currency (``unit_cost_usd / rate``, 4 decimals) so that
    margin is computed in one currency.  Lines whose rate is missing keep a NULL rate - the
    job validates that before writing.
    """
    prepared = lines_df.withColumn("fx_rate_dt", F.to_date(F.col("business_dt")))
    converted = convert_to_base(prepared, ["net_amt"], "currency_cd", "fx_rate_dt", fx_df,
                                rate_out_col="fx_rate_to_usd", suffix="_usd")
    rate = F.when(F.col("currency_cd") == base_currency, F.lit(1).cast(RATE)) \
        .otherwise(F.col("fx_rate_to_usd").cast(RATE))
    converted = converted.withColumn("fx_rate_to_usd", rate)
    unit_cost = F.when(F.col("currency_cd") == base_currency, F.col("unit_cost_usd")) \
        .otherwise(F.round(F.col("unit_cost_usd").cast("decimal(38,10)") / F.col("fx_rate_to_usd"), 4))
    return (converted
            .withColumn("net_amt_usd", _money(F.col("net_amt") * F.col("fx_rate_to_usd")))
            .withColumn("unit_cost", unit_cost.cast(COST))
            .drop("fx_rate_dt"))


def compute_margins(lines_df):
    """BR-04: ``cost_amt`` = unit cost x qty (cents), ``margin_amt`` = net - cost."""
    cost = _money(F.col("unit_cost") * F.col("qty"))
    return (lines_df
            .withColumn("cost_amt", cost)
            .withColumn("margin_amt", (F.col("net_amt") - F.col("cost_amt")).cast(MONEY)))


def finalize_line_columns(lines_df):
    """fact_sales_line layout (``sale_dt`` = business date of the receipt, partition last)."""
    staged = add_audit_columns(lines_df).withColumn("sale_dt", F.col("business_dt"))
    return staged.select(*FACT_LINE_COLUMNS)


# ---------------------------------------------------------------------------------------------
# 10-11: transaction header and reconciliation
# ---------------------------------------------------------------------------------------------
def build_txn_header(lines_df):
    """fact_sales_txn: one row per receipt / order rolled up from the fact lines.

    ``lines_df`` must carry ``tender_type`` and ``category_cd`` next to the fact columns
    (the job keeps them on the enriched frame).  ``discount_amt`` is line discounts plus
    the allocated coupon; ``is_return_txn`` is true when every line is a return.
    """
    total = lambda name: F.sum(_nz(F.col(name))).cast(MONEY).alias(name)  # noqa: E731
    rolled = lines_df.groupBy("txn_id", "sale_dt").agg(
        F.first("channel", ignorenulls=True).alias("channel"),
        F.first("store_sk", ignorenulls=True).alias("store_sk"),
        F.first("store_id", ignorenulls=True).alias("store_id"),
        F.first("customer_sk", ignorenulls=True).alias("customer_sk"),
        F.first("loyalty_id", ignorenulls=True).alias("loyalty_id"),
        F.min("date_sk").alias("date_sk"),
        F.min("sale_ts").alias("sale_ts"),
        F.count(F.lit(1)).cast("int").alias("line_count"),
        F.sum("qty").cast("int").alias("unit_count"),
        total("gross_amt"),
        F.sum(_nz(F.col("line_discount_amt")) + _nz(F.col("allocated_txn_discount_amt"))).cast(MONEY)
         .alias("discount_amt"),
        total("net_amt"),
        total("tax_amt"),
        total("cost_amt"),
        total("margin_amt"),
        total("net_amt_usd"),
        F.first("tender_type", ignorenulls=True).alias("tender_type"),
        (F.max(F.col("promo_id").isNotNull().cast("int")) == 1).alias("has_promo"),
        F.countDistinct("category_cd").cast("int").alias("distinct_category_cnt"),
        (F.min(F.col("is_return").cast("int")) == 1).alias("is_return_txn"),
    )
    rolled = rolled.withColumn("customer_sk", F.coalesce(F.col("customer_sk"), F.lit(UNKNOWN_SK).cast("bigint")))
    return add_audit_columns(rolled).select(*FACT_TXN_COLUMNS)


def reconcile_with_pos_totals(txn_fact_df, pos_headers_df, tolerance=DEFAULT_RECON_TOLERANCE):
    """Receipts whose rebuilt amounts differ from the POS header by more than ``tolerance``.

    Compared: gross vs. ``subtotal_amt``, discount vs. ``discount_amt``, tax vs. ``tax_amt``
    and net + tax vs. ``total_amt``.  Tax differences of a cent or two happen when a register
    rounds per receipt instead of per line (older StoreLine firmware in R03, RDE-1544);
    anything larger means a missing or doubled line.  Only STORE receipts are reconciled -
    web orders have no comparable header total.  Returns one row per mismatching receipt with
    the differences.
    """
    tol = F.lit(str(tolerance)).cast(MONEY)
    pos = pos_headers_df.select(
        F.col("txn_id"),
        F.col("subtotal_amt").cast(MONEY).alias("pos_subtotal_amt"),
        F.col("discount_amt").cast(MONEY).alias("pos_discount_amt"),
        F.col("tax_amt").cast(MONEY).alias("pos_tax_amt"),
        F.col("total_amt").cast(MONEY).alias("pos_total_amt"),
    ).dropDuplicates(["txn_id"])
    built = txn_fact_df.where(F.col("channel") == "STORE").select(
        "txn_id", "store_id", "sale_dt", "gross_amt", "discount_amt", "net_amt", "tax_amt")
    joined = built.join(pos, on="txn_id", how="left")
    diffs = joined.select(
        "txn_id", "store_id", "sale_dt",
        (F.col("gross_amt") - F.col("pos_subtotal_amt")).alias("subtotal_diff"),
        (F.col("discount_amt") - F.col("pos_discount_amt")).alias("discount_diff"),
        (F.col("tax_amt") - F.col("pos_tax_amt")).alias("tax_diff"),
        (F.col("net_amt") + F.col("tax_amt") - F.col("pos_total_amt")).alias("total_diff"),
        F.col("pos_total_amt").isNull().alias("missing_pos_header"),
    )
    off = (F.abs(F.col("subtotal_diff")) > tol) | (F.abs(F.col("discount_diff")) > tol) | \
          (F.abs(F.col("tax_diff")) > tol) | (F.abs(F.col("total_diff")) > tol) | F.col("missing_pos_header")
    return diffs.where(off)


# ---------------------------------------------------------------------------------------------
# validation helpers (pure, return dicts of counts)
# ---------------------------------------------------------------------------------------------
def line_quality_counts(lines_df):
    """Counts used by the job's blocking checks, computed in a single aggregation."""
    row = lines_df.agg(
        F.count(F.lit(1)).alias("lines"),
        F.sum(F.when(F.col("store_sk") == UNKNOWN_SK, 1).otherwise(0)).alias("unknown_store"),
        F.sum(F.when(F.col("product_sk") == UNKNOWN_SK, 1).otherwise(0)).alias("unknown_product"),
        F.sum(F.when(F.col("loyalty_id").isNotNull() & (F.col("customer_sk") == UNKNOWN_SK), 1)
              .otherwise(0)).alias("unknown_member"),
        F.sum(F.when(F.col("promo_sk") == UNKNOWN_SK, 1).otherwise(0)).alias("unknown_promo"),
        F.sum(F.when(F.col("fx_rate_to_usd").isNull(), 1).otherwise(0)).alias("missing_fx"),
        F.sum(F.when(F.col("unit_cost").isNull(), 1).otherwise(0)).alias("missing_cost"),
        F.sum(F.when(F.col("is_late_arrival"), 1).otherwise(0)).alias("late_lines"),
        F.sum(F.when(F.col("is_return"), 1).otherwise(0)).alias("return_lines"),
        F.sum(F.when((F.col("txn_type") == "SALE") & F.col("is_return") & (F.col("channel") != "STORE"), 1)
              .otherwise(0)).alias("negative_web_lines"),
    ).collect()[0]
    return dict((key, int(row[key] or 0)) for key in row.asDict())


def pct(part, whole):
    return round(100.0 * part / whole, 4) if whole else 0.0


#: keyed price above this multiple of the list price is reported as a price override
PRICE_OVERRIDE_FACTOR = Decimal("3")
#: absolute line quantity above which a line is reported (barcode reader "quantity key" slips)
QTY_OUTLIER_LIMIT = 500


def flag_price_exceptions(lines_df, products_df, override_factor=PRICE_OVERRIDE_FACTOR,
                          qty_limit=QTY_OUTLIER_LIMIT):
    """Lines a store auditor should look at, with an ``exception_cd``.

    * ``ZERO_PRICE``      unit price 0 on a SALE line without promotion (keyed giveaways)
    * ``PRICE_OVERRIDE``  unit price above ``override_factor`` x list price of the version
    * ``QTY_OUTLIER``     ``abs(qty) > qty_limit``
    * ``DISCOUNT_GT_GROSS`` line discount larger than the gross amount (negative net sale)

    The facts keep these lines unchanged - finance wants the till truth; the exceptions only
    feed the metrics and the weekly store audit extract.
    """
    list_prices = products_df.select(F.col("product_sk").alias("_lp_sk"),
                                     F.col("list_price").cast(MONEY).alias("_list_price")).dropDuplicates(["_lp_sk"])
    joined = lines_df.join(F.broadcast(list_prices), F.col("product_sk") == F.col("_lp_sk"), "left")
    factor = F.lit(str(override_factor)).cast("decimal(9,4)")
    exception = (F.when((F.col("unit_price") == 0) & ~F.col("is_return") & F.col("promo_id").isNull(),
                        F.lit("ZERO_PRICE"))
                 .when(F.col("_list_price").isNotNull() & (F.col("unit_price") > F.col("_list_price") * factor),
                       F.lit("PRICE_OVERRIDE"))
                 .when(F.abs(F.col("qty")) > int(qty_limit), F.lit("QTY_OUTLIER"))
                 .when(~F.col("is_return") & (_nz(F.col("line_discount_amt")) > F.col("gross_amt")),
                       F.lit("DISCOUNT_GT_GROSS")))
    flagged = joined.withColumn("exception_cd", exception).where(F.col("exception_cd").isNotNull())
    return flagged.select("sales_line_id", "txn_id", "store_id", "sku_id", "qty", "unit_price", "_list_price",
                          "line_discount_amt", "exception_cd").withColumnRenamed("_list_price", "list_price")


def promo_window_violations(lines_df, promotions_df):
    """Lines with a promo id used outside the promotion's start/end dates or channels.

    Registers occasionally keep a promotion table one day too long after a failed price
    push (RDE-2177); the discount is real money, so the line stays, but merchandising gets
    the list.  ``promotions_df`` needs promo_id, start_date, end_date, channels.
    """
    promos = promotions_df.select(F.col("promo_id").alias("_pv_promo_id"), F.col("start_date").alias("_pv_start"),
                                  F.col("end_date").alias("_pv_end"), F.col("channels").alias("_pv_channels"))
    joined = lines_df.where(F.col("promo_id").isNotNull()).join(
        F.broadcast(promos), F.col("promo_id") == F.col("_pv_promo_id"), "inner")
    sale_date = F.to_date(F.col("sale_ts"))
    reason = (F.when(sale_date < F.col("_pv_start"), F.lit("BEFORE_START"))
              .when(sale_date > F.col("_pv_end"), F.lit("AFTER_END"))
              .when(F.col("_pv_channels").isNotNull() & (F.size(F.col("_pv_channels")) > 0) &
                    ~F.expr("array_contains(_pv_channels, channel)"), F.lit("CHANNEL_NOT_ELIGIBLE")))
    return (joined.withColumn("violation_cd", reason)
            .where(F.col("violation_cd").isNotNull())
            .select("sales_line_id", "promo_id", "channel", "store_id", "sale_ts", "violation_cd"))


def partition_summary(txn_fact_df):
    """Per sale_dt and channel: receipts, units and net USD - logged and kept in the audit metrics."""
    rows = (txn_fact_df.groupBy("sale_dt", "channel")
            .agg(F.count(F.lit(1)).alias("txns"), F.sum("unit_count").alias("units"),
                 F.sum("net_amt_usd").alias("net_usd"))
            .orderBy("sale_dt", "channel")
            .collect())
    summary = collections.OrderedDict()
    for row in rows:
        summary.setdefault(row["sale_dt"], collections.OrderedDict())[row["channel"]] = {
            "txns": int(row["txns"] or 0), "units": int(row["units"] or 0),
            "net_usd": float(row["net_usd"] or 0)}
    return summary


# ---------------------------------------------------------------------------------------------
# the job
# ---------------------------------------------------------------------------------------------
FactSalesSettings = collections.namedtuple(
    "FactSalesSettings",
    "tax_rates late_window_days late_scan_days max_recon_mismatch_pct max_unknown_product_pct "
    "recon_tolerance excluded_order_statuses late_arrivals_enabled reconcile")


class FactSalesBuildJob(SparkJob):
    """Build fact_sales_line and fact_sales_txn for the run date and late arriving partitions."""

    job_name = "build_fact_sales"
    pipeline = "daily_sales"
    input_tables = (
        Tables.STG_POS_TRANSACTIONS,
        Tables.STG_POS_LINE_ITEMS,
        Tables.STG_ECOM_ORDERS,
        Tables.DIM_STORE,
        Tables.DIM_PRODUCT,
        Tables.DIM_CUSTOMER,
        Tables.DIM_PROMOTION,
        Tables.DIM_DATE,
        Tables.STG_FX_RATES,
    )
    output_tables = (Tables.FACT_SALES_LINE, Tables.FACT_SALES_TXN)
    output_paths = ("hdfs:/data/synthmart/control/watermarks/build_fact_sales.json",)
    spark_profile = "large"

    def __init__(self, spark, config, run_date, dry_run=False, params=None):
        super(FactSalesBuildJob, self).__init__(spark, config, run_date, dry_run=dry_run, params=params)
        self.settings = self._load_settings()
        self._load_manager = None
        self._late_handler = None
        self.load_window = None

    # ------------------------------------------------------------------------------------
    # configuration
    # ------------------------------------------------------------------------------------
    def _load_settings(self):
        rates = self.config.get("business.tax_rates") or DEFAULT_TAX_RATES
        try:
            tax_rates = collections.OrderedDict((str(k).upper(), Decimal(str(v))) for k, v in rates.items())
        except (AttributeError, ArithmeticError, ValueError) as exc:
            raise ConfigError("business.tax_rates must map region/tax code to a rate: %s" % exc,
                              key="business.tax_rates")
        window = self.param("late_window_days",
                            self.config.get_int("business.late_arrival_window_days", DEFAULT_LATE_WINDOW_DAYS),
                            cast=int)
        if window < 0:
            raise ConfigError("late_window_days must be >= 0, got %s" % window, key="late_window_days")
        excluded = self.param("excluded_order_statuses", None, cast=list) or list(EXCLUDED_ORDER_STATUSES)
        return FactSalesSettings(
            tax_rates=tax_rates,
            late_window_days=window,
            late_scan_days=max(LATE_SCAN_DAYS, window),
            max_recon_mismatch_pct=self.param("max_recon_mismatch_pct", DEFAULT_MAX_RECON_MISMATCH_PCT, cast=float),
            max_unknown_product_pct=self.param("max_unknown_product_pct", DEFAULT_MAX_UNKNOWN_PRODUCT_PCT,
                                               cast=float),
            recon_tolerance=Decimal(str(self.param("recon_tolerance", DEFAULT_RECON_TOLERANCE))),
            excluded_order_statuses=tuple(s.upper() for s in excluded),
            late_arrivals_enabled=self.param("late_arrivals", True, cast=bool),
            reconcile=not self.param("skip_reconciliation", False, cast=bool),
        )

    @property
    def mode(self):
        mode = str(self.param("mode", "daily")).lower()
        if mode not in ("daily", "range"):
            raise ConfigError("mode must be daily or range, got %r" % mode, key="mode")
        return mode

    def load_manager(self):
        """IncrementalLoadManager for the watermark (created lazily; it talks to HDFS)."""
        if self._load_manager is None:
            from store_analytics.engineering.incremental_load_manager import IncrementalLoadManager
            self._load_manager = IncrementalLoadManager(self.config)
        return self._load_manager

    def late_handler(self):
        if self._late_handler is None:
            from store_analytics.engineering.late_arriving_handler import LateArrivingHandler
            self._late_handler = LateArrivingHandler(self.spark, self.config)
        return self._late_handler

    def pre_checks(self):
        super(FactSalesBuildJob, self).pre_checks()
        if self.mode == "range":
            start, end = self._range_bounds()
            if (end - start).days > 92:
                raise ConfigError("range mode rebuilds at most one quarter per run (%s..%s); use "
                                  "run_heavy_backfill.py for longer replays" % (start, end), key="end_date")
        if self.mode == "daily" and self.param("require_pos_partition", True, cast=bool):
            # an empty POS partition means the ingest failed upstream, not a quiet day: 1,200 stores
            # never all close on the same day (Christmas Day included, the 24h stores stay open)
            self.assert_partition_has_data(Tables.STG_POS_TRANSACTIONS, "business_dt", self.run_date_str)

    def _range_bounds(self):
        start = self.param("start_date", None, cast=datetime.date)
        end = self.param("end_date", None, cast=datetime.date) or self.run_date
        if start is None:
            raise ConfigError("mode=range needs --start-date (or --param start_date=YYYY-MM-DD)", key="start_date")
        if start > end:
            raise ConfigError("start_date %s is after end_date %s" % (start, end), key="start_date")
        return start, end

    # ------------------------------------------------------------------------------------
    # which partitions to build
    # ------------------------------------------------------------------------------------
    def resolve_target_dates(self):
        """Business dates (YYYY-MM-DD strings, sorted) built by this run."""
        if self.mode == "range":
            start, end = self._range_bounds()
            dates = [format_date(d) for d in date_range(start, end)]
            self.add_metric("mode", "range")
            return dates
        dates = {self.run_date_str}
        for extra in self.param("extra_dates", None, cast=list) or []:
            dates.add(format_date(parse_date(extra)))
        if self.settings.late_arrivals_enabled:
            dates.update(self.detect_late_partitions())
        else:
            self.logger.warning("Late arrival detection disabled for this run (late_arrivals=false)")
        self.add_metric("mode", "daily")
        return sorted(dates)

    def _ingest_window(self):
        manager = self.load_manager()
        window = manager.compute_load_window(self.job_name, self.run_date, lookback_days=0,
                                             max_days=self.settings.late_scan_days)
        self.load_window = window
        start, end = format_date(window.start_date), format_date(window.end_date)
        self.add_metric("load_window", "%s..%s" % (start, end))
        return start, end

    def late_candidates(self, ingest_start, ingest_end):
        """Stage rows ingested in the load window for business dates before the run date."""
        oldest = format_date(add_days(self.run_date, -self.settings.late_scan_days))
        previous = format_date(add_days(self.run_date, -1))
        pos = self.read_table(
            Tables.STG_POS_TRANSACTIONS,
            "business_dt BETWEEN '%s' AND '%s' AND ingest_dt BETWEEN '%s' AND '%s'"
            % (oldest, previous, ingest_start, ingest_end),
            columns=["txn_id", "txn_type", "ingest_dt", "business_dt"])
        pos = pos.where(F.upper(F.col("txn_type")).isin(*SALES_TXN_TYPES)).select("txn_id", "ingest_dt", "business_dt")
        web = self.read_table(
            Tables.STG_ECOM_ORDERS,
            "order_dt BETWEEN '%s' AND '%s' AND ingest_dt BETWEEN '%s' AND '%s'"
            % (oldest, previous, ingest_start, ingest_end),
            columns=["order_id", "ingest_dt", "order_dt"])
        web = web.select(F.col("order_id").alias("txn_id"), "ingest_dt", F.col("order_dt").alias("business_dt"))
        return pos.unionByName(web)

    def detect_late_partitions(self):
        """Partitions inside the late-arrival window that received rows in this load window."""
        ingest_start, ingest_end = self._ingest_window()
        candidates = self.persist(self.late_candidates(ingest_start, ingest_end))
        handler = self.late_handler()
        window_days = self.settings.late_window_days
        summary = handler.summarize(candidates, "business_dt", self.run_date, window_days=window_days)
        for name, value in handler.summary_metrics(summary).items():
            self.add_metric(name, value)
        affected = handler.late_partitions(candidates, "business_dt", self.run_date, window_days=window_days)
        affected = sorted(set(format_date(parse_date(p)) for p in (affected or [])))
        if summary.beyond_window:
            window_start = format_date(handler.window_start(self.run_date, window_days))
            too_old = sorted(d for d in summary.late_dates if d < window_start)
            self.logger.warning("%d late record(s) are older than the %d day window (business dates %s); "
                                "they are NOT loaded - replay with --param mode=range", summary.beyond_window,
                                window_days, ", ".join(too_old[:10]) or "?")
            self.add_metric("late_beyond_window_oldest", too_old[0] if too_old else None)
        handler.record_audit(self.job_name, summary)
        self.add_metric("late_partitions", ",".join(affected) or "-")
        if affected:
            self.logger.info("Rebuilding %d late partition(s): %s", len(affected), ", ".join(affected))
        return affected

    # ------------------------------------------------------------------------------------
    # inputs
    # ------------------------------------------------------------------------------------
    def read_inputs(self, dates):
        dates = list(dates)
        first, last = dates[0], dates[-1]
        inputs = collections.OrderedDict()
        inputs["pos_txn"] = self.read_table(Tables.STG_POS_TRANSACTIONS, {"business_dt": dates})
        inputs["pos_lines"] = self.read_table(Tables.STG_POS_LINE_ITEMS, {"business_dt": dates})
        inputs["orders"] = self.read_table(Tables.STG_ECOM_ORDERS, {"order_dt": dates})
        inputs["stores"] = self.read_table(Tables.DIM_STORE)
        inputs["products"] = self.read_table(Tables.DIM_PRODUCT)
        inputs["customers"] = self.read_table(
            Tables.DIM_CUSTOMER,
            columns=["customer_sk", "loyalty_id", "effective_start_ts", "effective_end_ts", "is_current",
                     "is_deleted"])
        inputs["promotions"] = self.read_table(Tables.DIM_PROMOTION,
                                               columns=["promo_sk", "promo_id", "start_date", "end_date", "channels"])
        inputs["dates"] = self.read_table(
            Tables.DIM_DATE, "calendar_date BETWEEN '%s' AND '%s'" % (first, last), columns=["date_sk", "calendar_date"])
        inputs["fx"] = load_fx_rates(self.read_table, first, last, to_currency=BASE_CURRENCY,
                                     lookback_days=self.config.get_int("fx.lookback_days", 7))
        return inputs

    # ------------------------------------------------------------------------------------
    # build
    # ------------------------------------------------------------------------------------
    def build_lines(self, inputs):
        """Enriched line frame (fact columns + helper columns used for the header and checks)."""
        pos_lines = build_pos_lines(inputs["pos_txn"], inputs["pos_lines"])
        ecom_lines = build_ecom_lines(inputs["orders"], excluded_statuses=self.settings.excluded_order_statuses)
        lines = unify_channels(pos_lines, ecom_lines)
        lines = attach_dimension_keys(lines, inputs["stores"], inputs["products"], inputs["customers"],
                                      inputs["promotions"])
        lines = resolve_tax_codes(lines)
        lines = derive_tax_regions(lines)
        lines = allocate_transaction_discounts(lines)
        lines = compute_line_tax(lines, self.settings.tax_rates)
        lines = apply_fx_conversion(lines, inputs["fx"])
        lines = compute_margins(lines)
        return lines.withColumn("sale_dt", F.col("business_dt"))

    def check_orphans(self, inputs):
        orphans = find_orphan_lines(inputs["pos_txn"], inputs["pos_lines"]).count()
        self.add_metric("orphan_pos_lines", orphans)
        if orphans:
            self.logger.warning("%d POS line(s) have no header in stg_pos_transactions and are skipped", orphans)
        return orphans

    def check_calendar(self, dates_df, dates):
        known = set(str(r["calendar_date"])[:10] for r in dates_df.select("calendar_date").collect())
        missing = [d for d in dates if d not in known]
        if missing:
            raise ConfigError("dim_date does not cover %s - run core.dim_date (extend the calendar) first"
                              % ", ".join(missing), key="dim_date")

    def validate_lines(self, lines):
        counts = line_quality_counts(lines)
        for key, value in counts.items():
            self.add_metric("lines_%s" % key if key != "lines" else "fact_lines", value)
        total = counts["lines"]
        if counts["unknown_store"]:
            raise DataQualityError("%d line(s) reference stores missing in dim_store - run core.dim_store"
                                   % counts["unknown_store"], rule_id="FSL_STORE_SK",
                                   details={"unknown_store": counts["unknown_store"]})
        if counts["missing_fx"]:
            raise DataQualityError("%d line(s) have no FX rate for their business date (stg_fx_rates gap; "
                                   "run sql/staging/stg_fx_rates_backfill.hql)" % counts["missing_fx"],
                                   rule_id="FSL_FX_RATE", details={"missing_fx": counts["missing_fx"]})
        unknown_product_pct = pct(counts["unknown_product"], total)
        self.add_metric("unknown_product_pct", unknown_product_pct)
        if unknown_product_pct > self.settings.max_unknown_product_pct:
            raise DataQualityError("%.4f%% of the lines have no product key (limit %.4f%%) - catalog feed late?"
                                   % (unknown_product_pct, self.settings.max_unknown_product_pct),
                                   rule_id="FSL_PRODUCT_SK", details=counts)
        if counts["unknown_member"]:
            self.logger.warning("%d line(s) carry a loyalty id unknown to dim_customer (member enrolled after the "
                                "CDC cut-off); stored with customer_sk %d", counts["unknown_member"], UNKNOWN_SK)
        if counts["negative_web_lines"]:
            self.logger.warning("%d web/app line(s) with negative quantity in SALE orders",
                                counts["negative_web_lines"])
        duplicates = duplicate_line_ids(lines).count()
        if duplicates:
            raise DataQualityError("%d sales_line_id value(s) are not unique" % duplicates, rule_id="FSL_UNIQUE",
                                   details={"duplicate_ids": duplicates})
        return counts

    def reconcile(self, txn_fact, pos_txn):
        if not self.settings.reconcile:
            self.logger.warning("POS reconciliation skipped (skip_reconciliation=true)")
            return 0
        headers = pos_txn.where(F.upper(F.col("txn_type")).isin(*SALES_TXN_TYPES))
        mismatches = self.persist(reconcile_with_pos_totals(txn_fact, headers, self.settings.recon_tolerance))
        mismatch_count = mismatches.count()
        store_receipts = txn_fact.where(F.col("channel") == "STORE").count()
        mismatch_pct = pct(mismatch_count, store_receipts)
        self.add_metric("recon_receipts", store_receipts)
        self.add_metric("recon_mismatches", mismatch_count)
        self.add_metric("recon_mismatch_pct", mismatch_pct)
        if mismatch_count:
            sample = [r["txn_id"] for r in mismatches.select("txn_id").limit(10).collect()]
            self.logger.warning("%d receipt(s) (%.4f%%) differ from the POS totals, e.g. %s", mismatch_count,
                                mismatch_pct, ", ".join(sample))
        if mismatch_pct > self.settings.max_recon_mismatch_pct:
            raise DataQualityError("%.4f%% of the receipts do not reconcile with the POS totals (limit %.4f%%)"
                                   % (mismatch_pct, self.settings.max_recon_mismatch_pct),
                                   rule_id="FST_POS_RECON", details={"mismatches": mismatch_count})
        return mismatch_count

    def report_exceptions(self, lines, inputs):
        """Store-audit and merchandising exceptions; never blocking (see the helper docstrings)."""
        exceptions = flag_price_exceptions(lines, inputs["products"])
        by_code = dict((row["exception_cd"], int(row["count"]))
                       for row in exceptions.groupBy("exception_cd").count().collect())
        for code in ("ZERO_PRICE", "PRICE_OVERRIDE", "QTY_OUTLIER", "DISCOUNT_GT_GROSS"):
            self.add_metric("exceptions_%s" % code.lower(), by_code.get(code, 0))
        if by_code:
            self.logger.info("Line exceptions for the store audit: %s", by_code)
        violations = promo_window_violations(lines, inputs["promotions"])
        violation_counts = dict((row["violation_cd"], int(row["count"]))
                                for row in violations.groupBy("violation_cd").count().collect())
        self.add_metric("promo_window_violations", sum(violation_counts.values()))
        if violation_counts:
            sample = [r["promo_id"] for r in violations.select("promo_id").distinct().limit(5).collect()]
            self.logger.warning("Promotion ids used outside their window/channel: %s (promos %s)",
                                violation_counts, ", ".join(sample))
        return by_code, violation_counts

    def _output(self, df, rows, est_row_bytes):
        """Coalesce so the daily partitions do not end up as hundreds of tiny parquet files."""
        target_mb = self.config.get_int("spark.output_target_file_mb", 256)
        return coalesce_by_estimated_size(df, target_mb=target_mb, est_row_bytes=est_row_bytes, row_count=rows)

    def advance_watermark(self):
        if self.dry_run or self.mode != "daily" or self.load_window is None:
            return None
        if self.load_window.start_date > self.load_window.end_date:
            # rerun of a day already covered by the watermark: nothing new was loaded
            self.logger.info("Load window empty; watermark of %s left unchanged", self.job_name)
            return None
        value = format_date(self.load_window.end_date)
        self.load_manager().set_watermark(self.job_name, value, run_id=self.run_id)
        self.add_metric("watermark", value)
        return value

    def build_partitions(self, dates):
        """Build and write the sale_dt partitions ``dates``; returns (txns, net_usd, mismatches, lines)."""
        inputs = self.read_inputs(dates)
        self.check_calendar(inputs["dates"], dates)
        self.check_orphans(inputs)

        lines = self.persist(self.build_lines(inputs))
        counts = self.validate_lines(lines)
        if counts["lines"] == 0:
            self.logger.warning("No SALE/RETURN receipts or orders for %s", ", ".join(dates))
            return 0, 0.0, 0, 0
        self.report_exceptions(lines, inputs)

        txn_fact = self.persist(build_txn_header(lines))
        mismatches = self.reconcile(txn_fact, inputs["pos_txn"])
        summary = partition_summary(txn_fact)
        txn_count = 0
        net_usd = 0.0
        for sale_dt, channels in summary.items():
            for channel, values in channels.items():
                txn_count += values["txns"]
                net_usd += values["net_usd"]
                self.add_metric("txns.%s.%s" % (sale_dt, channel), values["txns"])
            self.logger.info("sale_dt=%s %s", sale_dt, ", ".join(
                "%s: %d txns / %.2f USD" % (c, v["txns"], v["net_usd"]) for c, v in channels.items()))

        self.write_table(self._output(finalize_line_columns(lines), counts["lines"], 160),
                         Tables.FACT_SALES_LINE, partition_cols=["sale_dt"])
        self.write_table(self._output(txn_fact, txn_count, 140), Tables.FACT_SALES_TXN, partition_cols=["sale_dt"])
        # chunks of a range rebuild must not pile up in executor memory
        self._release_persisted()
        return txn_count, net_usd, mismatches, counts["lines"]

    def chunks(self, dates):
        """Daily mode builds everything in one pass; range mode in ``range_chunk_days`` slices."""
        if self.mode != "range":
            return [dates]
        size = max(1, self.param("range_chunk_days", 7, cast=int))
        return [dates[i:i + size] for i in range(0, len(dates), size)]

    def execute(self):
        dates = self.resolve_target_dates()
        self.add_metric("partitions_built", len(dates))
        self.logger.info("Building sale_dt partition(s) %s", ", ".join(dates))
        txn_count, net_usd, mismatches, line_count = 0, 0.0, 0, 0
        chunks = self.chunks(dates)
        for index, chunk in enumerate(chunks, start=1):
            if len(chunks) > 1:
                self.logger.info("Chunk %d/%d: %s..%s", index, len(chunks), chunk[0], chunk[-1])
            txns, net, mismatch, lines = self.build_partitions(chunk)
            txn_count += txns
            net_usd += net
            mismatches += mismatch
            line_count += lines
        if line_count == 0:
            return self.skip("no SALE/RETURN receipts or orders for %s" % ", ".join(dates))
        self.advance_watermark()

        self.add_metric("fact_txns", txn_count)
        self.add_metric("net_amt_usd", round(net_usd, 2))
        result = collections.OrderedDict([("sale_dates", ",".join(dates)), ("chunks", len(chunks))])
        if mismatches:
            result["status"] = STATUS_PARTIAL
            result["partial_reason"] = "%d receipt(s) differ from the POS totals within tolerance" % mismatches
        return result


if __name__ == "__main__":  # pragma: no cover - spark-submit entry point
    import sys
    sys.exit(FactSalesBuildJob.main())
