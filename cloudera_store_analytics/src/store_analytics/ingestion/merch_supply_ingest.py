"""
Merchandising and supply-chain feeds that share one ingest pattern (delimited, header row,
no control file, ``move`` publishing):

``PriceHistoryIngestJob``  PRICE_CHANGES_yyyymmdd.csv  -> synth_raw.price_history_raw
    Price changes from the pricing engine.  ``store_id = ALL`` is a chain-wide price that
    store-level rows override; ``effective_end_date = 9999-12-31`` means open ended.
``ShipmentsIngestJob``     SHIPMENTS_yyyymmdd.csv      -> synth_raw.shipments_raw
    DC -> store shipment lines from the WMS; one row per shipment and SKU.
``ReturnsIngestJob``       RETURNS_yyyymmdd.dat        -> synth_raw.returns_raw
    Store and online returns from StoreLine (the online returns desk uses StoreLine too).

The three jobs were one script (``merch_supply_load.py``) until 2021; the shared helpers
below are what survived the split.
"""
import collections
import logging

from store_analytics.common.constants import (
    CARRIERS,
    CHANNELS,
    CHAIN_WIDE_STORE_ID,
    DISTRIBUTION_CENTERS,
    HIGH_DATE,
    PRICE_TYPES,
    RETURN_CONDITION_CODES,
    RETURN_REASON_CODES,
    SHIPMENT_STATUSES,
)
from store_analytics.common.table_registry import Tables
from store_analytics.ingestion.base_ingest import (
    BaseFileIngestJob,
    invalid_date,
    invalid_flag,
    invalid_int,
    invalid_number,
    invalid_pattern,
    invalid_timestamp,
    is_blank,
    not_in,
)

LOG = logging.getLogger(__name__)

SKU_REGEX = r"SKU\d{7}"
STORE_ID_REGEX = r"S\d{4}"
PRICE_STORE_REGEX = r"S\d{4}|" + CHAIN_WIDE_STORE_ID
SUPPLIER_REGEX = r"SUP\d{5}"
SHIPMENT_REGEX = r"SHP\d{9}"
PO_REGEX = r"PO\d{8}"
RETURN_REGEX = r"RTN\d{9}"
TXN_ID_REGEX = r"TS\d{4}\d{8}\d{5}"
ORDER_ID_REGEX = r"W\d{10}"
#: received quantities may exceed shipped by this factor (case-pack rounding at the store)
MAX_OVER_RECEIPT_RATIO = 1.10
DEFAULT_HIGH_VALUE_REFUND = 250.0
#: price change reasons the pricing engine sends (others are logged, not rejected)
KNOWN_PRICE_REASONS = ("ANNUAL_PRICE_REVIEW", "COST_INCREASE", "COMPETITOR_MATCH", "MARKDOWN_CADENCE",
                       "SEASONAL_MARKDOWN", "CLEARANCE", "CLEARANCE_EXIT", "PROMO_END", "MANUAL")


def date_range_valid(start, end):
    """Pure-python check of an effective date range (ISO strings; open end = 9999-12-31)."""
    if not start:
        return False
    return (end or HIGH_DATE) >= start


def over_received(shipped, received, ratio=MAX_OVER_RECEIPT_RATIO):
    try:
        return received is not None and float(received) > float(shipped) * ratio
    except (TypeError, ValueError):
        return False


class PriceHistoryIngestJob(BaseFileIngestJob):
    """Ingest pricing-engine price changes into synth_raw.price_history_raw."""

    job_name = "ingest_price_history"
    pipeline = "promo_pricing"
    feed_name = "price_history"
    input_tables = ()
    output_tables = (Tables.RAW_PRICE_HISTORY,)
    input_sources = ("hdfs:/data/synthmart/landing/price_history",)
    output_paths = ("hdfs:/data/synthmart/raw/price_history",
                    "hdfs:/data/synthmart/archive/price_history",
                    "hdfs:/data/synthmart/reject/price_history")
    spark_profile = "small"

    def feed_rules(self, frame, batch):
        from pyspark.sql import functions as F
        start = F.to_date("effective_start_date")
        end = F.to_date(F.coalesce(F.col("effective_end_date"), F.lit(HIGH_DATE)))
        return [
            ("INVALID_SKU_ID", invalid_pattern("sku_id", SKU_REGEX)),
            ("INVALID_STORE_ID", invalid_pattern("store_id", PRICE_STORE_REGEX)),
            ("INVALID_PRICE_TYPE", not_in("price_type", PRICE_TYPES)),
            ("INVALID_PRICE", invalid_number("price", allow_negative=False) | (F.col("price").cast("double") == 0)),
            ("INVALID_START_DATE", invalid_date("effective_start_date")),
            ("INVALID_END_DATE", invalid_date("effective_end_date", optional=True)),
            ("INVALID_DATE_RANGE", F.coalesce(end < start, F.lit(False))),
            ("INVALID_CHANGE_TS", invalid_timestamp("change_ts", optional=True)),
        ]

    def post_read_checks(self, valid, stats, batch):
        from pyspark.sql import functions as F
        summary = valid.agg(
            F.sum(F.when(F.col("store_id") == CHAIN_WIDE_STORE_ID, 1).otherwise(0)).alias("chain_wide"),
            F.sum(F.when(F.col("price_type") == "MARKDOWN", 1).otherwise(0)).alias("markdowns"),
            F.sum(F.when(F.col("price_type") == "CLEARANCE", 1).otherwise(0)).alias("clearance"),
            F.sum(F.when(F.col("effective_end_date") == HIGH_DATE, 1).otherwise(0)).alias("open_ended"),
            F.sum(F.when(~F.coalesce(F.col("change_reason").isin(list(KNOWN_PRICE_REASONS)), F.lit(False)), 1)
                  .otherwise(0)).alias("unknown_reason"),
            F.countDistinct("sku_id").alias("skus"),
        ).collect()[0]
        # two open-ended prices of the same type for one SKU/store in one delivery overlap for sure
        overlaps = (valid.where(F.col("effective_end_date") == HIGH_DATE)
                    .groupBy("sku_id", "store_id", "price_type").count().where(F.col("count") > 1).count())
        metrics = collections.OrderedDict([
            ("price_change_skus", int(summary["skus"] or 0)),
            ("chain_wide_changes", int(summary["chain_wide"] or 0)),
            ("markdown_changes", int(summary["markdowns"] or 0)),
            ("clearance_changes", int(summary["clearance"] or 0)),
            ("open_ended_changes", int(summary["open_ended"] or 0)),
            ("unknown_change_reasons", int(summary["unknown_reason"] or 0)),
            ("overlapping_open_prices", overlaps),
        ])
        if overlaps:
            self.warn_partial(stats, "%d SKU/store/price type combination(s) with two open-ended prices" % overlaps)
        return metrics


class ShipmentsIngestJob(BaseFileIngestJob):
    """Ingest WMS shipment lines into synth_raw.shipments_raw."""

    job_name = "ingest_shipments"
    pipeline = "inventory_replenishment"
    feed_name = "shipments"
    input_tables = ()
    output_tables = (Tables.RAW_SHIPMENTS,)
    input_sources = ("hdfs:/data/synthmart/landing/shipments",)
    output_paths = ("hdfs:/data/synthmart/raw/shipments",
                    "hdfs:/data/synthmart/archive/shipments",
                    "hdfs:/data/synthmart/reject/shipments")
    spark_profile = "small"

    def feed_rules(self, frame, batch):
        from pyspark.sql import functions as F
        status = F.col("shipment_status")
        shipped = F.col("shipped_qty").cast("double")
        received = F.col("received_qty").cast("double")
        return [
            ("INVALID_SHIPMENT_ID", invalid_pattern("shipment_id", SHIPMENT_REGEX)),
            ("INVALID_PO_NUMBER", invalid_pattern("po_number", PO_REGEX)),
            ("INVALID_SUPPLIER", invalid_pattern("supplier_id", SUPPLIER_REGEX, optional=True)),
            ("INVALID_ORIGIN_DC", not_in("origin_dc_id", DISTRIBUTION_CENTERS)),
            ("INVALID_DEST_STORE", invalid_pattern("dest_store_id", STORE_ID_REGEX)),
            ("INVALID_SKU_ID", invalid_pattern("sku_id", SKU_REGEX)),
            ("INVALID_SHIPPED_QTY", invalid_int("shipped_qty", allow_negative=False)),
            ("INVALID_RECEIVED_QTY", invalid_int("received_qty", optional=True, allow_negative=False)),
            ("INVALID_SHIP_TS", invalid_timestamp("ship_ts")),
            ("INVALID_EXPECTED_ARRIVAL", invalid_date("expected_arrival_date", optional=True)),
            ("INVALID_RECEIVED_TS", invalid_timestamp("received_ts", optional=True)),
            ("RECEIVED_BEFORE_SHIP", F.coalesce(F.to_timestamp("received_ts") < F.to_timestamp("ship_ts"),
                                                F.lit(False))),
            ("INVALID_CARRIER", not_in("carrier_cd", CARRIERS, optional=True)),
            ("INVALID_STATUS", not_in("shipment_status", SHIPMENT_STATUSES)),
            ("RECEIVED_WITHOUT_RECEIPT", status.isin("RECEIVED", "PARTIAL") &
             (is_blank("received_ts") | is_blank("received_qty"))),
            ("OVER_RECEIVED", F.coalesce(received > shipped * MAX_OVER_RECEIPT_RATIO, F.lit(False))),
        ]

    def post_read_checks(self, valid, stats, batch):
        from pyspark.sql import functions as F
        late = F.to_date("received_ts") > F.to_date("expected_arrival_date")
        overdue = (F.col("shipment_status") == "IN_TRANSIT") & \
                  (F.to_date("expected_arrival_date") < F.lit(self.ingest_date.strftime("%Y-%m-%d")).cast("date"))
        by_status = dict((r["shipment_status"], int(r["count"]))
                         for r in valid.groupBy("shipment_status").count().collect())
        summary = valid.agg(
            F.countDistinct("shipment_id").alias("shipments"),
            F.countDistinct("po_number").alias("pos"),
            F.sum(F.when(late, 1).otherwise(0)).alias("late"),
            F.sum(F.when(overdue, 1).otherwise(0)).alias("overdue"),
            F.sum(F.when(F.col("received_qty").cast("int") < F.col("shipped_qty").cast("int"), 1).otherwise(0))
            .alias("short"),
            F.sum(F.col("shipped_qty").cast("bigint")).alias("units"),
        ).collect()[0]
        metrics = collections.OrderedDict([
            ("shipments", int(summary["shipments"] or 0)),
            ("purchase_orders", int(summary["pos"] or 0)),
            ("units_shipped", int(summary["units"] or 0)),
            ("late_receipts", int(summary["late"] or 0)),
            ("overdue_in_transit", int(summary["overdue"] or 0)),
            ("short_receipts", int(summary["short"] or 0)),
        ])
        for status in SHIPMENT_STATUSES:
            metrics["status_%s" % status.lower()] = by_status.get(status, 0)
        return metrics


class ReturnsIngestJob(BaseFileIngestJob):
    """Ingest store and online returns into synth_raw.returns_raw."""

    job_name = "ingest_returns"
    pipeline = "daily_sales"
    feed_name = "returns"
    input_tables = ()
    output_tables = (Tables.RAW_RETURNS,)
    input_sources = ("hdfs:/data/synthmart/landing/returns",)
    output_paths = ("hdfs:/data/synthmart/raw/returns",
                    "hdfs:/data/synthmart/archive/returns",
                    "hdfs:/data/synthmart/reject/returns")
    spark_profile = "small"

    def feed_rules(self, frame, batch):
        from pyspark.sql import functions as F
        no_reference = is_blank("original_txn_id") & is_blank("original_order_id") & \
            (F.coalesce(F.col("return_reason_cd"), F.lit("")) != "NO_RECEIPT")
        online_without_order = F.col("channel").isin("WEB", "APP") & is_blank("original_order_id") & \
            (F.coalesce(F.col("return_reason_cd"), F.lit("")) != "NO_RECEIPT")
        return [
            ("INVALID_RETURN_ID", invalid_pattern("return_id", RETURN_REGEX)),
            ("INVALID_ORIGINAL_TXN", invalid_pattern("original_txn_id", TXN_ID_REGEX, optional=True)),
            ("INVALID_ORIGINAL_ORDER", invalid_pattern("original_order_id", ORDER_ID_REGEX, optional=True)),
            ("NO_ORIGINAL_REFERENCE", no_reference),
            ("ONLINE_RETURN_WITHOUT_ORDER", online_without_order),
            ("INVALID_STORE_ID", invalid_pattern("store_id", STORE_ID_REGEX)),
            ("INVALID_SKU_ID", invalid_pattern("sku_id", SKU_REGEX)),
            ("INVALID_RETURN_QTY", invalid_int("return_qty", allow_negative=False) |
             (F.col("return_qty").cast("int") == 0)),
            ("INVALID_REFUND_AMT", invalid_number("refund_amt", allow_negative=False)),
            ("INVALID_REASON", not_in("return_reason_cd", RETURN_REASON_CODES)),
            ("INVALID_RETURN_TS", invalid_timestamp("return_ts")),
            ("INVALID_CHANNEL", not_in("channel", CHANNELS)),
            ("INVALID_CONDITION", not_in("condition_cd", RETURN_CONDITION_CODES, optional=True)),
            ("INVALID_RESTOCK_FLAG", invalid_flag("restock_flag")),
            ("DAMAGED_RESTOCKED", (F.col("condition_cd") == "DAMAGED") & (F.col("restock_flag") == "Y")),
        ]

    def post_read_checks(self, valid, stats, batch):
        from pyspark.sql import functions as F
        threshold = float(self.feed_spec.get("high_value_refund_amt") or DEFAULT_HIGH_VALUE_REFUND)
        refund = F.col("refund_amt").cast("double")
        summary = valid.agg(
            F.sum(refund).alias("refund_total"),
            F.sum(F.when(F.col("return_reason_cd") == "NO_RECEIPT", 1).otherwise(0)).alias("no_receipt"),
            F.sum(F.when((F.col("return_reason_cd") == "NO_RECEIPT") & (refund >= threshold), 1).otherwise(0))
            .alias("high_value_no_receipt"),
            F.sum(F.when(F.col("channel") != "STORE", 1).otherwise(0)).alias("online"),
            F.sum(F.when(F.col("restock_flag") == "Y", 1).otherwise(0)).alias("restocked"),
        ).collect()[0]
        metrics = collections.OrderedDict([
            ("refund_amt_total", round(float(summary["refund_total"] or 0.0), 2)),
            ("no_receipt_returns", int(summary["no_receipt"] or 0)),
            ("high_value_no_receipt_returns", int(summary["high_value_no_receipt"] or 0)),
            ("online_returns", int(summary["online"] or 0)),
            ("restocked_returns", int(summary["restocked"] or 0)),
        ])
        if metrics["high_value_no_receipt_returns"]:
            self.logger.warning("%d no-receipt return(s) of %.0f or more - flagged for the fraud heuristic "
                                "in fact_returns", metrics["high_value_no_receipt_returns"], threshold)
        return metrics
