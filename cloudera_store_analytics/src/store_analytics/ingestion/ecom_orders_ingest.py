"""
WebStore / app order ingest (``ECOM_ORDERS_yyyymmdd[_HH].json[.gz]``) -> synth_raw.ecom_orders_raw.

The web platform exports one JSON document per line with nested ``ship_to`` / ``payment``
structs, an ``items`` array and a free-form ``device_info`` map.  The export is
re-triggered by hand when the nightly job fails, which produces additional ``_HH`` files
for the same day that repeat some orders - repeated order ids are counted, staging keeps
the latest version.

Lines the JSON parser cannot read (a transfer cut mid-record, see hdfs_download) are caught
in ``_corrupt_record`` and quarantined; because the Hive JsonSerDe fails a whole query on a
single broken line, a delivery with rejects is published in ``rewrite`` mode (valid records
only) and the original file goes to the archive.
"""
import collections
import logging

from store_analytics.common.constants import CHANNELS, SUPPORTED_CURRENCIES, TENDER_TYPES
from store_analytics.common.table_registry import Tables
from store_analytics.ingestion.base_ingest import (
    BaseFileIngestJob,
    invalid_iso_timestamp,
    invalid_pattern,
    iso_to_timestamp,
    is_blank,
    not_in,
)

LOG = logging.getLogger(__name__)

ORDER_ID_REGEX = r"W\d{10}"
CUSTOMER_REF_REGEX = r"CRM\d{8}"
LOYALTY_REGEX = r"L\d{9}"
STORE_ID_REGEX = r"S\d{4}"
ONLINE_CHANNELS = tuple(c for c in CHANNELS if c != "STORE")
ORDER_STATUSES = ("PLACED", "PAID", "PICKING", "SHIPPED", "DELIVERED", "CANCELLED", "RETURNED")
KNOWN_DEVICE_TYPES = ("desktop", "mobile", "tablet")
#: payment may exceed merchandise by tax + shipping; anything beyond this ratio is suspicious
MAX_PAYMENT_TO_MERCH_RATIO = 1.6
MIN_PAYMENT_TO_MERCH_RATIO = 0.5


def merchandise_total(items):
    """Pure-python merchandise net of an order's items (list of dicts) - used by tooling."""
    total = 0.0
    for item in items or []:
        qty = item.get("qty") or 0
        price = item.get("unit_price") or 0.0
        discount = item.get("discount_amt") or 0.0
        total += float(qty) * float(price) - float(discount)
    return round(total, 2)


class EcomOrdersIngestJob(BaseFileIngestJob):
    """Ingest web store and app orders into synth_raw.ecom_orders_raw."""

    job_name = "ingest_ecom_orders"
    pipeline = "daily_sales"
    feed_name = "ecom_orders"
    input_tables = ()
    output_tables = (Tables.RAW_ECOM_ORDERS,)
    input_sources = ("hdfs:/data/synthmart/landing/ecom_orders",)
    output_paths = ("hdfs:/data/synthmart/raw/ecom_orders",
                    "hdfs:/data/synthmart/archive/ecom_orders",
                    "hdfs:/data/synthmart/reject/ecom_orders")
    spark_profile = "small"

    @staticmethod
    def _merch_net():
        from pyspark.sql import functions as F
        return F.expr("aggregate(items, CAST(0.0 AS DOUBLE), (acc, i) -> acc + "
                      "coalesce(i.qty, 0) * coalesce(i.unit_price, 0D) - coalesce(i.discount_amt, 0D))")

    def feed_rules(self, frame, batch):
        from pyspark.sql import functions as F
        items_missing = F.col("items").isNull() | (F.size(F.col("items")) <= 0)
        bad_item = F.expr("exists(items, i -> i.sku_id IS NULL OR NOT (i.sku_id RLIKE '^SKU[0-9]{7}$') "
                          "OR i.qty IS NULL OR i.qty <= 0 OR i.unit_price IS NULL OR i.unit_price < 0 "
                          "OR coalesce(i.discount_amt, 0D) < 0)")
        bad_promo = F.expr("exists(items, i -> i.promo_id IS NOT NULL AND NOT (i.promo_id RLIKE '^PRM[0-9]{6}$'))")
        order_date = F.to_date(iso_to_timestamp("order_ts"))
        ingest = F.lit(self.ingest_date.strftime("%Y-%m-%d")).cast("date")
        return [
            ("INVALID_ORDER_ID", invalid_pattern("order_id", ORDER_ID_REGEX)),
            ("INVALID_ORDER_TS", invalid_iso_timestamp("order_ts")),
            ("ORDER_TS_IN_FUTURE", order_date > F.date_add(ingest, 1)),
            ("INVALID_CUSTOMER_REF", invalid_pattern("customer_ref", CUSTOMER_REF_REGEX, optional=True)),
            ("INVALID_LOYALTY_ID", invalid_pattern("loyalty_id", LOYALTY_REGEX, optional=True)),
            ("INVALID_CHANNEL", not_in("channel", ONLINE_CHANNELS)),
            ("MISSING_ITEMS", items_missing),
            ("INVALID_ITEM", F.coalesce(bad_item, F.lit(False))),
            ("INVALID_ITEM_PROMO", F.coalesce(bad_promo, F.lit(False))),
            ("MISSING_PAYMENT", F.col("payment").isNull() | F.col("payment.amount").isNull()),
            ("NEGATIVE_PAYMENT", F.col("payment.amount") < 0),
            ("INVALID_PAYMENT_METHOD", not_in(F.col("payment.method"), TENDER_TYPES, optional=True)),
            ("INVALID_CURRENCY", not_in(F.col("payment.currency_cd"), SUPPORTED_CURRENCIES)),
            ("INVALID_ORDER_STATUS", not_in("order_status", ORDER_STATUSES)),
            ("INVALID_FULFILLMENT_STORE", invalid_pattern("fulfillment_store_id", STORE_ID_REGEX, optional=True)),
        ]

    def post_read_checks(self, valid, stats, batch):
        from pyspark.sql import functions as F
        merch = self._merch_net()
        ratio = F.col("payment.amount") / F.when(merch > 0, merch)
        enriched = valid.select(
            "order_id", "channel", "order_status",
            F.col("device_info").getItem("device_type").alias("device_type"),
            F.col("device_info").getItem("app_version").alias("app_version"),
            F.size("items").alias("item_lines"),
            (is_blank("customer_ref") & is_blank("loyalty_id")).alias("is_guest"),
            ratio.alias("pay_ratio"),
            F.col("ship_to.country_cd").alias("country_cd"),
            F.col("payment.currency_cd").alias("currency_cd"),
        )
        summary = enriched.agg(
            F.count(F.lit(1)).alias("orders"),
            F.countDistinct("order_id").alias("distinct_orders"),
            F.sum(F.when(F.col("device_type").isNull(), 1).otherwise(0)).alias("no_device"),
            F.sum(F.when(F.col("device_type").isNotNull() & ~F.col("device_type").isin(list(KNOWN_DEVICE_TYPES)), 1)
                  .otherwise(0)).alias("odd_device"),
            F.sum(F.when((F.col("channel") == "APP") & F.col("app_version").isNull(), 1).otherwise(0))
            .alias("app_without_version"),
            F.sum(F.when(F.col("pay_ratio") > MAX_PAYMENT_TO_MERCH_RATIO, 1).otherwise(0)).alias("overpaid"),
            F.sum(F.when(F.col("pay_ratio") < MIN_PAYMENT_TO_MERCH_RATIO, 1).otherwise(0)).alias("underpaid"),
            F.sum(F.when((F.col("country_cd") == "CA") & (F.col("currency_cd") != "CAD"), 1).otherwise(0))
            .alias("currency_country_mismatch"),
            F.sum("item_lines").alias("item_lines"),
            F.sum(F.when(F.col("is_guest"), 1).otherwise(0)).alias("guest_orders"),
        ).collect()[0]
        by_channel = dict((r["channel"], int(r["count"])) for r in enriched.groupBy("channel").count().collect())
        metrics = collections.OrderedDict([
            ("orders", int(summary["orders"])),
            ("repeated_order_ids", int(summary["orders"]) - int(summary["distinct_orders"])),
            ("orders_web", by_channel.get("WEB", 0)),
            ("orders_app", by_channel.get("APP", 0)),
            ("item_lines", int(summary["item_lines"] or 0)),
            ("guest_checkout_orders", int(summary["guest_orders"] or 0)),
            ("orders_without_device_type", int(summary["no_device"] or 0)),
            ("orders_unknown_device_type", int(summary["odd_device"] or 0)),
            ("app_orders_without_version", int(summary["app_without_version"] or 0)),
            ("payment_above_merchandise", int(summary["overpaid"] or 0)),
            ("payment_below_merchandise", int(summary["underpaid"] or 0)),
            ("currency_country_mismatch", int(summary["currency_country_mismatch"] or 0)),
        ])
        if metrics["currency_country_mismatch"]:
            self.warn_partial(stats, "%d Canadian order(s) not paid in CAD" % metrics["currency_country_mismatch"])
        if len(stats.files_landed) > 1:
            self.logger.info("%d order exports for %s (manual re-trigger); %d order id(s) repeated",
                             len(stats.files_landed), self.ingest_date, metrics["repeated_order_ids"])
        return metrics
