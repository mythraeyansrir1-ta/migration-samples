"""
Stage e-commerce orders: synth_raw.ecom_orders_raw -> synth_stage.stg_ecom_orders.

The web store / app export (ECOM_ORDERS_yyyymmdd[_nn].json, JSON lines, JsonSerDe raw table)
delivers one document per order *version*: an order placed on Sunday evening and shipped on
Monday appears in both days' files with a different ``order_status``.  Staging keeps the
latest version per order_id inside the ``order_dt`` partition of the order date, replacing
the version staged earlier (merge_with_existing).

Nested data is normalised with Spark SQL higher-order functions (``transform`` / ``filter``
/ ``aggregate`` / ``exists``, Spark 2.4) instead of exploding and re-collecting the items -
the explode + collect_list version needed a shuffle over ~2M order lines a day and did not
preserve the item order (RDE-1630).

Rules:

* items with no SKU or zero quantity are dropped from the array (cart artefacts of the
  2022 checkout bug) and counted; prices are rounded to cents and cast to DECIMAL(18,2)
* payment must cover the merchandise value (items net of discounts) unless the order was
  cancelled before capture
* ``channel`` is WEB or APP - older app builds send the platform name instead
* device fields come from the ``device_info`` map; the app version only exists for APP
* orders without a fulfilment store are fulfilled from the online DC S0900
"""
from pyspark.sql import functions as F

from store_analytics.common.constants import ONLINE_DC_STORE_ID, SUPPORTED_CURRENCIES
from store_analytics.common.table_registry import Tables
from store_analytics.engineering.dedup_engine import LatestRecordStrategy
from store_analytics.engineering.staging.stage_base import (
    StageJob,
    clean_string,
    map_codes,
    parse_timestamp,
    reject_rule,
)
from store_analytics.engineering.staging.stage_pos_transactions import normalize_loyalty_id

ORDER_STATUS_MAP = {
    "NEW": "PLACED", "PENDING": "PLACED", "SUBMITTED": "PLACED", "PAID": "PLACED",
    "PICKING": "PROCESSING", "PACKED": "PROCESSING", "IN_PROGRESS": "PROCESSING",
    "PARTIALLY_SHIPPED": "SHIPPED", "DISPATCHED": "SHIPPED",
    "COMPLETE": "DELIVERED", "COMPLETED": "DELIVERED",
    "CANCELED": "CANCELLED", "VOIDED": "CANCELLED",
    "REFUNDED": "RETURNED",
}
#: later states win when two versions arrive in the same file
ORDER_STATUS_RANK = {"PLACED": 1, "PROCESSING": 2, "SHIPPED": 3, "DELIVERED": 4, "RETURNED": 5, "CANCELLED": 5}
VALID_ORDER_STATUSES = tuple(sorted(ORDER_STATUS_RANK))
CHANNEL_MAP = {"IOS": "APP", "ANDROID": "APP", "MOBILE_APP": "APP", "MOBILE": "APP",
               "DESKTOP": "WEB", "WEBSITE": "WEB", "WEBSTORE": "WEB", "MWEB": "WEB"}
PAYMENT_METHOD_MAP = {"CC": "CREDIT", "CREDIT_CARD": "CREDIT", "VISA": "CREDIT", "MASTERCARD": "CREDIT",
                      "AMEX": "CREDIT", "DEBIT_CARD": "DEBIT", "GIFTCARD": "GIFT_CARD", "GC": "GIFT_CARD",
                      "APPLE_PAY": "MOBILE_WALLET", "GOOGLE_PAY": "MOBILE_WALLET", "PAYPAL": "MOBILE_WALLET"}
DEVICE_TYPES = ("desktop", "mobile", "tablet", "bot")
PAYMENT_TOLERANCE = "0.01"

#: items: drop empty lines, trim / upper the SKU and promo, round and cast the amounts
NORMALIZED_ITEMS_SQL = """
transform(
    filter(items, i -> i IS NOT NULL AND trim(coalesce(i.sku_id, '')) <> '' AND coalesce(i.qty, 0) <> 0),
    i -> named_struct(
        'sku_id',       upper(trim(i.sku_id)),
        'qty',          CAST(i.qty AS INT),
        'unit_price',   CAST(round(i.unit_price, 2) AS DECIMAL(18,2)),
        'discount_amt', CAST(round(coalesce(i.discount_amt, CAST(0 AS DOUBLE)), 2) AS DECIMAL(18,2)),
        'promo_id',     CASE WHEN trim(coalesce(i.promo_id, '')) = '' THEN NULL ELSE upper(trim(i.promo_id)) END
    )
)
"""
ITEM_COUNT_SQL = "aggregate(items, 0, (acc, i) -> acc + coalesce(i.qty, 0))"
MERCHANDISE_SQL = ("aggregate(items, CAST(0 AS DECIMAL(18,2)), "
                   "(acc, i) -> CAST(acc + i.unit_price * i.qty - i.discount_amt AS DECIMAL(18,2)))")
BAD_ITEM_SQL = "exists(items, i -> i.unit_price IS NULL OR i.unit_price < 0 OR i.discount_amt < 0)"


def extract_device_fields(df, map_col="device_info"):
    """``device_type`` (desktop/mobile/tablet/bot) and ``app_version`` from the device map.

    Older app builds only send ``os``: ios/android -> mobile, ipados -> tablet.
    """
    device = F.lower(F.trim(F.col(map_col).getItem("device_type")))
    os_name = F.lower(F.trim(F.col(map_col).getItem("os")))
    from_os = (F.when(os_name.isin("ios", "android"), F.lit("mobile"))
                .when(os_name == "ipados", F.lit("tablet"))
                .when(os_name.isin("windows", "macos", "linux", "chromeos"), F.lit("desktop")))
    device_type = F.when(device.isin(*DEVICE_TYPES), device) \
                   .when(device.isin("phone", "smartphone"), F.lit("mobile")) \
                   .otherwise(from_os)
    app_version = clean_string(F.col(map_col).getItem("app_version"))
    return (df.withColumn("device_type", device_type)
              .withColumn("app_version", F.when(F.col("channel") == "APP", app_version)
                                          .otherwise(F.lit(None).cast("string"))))


def _status_rank_column(status_col="order_status"):
    expression = None
    for status, rank in sorted(ORDER_STATUS_RANK.items()):
        expression = (F.when(F.col(status_col) == status, F.lit(rank)) if expression is None
                      else expression.when(F.col(status_col) == status, F.lit(rank)))
    return expression.otherwise(F.lit(0))


def normalize_ecom_orders(df):
    """Raw order documents -> stage shaped orders (plus helper columns for validation).

    Helper columns: ``raw_item_lines``, ``merchandise_amt``, ``has_bad_item``, ``status_rank``;
    they are dropped when the frame is conformed to the stage table.
    """
    ship = F.col("ship_to")
    normalized = df.select(
        clean_string("order_id", upper=True).alias("order_id"),
        parse_timestamp("order_ts").alias("order_ts"),
        clean_string("customer_ref", upper=True).alias("customer_ref"),
        normalize_loyalty_id("loyalty_id").alias("loyalty_id"),
        map_codes("channel", CHANNEL_MAP).alias("channel"),
        F.when(ship.isNotNull(), F.struct(
            clean_string(ship.getField("city")).alias("city"),
            clean_string(ship.getField("region_cd"), upper=True).alias("region_cd"),
            clean_string(ship.getField("postal_cd"), upper=True).alias("postal_cd"),
            F.coalesce(clean_string(ship.getField("country_cd"), upper=True), F.lit("US")).alias("country_cd"),
        )).alias("ship_to"),
        F.expr(NORMALIZED_ITEMS_SQL).alias("items"),
        F.coalesce(F.size(F.col("items")), F.lit(0)).alias("raw_item_lines"),
        map_codes(F.col("payment").getField("method"), PAYMENT_METHOD_MAP).alias("payment_method"),
        F.round(F.col("payment").getField("amount"), 2).cast("decimal(18,2)").alias("payment_amt"),
        F.coalesce(clean_string(F.col("payment").getField("currency_cd"), upper=True), F.lit("USD"))
         .alias("currency_cd"),
        map_codes("order_status", ORDER_STATUS_MAP).alias("order_status"),
        F.coalesce(clean_string("fulfillment_store_id", upper=True), F.lit(ONLINE_DC_STORE_ID))
         .alias("fulfillment_store_id"),
        F.col("device_info"),
        F.col("ingest_dt"),
    )
    normalized = (normalized
                  .withColumn("item_count", F.expr(ITEM_COUNT_SQL).cast("int"))
                  .withColumn("merchandise_amt", F.expr(MERCHANDISE_SQL))
                  .withColumn("has_bad_item", F.coalesce(F.expr(BAD_ITEM_SQL), F.lit(False)))
                  .withColumn("items_dropped", F.col("raw_item_lines") - F.coalesce(F.size("items"), F.lit(0)))
                  .withColumn("status_rank", _status_rank_column())
                  .withColumn("order_dt", F.date_format(F.col("order_ts"), "yyyy-MM-dd")))
    return extract_device_fields(normalized).drop("device_info")


ECOM_REJECT_RULES = (
    reject_rule("BAD_ORDER_ID", "order_id IS NULL OR NOT order_id RLIKE '^W[0-9]{10}$'"),
    reject_rule("BAD_ORDER_TS", "order_ts IS NULL"),
    reject_rule("BAD_CHANNEL", "channel IS NULL OR channel NOT IN ('WEB', 'APP')"),
    reject_rule("BAD_ORDER_STATUS", "order_status IS NULL OR order_status NOT IN (%s)"
                % ", ".join("'%s'" % s for s in VALID_ORDER_STATUSES)),
    reject_rule("NO_ITEMS", "coalesce(item_count, 0) = 0 AND order_status <> 'CANCELLED'"),
    reject_rule("BAD_ITEM_AMOUNT", "has_bad_item"),
    reject_rule("PAYMENT_BELOW_MERCHANDISE", "order_status <> 'CANCELLED' AND payment_amt < merchandise_amt - %s"
                % PAYMENT_TOLERANCE),
    reject_rule("BAD_CURRENCY", "currency_cd NOT IN (%s)" % ", ".join("'%s'" % c for c in SUPPORTED_CURRENCIES)),
    reject_rule("BAD_LOYALTY_ID", "loyalty_id IS NOT NULL AND NOT loyalty_id RLIKE '^L[0-9]{9}$'"),
    reject_rule("BAD_CUSTOMER_REF", "customer_ref IS NOT NULL AND NOT customer_ref RLIKE '^CRM[0-9]{8}$'"),
)


class StageEcomOrdersJob(StageJob):
    """Stage web / app orders into synth_stage.stg_ecom_orders."""

    job_name = "stage_ecom_orders"
    pipeline = "daily_sales"
    input_tables = (Tables.RAW_ECOM_ORDERS, Tables.STG_ECOM_ORDERS)
    output_tables = (Tables.STG_ECOM_ORDERS,)
    output_paths = ("hdfs:/data/synthmart/reject/ecom_orders",)
    spark_profile = "medium"

    feed = "ecom_orders"
    source_table = Tables.RAW_ECOM_ORDERS
    target_table = Tables.STG_ECOM_ORDERS
    target_partition_col = "order_dt"
    merge_key_cols = ("order_id",)
    check_late_arrivals = True
    reject_rules = ECOM_REJECT_RULES

    def transform(self, df):
        return normalize_ecom_orders(df)

    def dedup_strategy(self):
        return LatestRecordStrategy(["order_id"], ["ingest_dt", "status_rank", "order_ts"])

    def profile_cleansed(self, cleansed, metrics):
        stats = cleansed.agg(
            F.sum("items_dropped").alias("items_dropped"),
            F.sum(F.when(F.col("device_type").isNull(), 1).otherwise(0)).alias("unknown_device"),
            F.sum(F.when((F.col("channel") == "APP") & F.col("app_version").isNull(), 1).otherwise(0))
             .alias("app_without_version"),
        ).collect()[0]
        metrics["items_dropped"] = int(stats["items_dropped"] or 0)
        metrics["unknown_device_orders"] = int(stats["unknown_device"] or 0)
        metrics["app_orders_without_version"] = int(stats["app_without_version"] or 0)
        return metrics

    def post_validate(self, final_df, metrics):
        by_status = dict((row["order_status"], int(row["count"]))
                         for row in final_df.groupBy("order_status").count().collect())
        for status in VALID_ORDER_STATUSES:
            metrics["orders.%s" % status] = by_status.get(status, 0)
        totals = final_df.agg(F.sum(F.when(F.col("order_status") != "CANCELLED", F.col("payment_amt")))
                              .alias("captured"), F.sum("item_count").alias("units")).collect()[0]
        metrics["captured_payment_amt"] = str(totals["captured"] or 0)
        metrics["units_ordered"] = int(totals["units"] or 0)
        orders = sum(by_status.values())
        cancel_pct = round(100.0 * by_status.get("CANCELLED", 0) / orders, 4) if orders else 0.0
        metrics["cancel_pct"] = cancel_pct
        if cancel_pct > float(self.feed_setting("max_cancel_pct", 20.0)):
            self.logger.warning("Cancellation rate %.2f%% is unusually high (payment gateway outage?)", cancel_pct)
        return metrics


if __name__ == "__main__":  # pragma: no cover
    import sys
    sys.exit(StageEcomOrdersJob.main())
