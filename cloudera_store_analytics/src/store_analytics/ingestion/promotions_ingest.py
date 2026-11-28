"""
Promotion calendar (``PROMOTIONS_yyyymmdd.json``) -> synth_raw.promotions_raw.

The promotion planning tool exports new and changed promotions as JSON lines whenever a
planner publishes; on quiet days no file arrives at all (``optional: true`` in feeds.yaml).
A promotion is re-sent in full every time it changes, so the same promo_id across days is
normal - dim_promotion keeps the latest version.

``max_reject_pct`` is 0 for this feed: a promotion silently dropped here would never reach
the price/promo bridge and every downstream uplift number for it would be wrong, so any
invalid promotion stops the load and planning is asked to fix and re-publish.

Discount value conventions: PCT_OFF and LOYALTY_MULTIPLIER in percent / multiplier units,
AMT_OFF in currency, BOGO as the percentage off the second item (50 or 100), BUNDLE as the
bundle price reduction in percent.
"""
import collections
import datetime
import logging

from store_analytics.common.constants import CHANNELS, PROMO_TYPES
from store_analytics.common.table_registry import Tables
from store_analytics.ingestion.base_ingest import (
    BaseFileIngestJob,
    invalid_date,
    invalid_pattern,
    not_in,
)

LOG = logging.getLogger(__name__)

PROMO_ID_REGEX = r"PRM\d{6}"
SUPPLIER_REGEX = r"SUP\d{5}"
MAX_PROMO_DAYS = 120
MAX_PCT_OFF = 90.0
BOGO_VALUES = (50.0, 100.0)
MAX_LOYALTY_MULTIPLIER = 10.0


def discount_value_valid(promo_type, value):
    """Pure-python discount sanity per promotion type (mirrors the Spark rule)."""
    if value is None:
        return False
    value = float(value)
    if promo_type in ("PCT_OFF", "BUNDLE"):
        return 0.0 < value <= MAX_PCT_OFF
    if promo_type == "AMT_OFF":
        return value > 0.0
    if promo_type == "BOGO":
        return value in BOGO_VALUES
    if promo_type == "LOYALTY_MULTIPLIER":
        return 1.0 < value <= MAX_LOYALTY_MULTIPLIER
    return False


def promo_duration_days(start_date, end_date):
    """Inclusive duration in days of ISO date strings (``None`` when unparseable)."""
    try:
        start = datetime.datetime.strptime(start_date, "%Y-%m-%d").date()
        end = datetime.datetime.strptime(end_date, "%Y-%m-%d").date()
    except (TypeError, ValueError):
        return None
    return (end - start).days + 1


class PromotionsIngestJob(BaseFileIngestJob):
    """Ingest the promotion calendar export into synth_raw.promotions_raw."""

    job_name = "ingest_promotions"
    pipeline = "promo_pricing"
    feed_name = "promotions"
    input_tables = ()
    output_tables = (Tables.RAW_PROMOTIONS,)
    input_sources = ("hdfs:/data/synthmart/landing/promotions",)
    output_paths = ("hdfs:/data/synthmart/raw/promotions",
                    "hdfs:/data/synthmart/archive/promotions",
                    "hdfs:/data/synthmart/reject/promotions")
    spark_profile = "small"

    def feed_rules(self, frame, batch):
        from pyspark.sql import functions as F
        ptype = F.col("promo_type")
        value = F.col("discount_value").cast("double")
        value_ok = (F.when(ptype.isin("PCT_OFF", "BUNDLE"), (value > 0) & (value <= MAX_PCT_OFF))
                    .when(ptype == "AMT_OFF", value > 0)
                    .when(ptype == "BOGO", value.isin(*BOGO_VALUES))
                    .when(ptype == "LOYALTY_MULTIPLIER", (value > 1) & (value <= MAX_LOYALTY_MULTIPLIER))
                    .otherwise(F.lit(True)))
        start = F.to_date("start_date")
        end = F.to_date("end_date")
        channel_list = ", ".join("'%s'" % c for c in CHANNELS)
        bad_channel = F.expr("exists(channels, c -> c IS NULL OR NOT array_contains(array(%s), c))" % channel_list)
        bad_sku = F.expr("exists(eligible_skus, s -> s IS NULL OR NOT (s RLIKE '^SKU[0-9]{7}$'))")
        bad_store = F.expr("exists(eligible_stores, s -> s IS NULL OR NOT (s RLIKE '^S[0-9]{4}$'))")
        return [
            ("INVALID_PROMO_ID", invalid_pattern("promo_id", PROMO_ID_REGEX)),
            ("MISSING_PROMO_NAME", F.col("promo_name").isNull() | (F.trim(F.col("promo_name")) == "")),
            ("INVALID_PROMO_TYPE", not_in("promo_type", PROMO_TYPES)),
            ("INVALID_DISCOUNT_VALUE", ~F.coalesce(value_ok, F.lit(False))),
            ("INVALID_START_DATE", invalid_date("start_date")),
            ("INVALID_END_DATE", invalid_date("end_date")),
            ("END_BEFORE_START", F.coalesce(end < start, F.lit(False))),
            ("PROMO_TOO_LONG", F.coalesce(F.datediff(end, start) + 1 > MAX_PROMO_DAYS, F.lit(False))),
            ("MISSING_CHANNELS", F.col("channels").isNull() | (F.size(F.col("channels")) <= 0)),
            ("INVALID_CHANNEL", F.coalesce(bad_channel, F.lit(False))),
            ("MISSING_ELIGIBLE_SKUS", F.col("eligible_skus").isNull() | (F.size(F.col("eligible_skus")) <= 0)),
            ("INVALID_ELIGIBLE_SKU", F.coalesce(bad_sku, F.lit(False))),
            ("INVALID_ELIGIBLE_STORE", F.coalesce(bad_store, F.lit(False))),
            ("INVALID_FUNDING_SUPPLIER", invalid_pattern("funding_supplier_id", SUPPLIER_REGEX, optional=True)),
            ("NEGATIVE_BUDGET", F.col("budget_amt").cast("double") < 0),
        ]

    def post_read_checks(self, valid, stats, batch):
        from pyspark.sql import functions as F
        today = F.lit(self.ingest_date.strftime("%Y-%m-%d")).cast("date")
        start = F.to_date("start_date")
        end = F.to_date("end_date")
        summary = valid.agg(
            F.countDistinct("promo_id").alias("promos"),
            F.sum(F.when((F.col("eligible_stores").isNull()) | (F.size("eligible_stores") <= 0), 1).otherwise(0))
            .alias("chain_wide"),
            F.sum(F.when((start <= today) & (end >= today), 1).otherwise(0)).alias("active"),
            F.sum(F.when(start > today, 1).otherwise(0)).alias("future"),
            F.sum(F.when(end < F.date_sub(today, 365), 1).otherwise(0)).alias("stale"),
            F.sum(F.when(F.col("funding_supplier_id").isNotNull(), 1).otherwise(0)).alias("funded"),
            F.sum(F.size("eligible_skus")).alias("sku_links"),
            F.sum(F.col("budget_amt")).alias("budget"),
        ).collect()[0]
        by_type = dict((r["promo_type"], int(r["count"])) for r in valid.groupBy("promo_type").count().collect())
        metrics = collections.OrderedDict([
            ("promotions", int(summary["promos"] or 0)),
            ("chain_wide_promotions", int(summary["chain_wide"] or 0)),
            ("active_promotions", int(summary["active"] or 0)),
            ("future_promotions", int(summary["future"] or 0)),
            ("stale_promotions", int(summary["stale"] or 0)),
            ("supplier_funded_promotions", int(summary["funded"] or 0)),
            ("eligible_sku_links", int(summary["sku_links"] or 0)),
            ("budget_amt_total", round(float(summary["budget"] or 0.0), 2)),
        ])
        for promo_type in PROMO_TYPES:
            metrics["promos_%s" % promo_type.lower()] = by_type.get(promo_type, 0)
        if metrics["stale_promotions"]:
            self.warn_partial(stats, "%d promotion(s) ended more than a year ago were re-sent"
                              % metrics["stale_promotions"])
        return metrics
