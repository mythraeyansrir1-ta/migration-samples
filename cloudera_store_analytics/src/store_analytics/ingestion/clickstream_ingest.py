"""
Hourly clickstream ingest (``CLICKSTREAM_yyyymmdd_HH.json.gz``) -> synth_raw.clickstream_events_raw.

The tag-management collector closes one gzip'd JSON-lines file per delivery hour.  The
hourly Oozie coordinator (coord_clickstream_hourly) runs this job with ``--hour HH``
about 20 minutes after the hour; the daily catch-up (``--feed clickstream`` without an
hour) loads every hour still sitting in the landing directory.  Raw partitions are
``ingest_dt=YYYY-MM-DD/ingest_hour=HH`` - the *delivery* hour, not the event hour: mobile
apps buffer events offline and deliver them hours later, which staging handles when it
derives event_dt.

Bot traffic is not removed here (the web analysts want to see it in raw), only counted:
the user agent heuristics below are the same family as ``common.udfs.is_bot_user_agent``
but evaluated with ``rlike`` so the count does not need a Python worker round trip on
~90M events per hour at peak.
"""
import collections
import logging

from store_analytics.common.constants import CLICK_EVENT_TYPES
from store_analytics.common.table_registry import Tables
from store_analytics.ingestion.base_ingest import (
    BaseFileIngestJob,
    IngestBatch,
    invalid_iso_timestamp,
    invalid_pattern,
    iso_to_timestamp,
    is_blank,
    not_in,
)

LOG = logging.getLogger(__name__)

EVENT_ID_REGEX = r"[0-9a-f]{32}"
ANONYMOUS_ID_REGEX = r"anon-[0-9a-f]{12}"
LOYALTY_REGEX = r"L\d{9}"
SKU_REGEX = r"SKU\d{7}"
ORDER_ID_REGEX = r"W\d{10}"
BOT_UA_REGEX = r"(?i)(bot|crawler|spider|slurp|headless|phantomjs|python-requests|curl/|wget/|synthcrawler)"
#: event types that must reference a product
SKU_EVENTS = ("product_view", "add_to_cart", "remove_from_cart")
DEFAULT_MAX_EVENT_SKEW_HOURS = 6


def parse_hours(value):
    """``"07"`` / ``7`` / ``"7,8,9"`` / ``"all"`` -> sorted list of two-digit hours (``None`` = all)."""
    if value is None:
        return None
    text = str(value).strip().lower()
    if text in ("", "all", "*"):
        return None
    hours = set()
    for part in text.split(","):
        part = part.strip()
        if "-" in part:
            low, high = [int(p) for p in part.split("-", 1)]
            hours.update(range(low, high + 1))
        elif part:
            hours.add(int(part))
    bad = [h for h in hours if h < 0 or h > 23]
    if bad:
        raise ValueError("hours out of range: %s" % ", ".join(str(h) for h in sorted(bad)))
    return ["%02d" % h for h in sorted(hours)]


class ClickstreamIngestJob(BaseFileIngestJob):
    """Ingest hourly web/app click events into synth_raw.clickstream_events_raw."""

    job_name = "ingest_clickstream"
    pipeline = "web_analytics"
    feed_name = "clickstream"
    input_tables = ()
    output_tables = (Tables.RAW_CLICKSTREAM_EVENTS,)
    input_sources = ("hdfs:/data/synthmart/landing/clickstream",)
    output_paths = ("hdfs:/data/synthmart/raw/clickstream",
                    "hdfs:/data/synthmart/reject/clickstream")
    spark_profile = "medium"

    def plan_batches(self):
        requested = parse_hours(self.param("hour"))
        if requested is not None:
            return [IngestBatch("%s %s:00" % (self.ingest_date, hour), hour) for hour in requested]
        directory = self.validator.landing_dir(self.feed_spec, self.ingest_date, self.landing_root())
        hours = sorted(set(self.feed_spec.file_hour(f.name) for f in self.validator.list_landing(directory)
                           if self.feed_spec.matches(f.name)))
        if hours:
            self.logger.info("Catch-up run: clickstream hours %s waiting in %s", ", ".join(hours), directory)
        return [IngestBatch("%s %s:00" % (self.ingest_date, hour), hour) for hour in hours if hour]

    def feed_rules(self, frame, batch):
        from pyspark.sql import functions as F
        needs_sku = F.col("event_type").isin(list(SKU_EVENTS)) & is_blank("sku_id")
        purchase_without_order = (F.col("event_type") == "purchase") & is_blank("order_id")
        return [
            ("INVALID_EVENT_ID", invalid_pattern("event_id", EVENT_ID_REGEX)),
            ("INVALID_EVENT_TS", invalid_iso_timestamp("event_ts")),
            ("INVALID_ANONYMOUS_ID", invalid_pattern("anonymous_id", ANONYMOUS_ID_REGEX)),
            ("INVALID_LOYALTY_ID", invalid_pattern("loyalty_id", LOYALTY_REGEX, optional=True)),
            ("INVALID_EVENT_TYPE", not_in("event_type", CLICK_EVENT_TYPES)),
            ("MISSING_PAGE_URL", is_blank("page_url")),
            ("INVALID_SKU_ID", invalid_pattern("sku_id", SKU_REGEX, optional=True)),
            ("SKU_EVENT_WITHOUT_SKU", needs_sku),
            ("INVALID_ORDER_ID", invalid_pattern("order_id", ORDER_ID_REGEX, optional=True)),
            ("PURCHASE_WITHOUT_ORDER", purchase_without_order),
        ]

    def post_read_checks(self, valid, stats, batch):
        from pyspark.sql import functions as F
        event_ts = iso_to_timestamp("event_ts")
        delivery_start = "%s %s:00:00" % (self.ingest_date.strftime("%Y-%m-%d"), batch.hour)
        skew_hours = (F.unix_timestamp(event_ts) - F.unix_timestamp(F.lit(delivery_start))) / 3600.0
        max_skew = float(self.feed_spec.get("max_event_skew_hours") or DEFAULT_MAX_EVENT_SKEW_HOURS)
        is_bot = F.coalesce(F.col("user_agent").rlike(BOT_UA_REGEX), F.lit(False))
        summary = valid.agg(
            F.count(F.lit(1)).alias("events"),
            F.countDistinct("event_id").alias("distinct_events"),
            F.countDistinct("anonymous_id").alias("visitors"),
            F.sum(F.when(is_bot, 1).otherwise(0)).alias("bot_events"),
            F.sum(F.when(F.col("loyalty_id").isNotNull(), 1).otherwise(0)).alias("identified"),
            F.sum(F.when(skew_hours < -1.0, 1).otherwise(0)).alias("late_events"),
            F.sum(F.when(F.abs(skew_hours) > max_skew, 1).otherwise(0)).alias("skewed_events"),
            F.sum(F.when(F.col("event_type") == "purchase", 1).otherwise(0)).alias("purchases"),
        ).collect()[0]
        events = int(summary["events"] or 0)
        metrics = collections.OrderedDict([
            ("events", events),
            ("duplicate_event_deliveries", events - int(summary["distinct_events"] or 0)),
            ("visitors", int(summary["visitors"] or 0)),
            ("bot_events", int(summary["bot_events"] or 0)),
            ("identified_events", int(summary["identified"] or 0)),
            ("late_buffered_events", int(summary["late_events"] or 0)),
            ("skewed_events", int(summary["skewed_events"] or 0)),
            ("purchase_events", int(summary["purchases"] or 0)),
        ])
        if events:
            bot_pct = 100.0 * metrics["bot_events"] / events
            metrics["bot_event_pct"] = round(bot_pct, 4)
            if bot_pct > float(self.feed_spec.get("max_bot_pct") or 40.0):
                self.warn_partial(stats, "hour %s: %.1f%% bot traffic (crawler storm?)" % (batch.hour, bot_pct))
            if metrics["skewed_events"] > 0.5 * events:
                self.warn_partial(stats, "hour %s: most events are more than %.0fh away from the delivery hour"
                                  % (batch.hour, max_skew))
        return metrics
