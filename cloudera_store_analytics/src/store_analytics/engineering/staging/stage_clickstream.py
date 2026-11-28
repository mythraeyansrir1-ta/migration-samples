"""
Stage clickstream events: synth_raw.clickstream_events_raw -> synth_stage.stg_clickstream_events.

Runs hourly (``--param hour=HH``, Oozie coordinator coord_clickstream_hourly) over one
``ingest_dt/ingest_hour`` raw partition and writes into the ``event_dt`` partition of each
event.  Because every hourly run touches the same day partition, the rows staged by the
earlier hours are merged back in (``merge_with_existing``); rows of the hour being re-run are
replaced, so re-running an hour is idempotent.  Without ``hour`` the whole ingest day is
staged (catch-up after an outage).

Enrichment uses the ``sa_*`` Python UDFs of common.udfs (page type, device, browser, bot
user agents, referrer domain).  They cost ~18% of the runtime (profiled 2022) but keep the
rules in one place for staging, notebooks and the ingestion validators.

Rules:

* the first-party app (``SynthMartApp/...``) uses okhttp, which the generic bot list flags;
  app traffic is never a bot and is classified mobile/tablet by platform
* a visitor firing more than ``web.bot_max_events_per_minute`` events in one minute is a bot
  (scrapers that fake a browser user agent)
* duplicates: the same event_id delivered twice (late file re-push) and SDK retries that
  re-send an identical payload with a fresh event_id
* PII keys in the free-form ``properties`` map (email, phone, names, address) are removed -
  marketing tags have leaked e-mail addresses there twice (RDE-1904)
* product views without ``sku_id`` take the SKU from the product URL; searches without a
  term take it from the ``q`` query parameter
"""
from pyspark.sql import Window
from pyspark.sql import functions as F

from store_analytics.common.constants import CLICK_EVENT_TYPES, PAGE_TYPES
from store_analytics.common.table_registry import Tables
from store_analytics.common.udfs import get_udf
from store_analytics.engineering.dedup_engine import DedupStrategy, HashDedupStrategy, LatestRecordStrategy
from store_analytics.engineering.staging.stage_base import (
    StageJob,
    clean_string,
    map_codes,
    parse_timestamp,
    reject_rule,
)
from store_analytics.engineering.staging.stage_pos_transactions import normalize_loyalty_id

DEFAULT_BOT_EVENTS_PER_MINUTE = 30
PII_PROPERTY_KEYS = ("email", "e_mail", "phone", "mobile", "first_name", "last_name", "full_name", "address",
                     "postal_cd", "zip")
FIRST_PARTY_APP_PATTERN = "^SynthMartApp/"
EVENT_TYPE_MAP = {
    "pageview": "page_view", "page-view": "page_view", "productview": "product_view",
    "product-view": "product_view", "addtocart": "add_to_cart", "add-to-cart": "add_to_cart",
    "removefromcart": "remove_from_cart", "remove-from-cart": "remove_from_cart",
    "checkout": "checkout_start", "begin_checkout": "checkout_start", "order": "purchase",
    "order_complete": "purchase", "signin": "login", "sign_in": "login",
}
RETRY_HASH_COLUMNS = ("anonymous_id", "event_ts", "event_type", "page_url", "sku_id", "search_term", "order_id")


def parse_url_parts(df, url_col, prefix):
    """Add ``<prefix>_host``, ``<prefix>_path`` and ``<prefix>_query`` (Hive ``parse_url``)."""
    return (df.withColumn("%s_host" % prefix, F.lower(F.expr("parse_url(%s, 'HOST')" % url_col)))
              .withColumn("%s_path" % prefix, F.expr("parse_url(%s, 'PATH')" % url_col))
              .withColumn("%s_query" % prefix, F.expr("parse_url(%s, 'QUERY')" % url_col)))


def search_term_from_url(url_col="page_url"):
    """``q`` query parameter, '+' / %20 decoded to spaces, lower-cased and trimmed."""
    term = F.expr("parse_url(%s, 'QUERY', 'q')" % url_col)
    decoded = F.regexp_replace(F.regexp_replace(term, "\\+", " "), "%20", " ")
    return clean_string(F.lower(decoded))


def scrub_properties(column="properties", pii_keys=PII_PROPERTY_KEYS):
    """Drop PII keys from a MAP<STRING,STRING> (Spark 2.4: no map_filter, so rebuild the map)."""
    keys = ", ".join("'%s'" % k for k in pii_keys)
    expression = ("CASE WHEN {c} IS NULL THEN NULL ELSE map_from_entries(filter("
                  "transform(map_keys({c}), k -> named_struct('key', k, 'value', {c}[k])), "
                  "e -> NOT lower(e.key) IN ({keys}))) END").format(c=column, keys=keys)
    return F.expr(expression)


def normalize_click_events(df):
    """Trim / parse / normalise the raw event columns (no UDFs yet)."""
    event_type = map_codes(F.lower(F.trim(F.col("event_type"))), EVENT_TYPE_MAP, upper=False)
    sku_from_url = F.regexp_extract(F.upper(F.col("page_url")), "/P/(SKU[0-9]{7})", 1)
    normalized = df.select(
        F.lower(clean_string("event_id")).alias("event_id"),
        parse_timestamp("event_ts").alias("event_ts"),
        F.lower(clean_string("anonymous_id")).alias("anonymous_id"),
        normalize_loyalty_id("loyalty_id").alias("loyalty_id"),
        event_type.alias("event_type"),
        clean_string("page_url").alias("page_url"),
        clean_string("referrer_url").alias("referrer_url"),
        F.coalesce(clean_string("sku_id", upper=True), F.when(sku_from_url != "", sku_from_url)).alias("sku_id"),
        clean_string(F.lower(F.col("search_term"))).alias("search_term"),
        clean_string("order_id", upper=True).alias("order_id"),
        clean_string("user_agent").alias("user_agent"),
        clean_string(F.col("geo").getField("country_cd"), upper=True).alias("geo_country_cd"),
        clean_string(F.col("geo").getField("region_cd"), upper=True).alias("geo_region_cd"),
        scrub_properties("properties").alias("properties"),
        F.col("ingest_dt"),
        F.col("ingest_hour"),
    )
    normalized = normalized.withColumn(
        "search_term",
        F.when((F.col("event_type") == "search") & F.col("search_term").isNull(), search_term_from_url())
         .otherwise(F.col("search_term")))
    return normalized.withColumn("event_dt", F.date_format(F.col("event_ts"), "yyyy-MM-dd"))


def enrich_clickstream(df, bot_events_per_minute=DEFAULT_BOT_EVENTS_PER_MINUTE, known_bot_ids=()):
    """page_type, referrer_domain, device_type, browser and is_bot from the sa_* UDFs + rules."""
    first_party = F.coalesce(F.col("user_agent").rlike(FIRST_PARTY_APP_PATTERN), F.lit(False))
    ua_tablet = F.coalesce(F.lower(F.col("user_agent")).contains("ipad"), F.lit(False))
    page_type = get_udf("sa_page_type")(F.col("page_url"))
    enriched = (df.withColumn("page_type", page_type)
                  .withColumn("page_type",
                              F.when((F.col("page_type") == "OTHER") & (F.col("event_type") == "search"), "SEARCH")
                               .when((F.col("page_type") == "OTHER") & (F.col("event_type") == "purchase"),
                                     "CONFIRMATION")
                               .when(F.col("page_type").isin(*PAGE_TYPES), F.col("page_type"))
                               .otherwise(F.lit("OTHER")))
                  .withColumn("referrer_domain", get_udf("sa_referrer_domain")(F.col("referrer_url")))
                  .withColumn("device_type",
                              F.when(first_party, F.when(ua_tablet, "tablet").otherwise("mobile"))
                               .otherwise(get_udf("sa_device_type")(F.col("user_agent"))))
                  .withColumn("browser",
                              F.when(first_party, F.lit("SynthMartApp"))
                               .otherwise(get_udf("sa_browser")(F.col("user_agent"))))
                  .withColumn("ua_bot", ~first_party & F.coalesce(get_udf("sa_is_bot")(F.col("user_agent")),
                                                                   F.lit(False))))
    minute = Window.partitionBy("anonymous_id", F.date_format("event_ts", "yyyy-MM-dd HH:mm"))
    enriched = enriched.withColumn("events_in_minute", F.count(F.lit(1)).over(minute))
    rate_bot = F.col("events_in_minute") > int(bot_events_per_minute)
    listed = F.col("anonymous_id").isin(*list(known_bot_ids)) if known_bot_ids else F.lit(False)
    return (enriched.withColumn("is_bot", F.col("ua_bot") | (F.col("device_type") == "bot") | rate_bot | listed)
                    .withColumn("bot_reason",
                                F.when(F.col("ua_bot"), "USER_AGENT")
                                 .when(F.col("device_type") == "bot", "DEVICE")
                                 .when(rate_bot, "EVENT_RATE")
                                 .when(listed, "BLOCKLIST")))


def dedupe_events(df):
    """Remove repeated event ids (first delivery wins), then SDK retry payloads (same content)."""
    by_id = LatestRecordStrategy(["event_id"], ["ingest_dt", "ingest_hour"], keep="first").apply(df)
    retries = HashDedupStrategy(hash_cols=list(RETRY_HASH_COLUMNS), order_cols=["event_id"], keep="first")
    return retries.apply(by_id)


class ClickstreamDedupStrategy(DedupStrategy):
    """Two-pass strategy for :func:`dedupe_events` so StageJob can report one duplicate count."""

    name = "clickstream"

    def required_columns(self):
        return ["event_id", "ingest_dt", "ingest_hour"] + list(RETRY_HASH_COLUMNS)

    def apply(self, df):
        self.validate(df)
        return dedupe_events(df)


CLICK_REJECT_RULES = (
    reject_rule("BAD_EVENT_ID", "event_id IS NULL OR NOT event_id RLIKE '^[0-9a-f]{32}$'"),
    reject_rule("BAD_EVENT_TS", "event_ts IS NULL"),
    reject_rule("MISSING_ANONYMOUS_ID", "anonymous_id IS NULL"),
    reject_rule("BAD_EVENT_TYPE", "event_type IS NULL OR event_type NOT IN (%s)"
                % ", ".join("'%s'" % t for t in CLICK_EVENT_TYPES)),
    reject_rule("PURCHASE_WITHOUT_ORDER", "event_type = 'purchase' AND order_id IS NULL"),
    reject_rule("BAD_LOYALTY_ID", "loyalty_id IS NOT NULL AND NOT loyalty_id RLIKE '^L[0-9]{9}$'"),
)


class StageClickstreamJob(StageJob):
    """Stage one hour (or day) of clickstream events into synth_stage.stg_clickstream_events."""

    job_name = "stage_clickstream"
    pipeline = "web_analytics"
    input_tables = (Tables.RAW_CLICKSTREAM_EVENTS, Tables.STG_CLICKSTREAM_EVENTS)
    output_tables = (Tables.STG_CLICKSTREAM_EVENTS,)
    output_paths = ("hdfs:/data/synthmart/reject/clickstream",)
    spark_profile = "large"

    feed = "clickstream"
    source_table = Tables.RAW_CLICKSTREAM_EVENTS
    target_table = Tables.STG_CLICKSTREAM_EVENTS
    target_partition_col = "event_dt"
    merge_key_cols = ("event_id",)
    check_late_arrivals = True
    reject_rules = CLICK_REJECT_RULES

    def hour(self):
        value = self.param("hour")
        if value in (None, ""):
            return None
        hour = int(str(value).strip())
        if not 0 <= hour <= 23:
            raise ValueError("hour must be 00-23, got %r" % (value,))
        return "%02d" % hour

    @property
    def ingest_marker_cols(self):
        return ("ingest_dt", "ingest_hour") if self.hour() is not None else ("ingest_dt",)

    def extra_ingest_markers(self):
        hour = self.hour()
        return {"ingest_hour": hour} if hour is not None else {}

    def source_filter(self):
        filters = {"ingest_dt": self.ingest_date()}
        if self.hour() is not None:
            filters["ingest_hour"] = self.hour()
        return filters

    def reject_path(self):
        path = super(StageClickstreamJob, self).reject_path()
        return "%s/ingest_hour=%s" % (path, self.hour()) if self.hour() is not None else path

    def transform(self, df):
        threshold = self.config.get_int("web.bot_max_events_per_minute", DEFAULT_BOT_EVENTS_PER_MINUTE)
        known = self.config.get_list("web.bot_anonymous_ids", []) or []
        return enrich_clickstream(normalize_click_events(df), bot_events_per_minute=threshold,
                                  known_bot_ids=known)

    def dedup_strategy(self):
        return ClickstreamDedupStrategy()

    def profile_cleansed(self, cleansed, metrics):
        rows = cleansed.groupBy("bot_reason").count().collect()
        reasons = dict((row["bot_reason"], int(row["count"])) for row in rows)
        metrics["bot_events"] = sum(v for k, v in reasons.items() if k is not None)
        for reason in ("USER_AGENT", "DEVICE", "EVENT_RATE", "BLOCKLIST"):
            metrics["bot_events.%s" % reason] = reasons.get(reason, 0)
        total = sum(reasons.values())
        metrics["bot_pct"] = round(100.0 * metrics["bot_events"] / total, 4) if total else 0.0
        return metrics

    def post_validate(self, final_df, metrics):
        stats = final_df.agg(
            F.countDistinct("anonymous_id").alias("visitors"),
            F.sum(F.when(F.col("event_type") == "purchase", 1).otherwise(0)).alias("purchases"),
            F.sum(F.when(F.col("page_type") == "OTHER", 1).otherwise(0)).alias("other_pages"),
        ).collect()[0]
        metrics["visitors"] = int(stats["visitors"] or 0)
        metrics["purchase_events"] = int(stats["purchases"] or 0)
        metrics["unclassified_page_events"] = int(stats["other_pages"] or 0)
        return metrics


if __name__ == "__main__":  # pragma: no cover
    import sys
    sys.exit(StageClickstreamJob.main())
