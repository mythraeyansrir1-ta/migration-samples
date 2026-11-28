"""
Web sessionization: ``synth_core.fact_web_sessions`` (partition ``session_dt``).

Step ``core.web_sessions`` of the web_analytics pipeline; the two-year rebuild is the heavy
workload ``web_sessionization_backfill`` (config/heavy_jobs.yaml, docs/heavy_workloads.md).
Design and timeout analysis: Jupyter_Notebooks/engineering/web_sessionization_prototype.

Session definition
------------------
Events of one ``anonymous_id`` (bots and placeholder ids removed first), ordered by
``event_ts``; a new session starts after more than ``business.session_timeout_minutes``
(30) of inactivity.  No split on referrer or campaign change and no split at midnight: a
session belongs to the UTC day it **starts** on.  ``session_id`` = md5(anonymous_id |
session start) - deterministic, so daily runs and backfills produce the same ids.

Carry-over around midnight
--------------------------
The run for day D starts after the 03:00 UTC hourly load and reads

* the last ``timeout`` minutes of D-1 - early events of D that continue a session started
  on D-1 are recognised and left out (that session was written with D-1), and
* D+1 until 03:00 - sessions started late on D are complete (about 0.01 % of the sessions
  are still open at 03:00 and get cut; accepted in RDE-2455).

Only sessions starting on D are written, so every session is written exactly once.

Pipeline
--------
``filter_bot_traffic`` -> ``assign_sessions`` -> ``stitch_identities`` (member id of the
first login in the session, never across sessions - privacy review RDE-2611) ->
``aggregate_sessions`` (counts, funnel flags, entry/exit pages, viewed SKUs, event type
counts) -> ``classify_traffic_source`` -> ``attribute_orders`` (order value from
stg_ecom_orders) -> customer key.

Volumes and modes
-----------------
Production: ~120M click events per day (peak 410M on Black Friday), ~11M sessions per day.
Daily mode runs 9-12 minutes on the ``large`` profile.  ``--param mode=backfill`` with
``--start-date/--end-date`` processes ``chunk_days`` (default 1) per pass and records each
finished chunk in ``<checkpoint_root>/build_web_sessions/``; ``--param resume=true`` skips
chunks already done.  Two years (~87B events, ~730 chunks) take 20-28 h at 4 chunks in
parallel on ``root.synthmart.heavy`` with the ``heavy`` profile and 1200 shuffle partitions
(run_heavy_backfill.py --job web_sessionization_backfill).  Bot and placeholder filtering
before any window function is what makes this feasible: the consent-dialog placeholder id
alone used to put 41M events into one window partition (RDE-1709).
"""
import collections
import datetime
import json

from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType

from store_analytics.common.constants import CLICK_EVENT_TYPES
from store_analytics.common.dataframe_utils import add_audit_columns, deduplicate
from store_analytics.common.date_utils import add_days, chunk_date_range, date_range, format_date, parse_date, utc_now
from store_analytics.common.exceptions import ConfigError, DataQualityError
from store_analytics.common.job_base import SparkJob
from store_analytics.common.table_registry import Tables
from store_analytics.engineering.core.surrogate_keys import UNKNOWN_SK, lookup_surrogate_key

MONEY = DecimalType(18, 2)

FACT_SESSION_COLUMNS = (
    "session_id", "anonymous_id", "loyalty_id", "customer_sk", "session_start_ts", "session_end_ts", "duration_sec",
    "event_count", "page_views", "product_views", "searches", "add_to_cart_cnt", "checkout_start_flag",
    "purchase_flag", "order_id", "order_net_amt", "entry_page_type", "exit_page_type", "referrer_domain",
    "traffic_source", "device_type", "geo_country_cd", "viewed_skus", "event_type_counts", "is_bot", "load_ts",
    "session_dt",
)

#: traffic sources in rule order (see classify_traffic_source)
TRAFFIC_SOURCES = ("PAID_SEARCH", "AFFILIATE", "EMAIL", "SOCIAL", "ORGANIC_SEARCH", "APP", "INTERNAL", "REFERRAL",
                   "DIRECT")
PAID_MEDIUMS = ("cpc", "ppc", "paid", "paidsearch", "paid_search", "sem")
APP_BROWSER = "SynthMartApp"


class SessionizationConfig(object):
    """Settings of one sessionization run (defaults from config, overridable per run).

    ``timeout_minutes``          inactivity gap that ends a session (business.session_timeout_minutes)
    ``carry_over_hours``         how far into D+1 the run reads (the hourly load of 02:00-03:00 is the last)
    ``max_session_hours``        sessions longer than this are cut into slices (auto-refreshing pages
                                 left open on store kiosks produced 3-day "sessions" in 2021)
    ``placeholder_ids``          anonymous ids sent before the consent dialog is answered
    ``bot_max_events_per_minute``  visitors above this rate in any minute are treated as bots
    ``include_bot_sessions``     also write bot sessions (``is_bot`` = true) - used once for the
                                 2022 crawler budget review, off in production
    ``order_lookup_days``        +/- days around the session day searched for the purchased order
    ``internal_domains`` / ``search_domains`` / ``social_domains`` / ``email_domains``
                                 referrer classification for the traffic source
    """

    DEFAULTS = collections.OrderedDict([
        ("timeout_minutes", 30),
        ("carry_over_hours", 3),
        ("max_session_hours", 12),
        ("placeholder_ids", ("anon-000000000000", "anon-ffffffffffff", "anon-unknown", "undefined", "null")),
        ("bot_max_events_per_minute", 60),
        ("include_bot_sessions", False),
        ("order_lookup_days", 1),
        ("internal_domains", ("synthmart.example",)),
        ("search_domains", ("search.example", "find.example", "lookup.example")),
        ("social_domains", ("social.example", "photos.example", "video.example", "chat.example")),
        ("email_domains", ("mail.example", "webmail.example")),
    ])

    def __init__(self, **overrides):
        unknown = sorted(set(overrides) - set(self.DEFAULTS))
        if unknown:
            raise ConfigError("unknown sessionization setting(s): %s" % ", ".join(unknown))
        values = dict(self.DEFAULTS)
        values.update(dict((k, v) for k, v in overrides.items() if v is not None))
        for name, value in values.items():
            setattr(self, name, value)
        self.timeout_minutes = int(self.timeout_minutes)
        self.carry_over_hours = int(self.carry_over_hours)
        self.max_session_hours = int(self.max_session_hours) if self.max_session_hours else None
        self.bot_max_events_per_minute = int(self.bot_max_events_per_minute)
        self.order_lookup_days = int(self.order_lookup_days)
        for name in ("placeholder_ids", "internal_domains", "search_domains", "social_domains", "email_domains"):
            value = getattr(self, name)
            if isinstance(value, str):
                value = [v.strip() for v in value.split(",") if v.strip()]
            setattr(self, name, tuple(str(v).lower() for v in value))
        if self.timeout_minutes <= 0:
            raise ConfigError("session timeout must be positive, got %s" % self.timeout_minutes,
                              key="business.session_timeout_minutes")
        if not 0 <= self.carry_over_hours <= 12:
            raise ConfigError("carry_over_hours must be within 0..12", key="carry_over_hours")

    @classmethod
    def from_config(cls, config, params=None):
        """Settings from ``business.session_timeout_minutes`` + ``web_sessions.*`` + job params."""
        section = config.get("web_sessions") or {}
        values = dict((k, section.get(k)) for k in cls.DEFAULTS if k in section)
        values["timeout_minutes"] = config.get("business.session_timeout_minutes", cls.DEFAULTS["timeout_minutes"])
        for key, value in (params or {}).items():
            if key in cls.DEFAULTS and value not in (None, ""):
                if key == "include_bot_sessions":
                    value = str(value).strip().lower() in ("1", "true", "yes", "y")
                values[key] = value
        return cls(**values)

    def as_dict(self):
        return collections.OrderedDict((name, getattr(self, name)) for name in self.DEFAULTS)

    def __repr__(self):
        return "SessionizationConfig(%s)" % json.dumps(self.as_dict(), default=list, sort_keys=True)


def _cfg(config):
    return config if isinstance(config, SessionizationConfig) else SessionizationConfig()


# ---------------------------------------------------------------------------------------------
# read window
# ---------------------------------------------------------------------------------------------
def event_read_bounds(first_day, last_day, config=None):
    """Timestamp bounds ``[lower, upper)`` and event_dt partitions to read for session days
    ``first_day``..``last_day`` (carry-over on both sides, see the module docstring)."""
    cfg = _cfg(config)
    first, last = parse_date(first_day), parse_date(last_day)
    lower = datetime.datetime.combine(first, datetime.time(0, 0)) - datetime.timedelta(minutes=cfg.timeout_minutes)
    upper = datetime.datetime.combine(last + datetime.timedelta(days=1), datetime.time(0, 0)) + \
        datetime.timedelta(hours=cfg.carry_over_hours)
    partitions = [format_date(d) for d in date_range(lower.date(), (upper - datetime.timedelta(seconds=1)).date())]
    return lower, upper, partitions


def restrict_to_bounds(events_df, lower, upper):
    return events_df.where((F.col("event_ts") >= F.lit(lower.strftime("%Y-%m-%d %H:%M:%S")).cast("timestamp")) &
                           (F.col("event_ts") < F.lit(upper.strftime("%Y-%m-%d %H:%M:%S")).cast("timestamp")))


# ---------------------------------------------------------------------------------------------
# bots
# ---------------------------------------------------------------------------------------------
def bot_visitors(events_df, config=None):
    """Visitors to drop, with the reason: ``FLAGGED`` (staging bot flag / bot device),
    ``PLACEHOLDER_ID`` or ``EVENT_RATE`` (more than ``bot_max_events_per_minute`` events in
    any single minute - headless scrapers with a browser user agent)."""
    cfg = _cfg(config)
    anon = F.lower(F.trim(F.col("anonymous_id")))
    flagged = events_df.where(F.coalesce(F.col("is_bot"), F.lit(False)) | (F.lower(F.col("device_type")) == "bot")) \
        .select(F.col("anonymous_id"), F.lit("FLAGGED").alias("bot_reason"))
    placeholder = events_df.where(anon.isin(*cfg.placeholder_ids)) \
        .select(F.col("anonymous_id"), F.lit("PLACEHOLDER_ID").alias("bot_reason"))
    per_minute = (events_df.groupBy("anonymous_id", F.date_trunc("minute", F.col("event_ts")).alias("minute"))
                  .count()
                  .where(F.col("count") > cfg.bot_max_events_per_minute)
                  .select(F.col("anonymous_id"), F.lit("EVENT_RATE").alias("bot_reason")))
    reasons = flagged.unionByName(placeholder).unionByName(per_minute)
    return reasons.groupBy("anonymous_id").agg(F.min("bot_reason").alias("bot_reason"))


def filter_bot_traffic(events_df, config=None):
    """Human events only: no bot flag, no bot device, no placeholder or missing visitor id,
    no visitor exceeding the event rate limit.  Must run before any window function (skew)."""
    cfg = _cfg(config)
    usable = events_df.where(F.col("anonymous_id").isNotNull() & (F.trim(F.col("anonymous_id")) != ""))
    bots = bot_visitors(usable, cfg).select("anonymous_id")
    # not broadcast: on crawler-heavy days the bot list reaches a few hundred thousand ids
    return usable.join(bots, "anonymous_id", "left_anti")


def bot_events(events_df, config=None):
    """The complement of :func:`filter_bot_traffic` (with ``bot_reason``), for ``include_bot_sessions``."""
    cfg = _cfg(config)
    usable = events_df.where(F.col("anonymous_id").isNotNull() & (F.trim(F.col("anonymous_id")) != ""))
    return usable.join(bot_visitors(usable, cfg), "anonymous_id", "inner")


# ---------------------------------------------------------------------------------------------
# sessions
# ---------------------------------------------------------------------------------------------
def assign_sessions(events_df, timeout_minutes=30, max_session_hours=None):
    """Session columns for every event.

    Adds ``session_seq`` (per visitor), ``session_start_ts``, ``session_id``, ``session_dt``
    (start day, YYYY-MM-DD), ``event_seq`` (1-based position in the session) and
    ``is_session_exit``.  A gap of more than ``timeout_minutes`` starts a new session; with
    ``max_session_hours`` a session is additionally cut into slices of that length.  Events
    with identical timestamps are ordered by ``event_id``.
    """
    timeout_sec = int(timeout_minutes) * 60
    by_visitor = Window.partitionBy("anonymous_id").orderBy(F.col("event_ts").asc(), F.col("event_id").asc())
    running = by_visitor.rowsBetween(Window.unboundedPreceding, Window.currentRow)
    gap = F.col("event_ts").cast("long") - F.lag(F.col("event_ts")).over(by_visitor).cast("long")
    flagged = events_df.withColumn("_new_session", F.when(gap.isNull() | (gap > timeout_sec), 1).otherwise(0))
    numbered = flagged.withColumn("session_seq", F.sum("_new_session").over(running).cast("int"))
    by_session = Window.partitionBy("anonymous_id", "session_seq")
    numbered = numbered.withColumn("session_start_ts", F.min("event_ts").over(by_session))
    if max_session_hours:
        slice_sec = int(max_session_hours) * 3600
        elapsed = F.col("event_ts").cast("long") - F.col("session_start_ts").cast("long")
        numbered = numbered.withColumn("_slice", F.floor(elapsed / slice_sec).cast("int"))
        by_slice = Window.partitionBy("anonymous_id", "session_seq", "_slice")
        numbered = (numbered.withColumn("session_start_ts", F.min("event_ts").over(by_slice))
                    .withColumn("session_seq", (F.col("session_seq") * 1000 + F.col("_slice")).cast("int"))
                    .drop("_slice"))
    session_id = F.md5(F.concat_ws("|", F.col("anonymous_id"), F.col("session_start_ts").cast("string")))
    with_ids = (numbered.withColumn("session_id", session_id)
                .withColumn("session_dt", F.date_format(F.col("session_start_ts"), "yyyy-MM-dd")))
    in_session = Window.partitionBy("session_id").orderBy(F.col("event_ts").asc(), F.col("event_id").asc())
    in_session_desc = Window.partitionBy("session_id").orderBy(F.col("event_ts").desc(), F.col("event_id").desc())
    return (with_ids
            .withColumn("event_seq", F.row_number().over(in_session))
            .withColumn("is_session_exit", F.row_number().over(in_session_desc) == 1)
            .drop("_new_session"))


def stitch_identities(sessions_df):
    """``session_loyalty_id``: member id of the first identified event of the session.

    Browsing before the login belongs to the member who logs in later in the same session;
    shared devices with two logins in one session keep the first member.  Identities are
    never carried from one session to another.  ``ids_in_session`` counts distinct member
    ids for the shared-device metric.
    """
    ordered = Window.partitionBy("session_id").orderBy(F.col("event_seq").asc()) \
        .rowsBetween(Window.unboundedPreceding, Window.unboundedFollowing)
    whole = Window.partitionBy("session_id")
    return (sessions_df
            .withColumn("session_loyalty_id", F.first(F.col("loyalty_id"), ignorenulls=True).over(ordered))
            .withColumn("ids_in_session", F.size(F.collect_set(F.col("loyalty_id")).over(whole))))


def _count_type(event_type):
    return F.sum(F.when(F.col("event_type") == event_type, 1).otherwise(0)).cast("int")


def _flag_type(event_type):
    return F.max(F.when(F.col("event_type") == event_type, 1).otherwise(0)) == 1


def aggregate_sessions(events_df):
    """One row per session from sessionized (and stitched) events.

    Funnel counts per event type, entry/exit page type, entry referrer and campaign
    properties (for the traffic source), the last purchased order id, distinct viewed SKUs
    (sorted, so reruns compare equal) and the per-type event counts as a map.
    """
    loyalty = "session_loyalty_id" if "session_loyalty_id" in events_df.columns else "loyalty_id"
    base = events_df.groupBy("session_id", "session_dt").agg(
        F.first("anonymous_id").alias("anonymous_id"),
        F.max(F.col(loyalty)).alias("loyalty_id"),
        F.min("event_ts").alias("session_start_ts"),
        F.max("event_ts").alias("session_end_ts"),
        F.count(F.lit(1)).cast("int").alias("event_count"),
        _count_type("page_view").alias("page_views"),
        _count_type("product_view").alias("product_views"),
        _count_type("search").alias("searches"),
        _count_type("add_to_cart").alias("add_to_cart_cnt"),
        _flag_type("checkout_start").alias("checkout_start_flag"),
        _flag_type("purchase").alias("purchase_flag"),
        F.max(F.when((F.col("event_type") == "purchase") & F.col("order_id").isNotNull(),
                     F.struct(F.col("event_ts"), F.col("order_id")))).getField("order_id").alias("order_id"),
        F.sort_array(F.array_distinct(F.collect_list(
            F.when(F.col("event_type") == "product_view", F.col("sku_id"))))).alias("viewed_skus"),
        F.max(F.coalesce(F.col("is_bot"), F.lit(False)).cast("int")).alias("_bot"),
    )
    base = (base.withColumn("duration_sec",
                            (F.col("session_end_ts").cast("long") - F.col("session_start_ts").cast("long")).cast("int"))
            .withColumn("is_bot", F.col("_bot") == 1).drop("_bot"))

    entry = events_df.where(F.col("event_seq") == 1).select(
        F.col("session_id").alias("_e_session_id"),
        F.col("page_type").alias("entry_page_type"),
        F.col("referrer_domain"),
        F.col("device_type"),
        F.col("browser").alias("entry_browser"),
        F.col("geo_country_cd"),
        F.lower(F.col("properties").getItem("utm_source")).alias("utm_source"),
        F.lower(F.col("properties").getItem("utm_medium")).alias("utm_medium"),
        F.col("properties").getItem("app_build").alias("app_build"),
    )
    exits = events_df.where(F.col("is_session_exit")).select(
        F.col("session_id").alias("_x_session_id"), F.col("page_type").alias("exit_page_type"))
    type_counts = (events_df.groupBy(F.col("session_id").alias("_t_session_id"), "event_type")
                   .agg(F.count(F.lit(1)).cast("int").alias("_cnt"))
                   .groupBy("_t_session_id")
                   .agg(F.map_from_entries(F.collect_list(F.struct(F.col("event_type"), F.col("_cnt"))))
                        .alias("event_type_counts")))
    return (base
            .join(entry, F.col("session_id") == F.col("_e_session_id"), "left").drop("_e_session_id")
            .join(exits, F.col("session_id") == F.col("_x_session_id"), "left").drop("_x_session_id")
            .join(type_counts, F.col("session_id") == F.col("_t_session_id"), "left").drop("_t_session_id"))


def _domain_match(column, domains):
    """True when the host equals or is a subdomain of one of ``domains``."""
    condition = F.lit(False)
    for domain in domains:
        condition = condition | (column == domain) | column.endswith("." + domain)
    return condition


def classify_traffic_source(sessions_df, config=None):
    """``traffic_source`` of each session from its entry event, first matching rule wins:

    PAID_SEARCH (utm_medium cpc/ppc/paid...), AFFILIATE (utm_medium/source affiliate), EMAIL
    (utm email or webmail referrer), SOCIAL, ORGANIC_SEARCH (utm search or search engine
    referrer), APP (SynthMart app), INTERNAL (entry referrer on our own site - a visit
    resumed after the timeout), REFERRAL (any other referrer), DIRECT.  Mirrors the channel
    grouping marketing uses, so attribution reports and our numbers agree.
    """
    cfg = _cfg(config)
    domain = F.lower(F.regexp_replace(F.coalesce(F.col("referrer_domain"), F.lit("")), r"^www\.", ""))
    source = F.coalesce(F.col("utm_source"), F.lit(""))
    medium = F.coalesce(F.col("utm_medium"), F.lit(""))
    has_referrer = domain != ""
    traffic = (F.when(medium.isin(*PAID_MEDIUMS), F.lit("PAID_SEARCH"))
               .when((medium == "affiliate") | (source == "affiliate"), F.lit("AFFILIATE"))
               .when((source == "email") | (medium == "email") | _domain_match(domain, cfg.email_domains),
                     F.lit("EMAIL"))
               .when((source == "social") | (medium == "social") | _domain_match(domain, cfg.social_domains),
                     F.lit("SOCIAL"))
               .when((source == "search") | (medium == "organic") | _domain_match(domain, cfg.search_domains),
                     F.lit("ORGANIC_SEARCH"))
               .when((F.col("entry_browser") == APP_BROWSER) | F.col("app_build").isNotNull(), F.lit("APP"))
               .when(has_referrer & _domain_match(domain, cfg.internal_domains), F.lit("INTERNAL"))
               .when(has_referrer, F.lit("REFERRAL"))
               .otherwise(F.lit("DIRECT")))
    return sessions_df.withColumn("traffic_source", traffic)


def order_values(orders_df):
    """Net merchandise value per order (items: qty x unit price - item discount)."""
    net = F.expr("aggregate(items, cast(0 as decimal(18,2)), "
                 "(acc, x) -> cast(acc + x.qty * x.unit_price - coalesce(x.discount_amt, 0) as decimal(18,2)))")
    latest = deduplicate(orders_df, ["order_id"], ["load_ts"], keep="last")
    return latest.select(
        F.col("order_id"),
        F.col("order_ts"),
        F.col("loyalty_id").alias("order_loyalty_id"),
        F.upper(F.col("order_status")).alias("order_status"),
        net.cast(MONEY).alias("order_merch_amt"),
    )


def attribute_orders(sessions_df, orders_df, lookup_days=1):
    """``order_net_amt`` (and a recovered ``order_id``) for sessions with a purchase.

    1. sessions whose purchase event carries an order id: the order's net merchandise value;
    2. purchase sessions without order id (app 5.10.x dropped it, RDE-2391): the member's order
       placed between session start and five minutes after the last event, if exactly one.
    Cancelled orders keep the id and purchase flag but no value - finance books no revenue.
    ``orders_df`` should cover the session days +/- ``lookup_days``.
    """
    values = order_values(orders_df)
    by_id = values.select(F.col("order_id").alias("_o_id"), F.col("order_status").alias("_o_status"),
                          F.col("order_merch_amt").alias("_o_amt"))
    sessions = sessions_df.join(by_id, F.col("order_id") == F.col("_o_id"), "left")

    candidates = values.where(F.col("order_loyalty_id").isNotNull()).select(
        F.col("order_id").alias("_r_id"), F.col("order_ts").alias("_r_ts"),
        F.col("order_loyalty_id").alias("_r_loyalty"))
    need = sessions.where(F.col("purchase_flag") & F.col("order_id").isNull() & F.col("loyalty_id").isNotNull()) \
        .select("session_id", "loyalty_id", "session_start_ts", "session_end_ts")
    window_end = F.col("session_end_ts") + F.expr("INTERVAL 5 MINUTES")
    recovered = (need.join(candidates, (F.col("loyalty_id") == F.col("_r_loyalty")) &
                           (F.col("_r_ts") >= F.col("session_start_ts")) & (F.col("_r_ts") <= window_end), "inner")
                 .groupBy(F.col("session_id").alias("_rs_id"))
                 .agg(F.count(F.lit(1)).alias("_r_n"), F.first("_r_id").alias("_r_order_id"))
                 .where(F.col("_r_n") == 1)
                 .select("_rs_id", "_r_order_id"))
    sessions = sessions.join(recovered, F.col("session_id") == F.col("_rs_id"), "left")
    recovered_values = by_id.select(F.col("_o_id").alias("_rv_id"), F.col("_o_status").alias("_rv_status"),
                                    F.col("_o_amt").alias("_rv_amt"))
    sessions = sessions.join(recovered_values, F.col("_r_order_id") == F.col("_rv_id"), "left")
    status = F.coalesce(F.col("_o_status"), F.col("_rv_status"))
    amount = F.coalesce(F.col("_o_amt"), F.col("_rv_amt"))
    return (sessions
            .withColumn("order_id", F.coalesce(F.col("order_id"), F.col("_r_order_id")))
            .withColumn("order_recovered", F.col("_r_order_id").isNotNull())
            .withColumn("order_net_amt", F.when(status == "CANCELLED", F.lit(None).cast(MONEY)).otherwise(amount))
            .drop("_o_id", "_o_status", "_o_amt", "_rs_id", "_r_order_id", "_rv_id", "_rv_status", "_rv_amt"))


def attach_customer_keys(sessions_df, customers_df):
    """customer_sk of the stitched member, as of the session start (anonymous -> UNKNOWN_SK)."""
    return lookup_surrogate_key(sessions_df, customers_df, ["loyalty_id"], ["loyalty_id"], "customer_sk",
                                as_of_col="session_start_ts")


def sessionize_events(events_df, config=None):
    """filter -> assign -> stitch for human traffic (bots optionally sessionized separately)."""
    cfg = _cfg(config)
    humans = filter_bot_traffic(events_df, cfg)
    sessions = stitch_identities(assign_sessions(humans, cfg.timeout_minutes, cfg.max_session_hours))
    if cfg.include_bot_sessions:
        bots = bot_events(events_df, cfg).drop("bot_reason").withColumn("is_bot", F.lit(True))
        bot_sessions = stitch_identities(assign_sessions(bots, cfg.timeout_minutes, cfg.max_session_hours))
        sessions = sessions.unionByName(bot_sessions)
    return sessions


def build_sessions(events_df, orders_df, customers_df, session_days, config=None):
    """Complete transformation for the session days ``session_days`` (list of YYYY-MM-DD)."""
    cfg = _cfg(config)
    sessionized = sessionize_events(events_df, cfg)
    sessions = aggregate_sessions(sessionized.where(F.col("session_dt").isin(*list(session_days))))
    sessions = classify_traffic_source(sessions, cfg)
    sessions = attribute_orders(sessions, orders_df, cfg.order_lookup_days)
    return attach_customer_keys(sessions, customers_df)


def finalize_sessions(sessions_df):
    return add_audit_columns(sessions_df).select(*FACT_SESSION_COLUMNS)


def session_kpis(sessions_df):
    """Day level KPIs for the run log (and the web_analytics Graphite dashboard)."""
    row = sessions_df.agg(
        F.count(F.lit(1)).alias("sessions"),
        F.sum("event_count").alias("events"),
        F.sum(F.col("purchase_flag").cast("int")).alias("purchases"),
        F.sum(F.col("checkout_start_flag").cast("int")).alias("checkouts"),
        F.sum(F.when(F.col("add_to_cart_cnt") > 0, 1).otherwise(0)).alias("carts"),
        F.sum(F.when(F.col("loyalty_id").isNotNull(), 1).otherwise(0)).alias("identified"),
        F.sum(F.when(F.col("event_count") == 1, 1).otherwise(0)).alias("bounces"),
        F.expr("percentile_approx(duration_sec, 0.5)").alias("median_duration_sec"),
    ).collect()[0]
    sessions = int(row["sessions"] or 0)

    def rate(name):
        return round(100.0 * int(row[name] or 0) / sessions, 4) if sessions else 0.0

    return collections.OrderedDict([
        ("sessions", sessions),
        ("session_events", int(row["events"] or 0)),
        ("conversion_rate_pct", rate("purchases")),
        ("checkout_rate_pct", rate("checkouts")),
        ("cart_rate_pct", rate("carts")),
        ("identified_pct", rate("identified")),
        ("bounce_rate_pct", rate("bounces")),
        ("median_duration_sec", int(row["median_duration_sec"] or 0)),
    ])


# ---------------------------------------------------------------------------------------------
# backfill progress
# ---------------------------------------------------------------------------------------------
class ChunkProgress(object):
    """Finished backfill chunks, kept as JSON in the job's checkpoint directory.

    ``<checkpoint_root>/build_web_sessions/backfill_<start>_<end>.json``::

        {"start": "2022-01-01", "end": "2023-12-31", "chunk_days": 1,
         "done": {"2022-01-01": {"sessions": 10512331, "finished": "2024-02-03 22:14:07"}, ...}}

    The file is rewritten after every chunk; with ``resume`` the job skips chunks listed in
    ``done``.  Writing is best effort - losing the file only means re-running chunks, which
    is safe because every chunk overwrites its own partitions.
    """

    def __init__(self, client, directory, start, end, chunk_days, logger=None):
        self.client = client
        self.path = "%s/backfill_%s_%s.json" % (directory.rstrip("/"), format_date(start).replace("-", ""),
                                                format_date(end).replace("-", ""))
        self.state = collections.OrderedDict([("start", format_date(start)), ("end", format_date(end)),
                                              ("chunk_days", int(chunk_days)), ("done", collections.OrderedDict())])
        self.logger = logger

    def load(self):
        try:
            if self.client.exists(self.path):
                stored = self.client.read_json(self.path) or {}
                if stored.get("chunk_days") not in (None, self.state["chunk_days"]):
                    raise ConfigError("checkpoint %s was written with chunk_days=%s; resume with the same value or "
                                      "delete the file" % (self.path, stored.get("chunk_days")), key="chunk_days")
                self.state["done"].update(stored.get("done") or {})
        except ConfigError:
            raise
        except Exception as exc:  # pylint: disable=broad-except
            if self.logger:
                self.logger.warning("Could not read backfill progress %s (%s); starting from scratch", self.path, exc)
        return self

    def is_done(self, chunk_start):
        return format_date(chunk_start) in self.state["done"]

    def mark_done(self, chunk_start, sessions):
        self.state["done"][format_date(chunk_start)] = {
            "sessions": int(sessions),
            "finished": utc_now().strftime("%Y-%m-%d %H:%M:%S")}
        try:
            self.client.write_json(self.path, self.state)
        except Exception as exc:  # pylint: disable=broad-except
            if self.logger:
                self.logger.warning("Could not record backfill progress in %s: %s", self.path, exc)

    @property
    def done_count(self):
        return len(self.state["done"])


# ---------------------------------------------------------------------------------------------
# the job
# ---------------------------------------------------------------------------------------------
class WebSessionizationJob(SparkJob):
    """Build fact_web_sessions for the run date (daily) or a date range (backfill)."""

    job_name = "build_web_sessions"
    pipeline = "web_analytics"
    input_tables = (Tables.STG_CLICKSTREAM_EVENTS, Tables.STG_ECOM_ORDERS, Tables.DIM_CUSTOMER)
    output_tables = (Tables.FACT_WEB_SESSIONS,)
    output_paths = ("hdfs:/data/synthmart/checkpoints/build_web_sessions",)
    spark_profile = "large"

    EVENT_COLUMNS = ("event_id", "event_ts", "anonymous_id", "loyalty_id", "event_type", "page_type",
                     "referrer_domain", "sku_id", "order_id", "device_type", "browser", "geo_country_cd",
                     "properties", "is_bot", "event_dt", "ingest_dt", "load_ts")

    def __init__(self, spark, config, run_date, dry_run=False, params=None):
        super(WebSessionizationJob, self).__init__(spark, config, run_date, dry_run=dry_run, params=params)
        self.settings = SessionizationConfig.from_config(self.config, self.params)
        self.hdfs = None

    @property
    def mode(self):
        mode = str(self.param("mode", "daily")).lower()
        if mode not in ("daily", "backfill"):
            raise ConfigError("mode must be daily or backfill, got %r" % mode, key="mode")
        return mode

    def pre_checks(self):
        super(WebSessionizationJob, self).pre_checks()
        self.logger.info("Sessionization settings: %r", self.settings)
        if self.mode == "daily" and self.param("require_carry_over", True, cast=bool):
            # the carry-over hours of D+1 must have landed, otherwise late sessions get cut
            next_day = format_date(add_days(self.run_date, 1))
            last_hour = "%02d" % max(self.settings.carry_over_hours - 1, 0)
            probe = self.read_table(Tables.STG_CLICKSTREAM_EVENTS,
                                    "event_dt = '%s' AND ingest_hour = '%s'" % (next_day, last_hour),
                                    columns=["event_id"])
            if self.settings.carry_over_hours and not probe.take(1):
                self.logger.warning("No clickstream events staged for %s hour %s yet; sessions running past "
                                    "midnight may be cut", next_day, last_hour)
                self.add_metric("carry_over_missing", True)

    def check_hour_coverage(self):
        """Count the ingest hours staged for the run date; fewer than 24 means a gap in the hourly
        feed (sessions around the gap get split).  Warning by default, failure with
        ``require_complete_day=true`` (used before the monthly attribution export)."""
        hours = self.read_table(Tables.STG_CLICKSTREAM_EVENTS, {"event_dt": self.run_date_str},
                                columns=["ingest_hour"]).select("ingest_hour").distinct().collect()
        present = sorted(r["ingest_hour"] for r in hours if r["ingest_hour"] is not None)
        missing = ["%02d" % h for h in range(24) if "%02d" % h not in present]
        self.add_metric("missing_ingest_hours", len(missing))
        if missing:
            message = "clickstream hours missing for %s: %s" % (self.run_date_str, ",".join(missing))
            if self.param("require_complete_day", False, cast=bool):
                raise DataQualityError(message, rule_id="FWS_HOURLY_COVERAGE", details={"missing": missing})
            self.logger.warning(message)
        return missing

    # ------------------------------------------------------------------------------------
    # chunks
    # ------------------------------------------------------------------------------------
    def chunk_plan(self):
        """``[(first_day, last_day)]`` session-day chunks of this run."""
        if self.mode == "daily":
            return [(self.run_date, self.run_date)]
        start = self.param("start_date", None, cast=datetime.date)
        end = self.param("end_date", None, cast=datetime.date) or self.run_date
        if start is None:
            raise ConfigError("mode=backfill needs --start-date", key="start_date")
        if start > end:
            raise ConfigError("start_date %s after end_date %s" % (start, end), key="start_date")
        heavy = self.config.get("heavy_jobs.web_sessionization_backfill") or {}
        chunk_days = self.param("chunk_days", heavy.get("chunk_size", 1), cast=int)
        if chunk_days < 1 or chunk_days > 31:
            raise ConfigError("chunk_days must be within 1..31 (memory of one window partition)", key="chunk_days")
        self.add_metric("chunk_days", chunk_days)
        return chunk_date_range(start, end, chunk_days)

    def progress(self, plan):
        if self.mode != "backfill":
            return None
        if self.hdfs is None:
            from store_analytics.common.hdfs_utils import HdfsClient
            self.hdfs = HdfsClient(self.config, dry_run=self.dry_run)
        directory = self.paths.checkpoint_dir(self.job_name) if self.paths is not None else \
            "/data/synthmart/checkpoints/%s" % self.job_name
        chunk_days = (plan[0][1] - plan[0][0]).days + 1 if plan else 1
        tracker = ChunkProgress(self.hdfs, directory, plan[0][0], plan[-1][1], chunk_days, logger=self.logger)
        if self.param("resume", False, cast=bool):
            tracker.load()
            self.logger.info("Resuming backfill: %d of %d chunk(s) already done", tracker.done_count, len(plan))
        return tracker

    # ------------------------------------------------------------------------------------
    # one chunk
    # ------------------------------------------------------------------------------------
    def read_events(self, first_day, last_day):
        lower, upper, partitions = event_read_bounds(first_day, last_day, self.settings)
        events = self.read_table(Tables.STG_CLICKSTREAM_EVENTS, {"event_dt": partitions},
                                 columns=list(self.EVENT_COLUMNS))
        events = restrict_to_bounds(events, lower, upper)
        # hourly files are occasionally re-delivered; keep one copy of each event
        return deduplicate(events, ["event_id"], ["load_ts", "ingest_dt"], keep="last")

    def read_orders(self, first_day, last_day):
        lookup = self.settings.order_lookup_days
        dates = [format_date(d) for d in date_range(add_days(first_day, -lookup), add_days(last_day, lookup))]
        return self.read_table(Tables.STG_ECOM_ORDERS, {"order_dt": dates},
                               columns=["order_id", "order_ts", "loyalty_id", "order_status", "items", "load_ts",
                                        "order_dt"])

    def build_chunk(self, first_day, last_day, customers):
        days = [format_date(d) for d in date_range(first_day, last_day)]
        events = self.persist(self.read_events(first_day, last_day))
        sessions = build_sessions(events, self.read_orders(first_day, last_day), customers, days, self.settings)
        return self.persist(sessions), events

    def validate_chunk(self, sessions, days):
        dup = sessions.groupBy("session_id").count().where(F.col("count") > 1).count()
        if dup:
            raise DataQualityError("%d session id(s) are not unique for %s" % (dup, ", ".join(days)),
                                   rule_id="FWS_SESSION_UNIQUE")
        stats = sessions.agg(
            F.sum(F.when(F.col("duration_sec") < 0, 1).otherwise(0)).alias("negative_duration"),
            F.sum(F.when(F.col("purchase_flag") & F.col("order_id").isNull(), 1).otherwise(0)).alias("orphan_purchase"),
            F.sum(F.when(F.col("order_recovered"), 1).otherwise(0)).alias("recovered_orders"),
            F.sum(F.when(F.col("loyalty_id").isNotNull() & (F.col("customer_sk") == UNKNOWN_SK), 1).otherwise(0))
             .alias("unknown_member"),
        ).collect()[0]
        if stats["negative_duration"]:
            raise DataQualityError("%d session(s) with negative duration" % stats["negative_duration"],
                                   rule_id="FWS_DURATION")
        for key in ("orphan_purchase", "recovered_orders", "unknown_member"):
            self.increment_metric(key, int(stats[key] or 0))
        return stats

    def run_chunk(self, first_day, last_day, customers):
        days = [format_date(d) for d in date_range(first_day, last_day)]
        sessions, events = self.build_chunk(first_day, last_day, customers)
        self.validate_chunk(sessions, days)
        kpis = session_kpis(sessions)
        read_events = events.count()
        self.increment_metric("events_read", read_events)
        unknown_types = events.where(~F.col("event_type").isin(*CLICK_EVENT_TYPES)).count()
        if unknown_types:
            # new tracking events show up here before staging learns about them
            self.increment_metric("unknown_event_types", unknown_types)
            self.logger.warning("%d event(s) with an event type outside %s", unknown_types, list(CLICK_EVENT_TYPES))
        self.increment_metric("sessions_written", kpis["sessions"])
        if len(days) == 1:
            for key, value in kpis.items():
                self.add_metric(key, value)
        self.logger.info("Sessions %s..%s: %d sessions from %d events read, conversion %.2f%%, identified %.1f%%",
                         days[0], days[-1], kpis["sessions"], read_events, kpis["conversion_rate_pct"],
                         kpis["identified_pct"])
        if kpis["sessions"]:
            self.write_table(finalize_sessions(sessions), Tables.FACT_WEB_SESSIONS, partition_cols=["session_dt"])
        else:
            self.logger.warning("No sessions for %s..%s - clickstream feed missing?", days[0], days[-1])
        self._release_persisted()
        return kpis["sessions"]

    def execute(self):
        plan = self.chunk_plan()
        if self.mode == "daily":
            self.check_hour_coverage()
        tracker = self.progress(plan)
        customers = self.read_table(Tables.DIM_CUSTOMER, columns=["customer_sk", "loyalty_id", "effective_start_ts",
                                                                  "effective_end_ts", "is_current"])
        processed = skipped = 0
        for index, (first_day, last_day) in enumerate(plan, start=1):
            if tracker is not None and tracker.is_done(first_day):
                skipped += 1
                continue
            if len(plan) > 1:
                self.logger.info("Backfill chunk %d/%d: %s..%s", index, len(plan), first_day, last_day)
            sessions = self.run_chunk(first_day, last_day, customers)
            processed += 1
            if tracker is not None and not self.dry_run:
                tracker.mark_done(first_day, sessions)
        self.add_metric("chunks_processed", processed)
        self.add_metric("chunks_skipped", skipped)
        if not self.metrics.get("sessions_written"):
            return self.skip("no web sessions for %s..%s" % (plan[0][0], plan[-1][1]))
        return collections.OrderedDict([("mode", self.mode), ("chunks", len(plan))])


if __name__ == "__main__":  # pragma: no cover
    import sys
    sys.exit(WebSessionizationJob.main())
