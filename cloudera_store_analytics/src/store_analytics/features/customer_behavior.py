"""
Daily behavioural features per SynthRewards member (``synth_features.customer_behavior_features``).

Feature families and their windows (ending on the snapshot date, inclusive):

==========================  ========  ==============================================
family                      window    source
==========================  ========  ==============================================
channel mix / preferred     365 days  fact_sales_line (net_amt_usd, sales lines)
category share / top        365 days  fact_sales_line x v_product_current
purchase cadence, stores,   365 days  fact_sales_line
promo purchase ratio
return rate                 365 days  fact_returns vs fact_sales_line
web funnel                  30 / 90   fact_web_sessions (identified, non-bot)
loyalty                     365 days  fact_loyalty_ledger
==========================  ========  ==============================================

Population: current members (v_customer_current) with any activity in one of the families.
Keys are loyalty ids re-keyed to the current ``customer_sk`` (fact keys are SCD2 versions).

``channel_mix`` is always a complete map over STORE/WEB/APP (zeros included) so the scorer
and the CRM extract never have to handle a missing key; the densification cross joins the
members with the broadcast three-row channel list.
"""
import collections
import datetime

from pyspark.sql import functions as F

from store_analytics.common.constants import CHANNELS
from store_analytics.common.dataframe_utils import to_decimal
from store_analytics.common.date_utils import format_date, parse_date
from store_analytics.common.table_registry import Tables
from store_analytics.features.feature_base import CADENCE_DAILY, FeatureJob
from store_analytics.features.feature_definitions import GROUP_CUSTOMER_BEHAVIOR
from store_analytics.features.window_specs import max_by

LONG_WINDOW_DAYS = 365
WEB_SHORT_DAYS = 30
WEB_LONG_DAYS = 90
#: refunds above gross purchases happen (gift receipts, cross-member returns); cap the rate
MAX_RETURN_RATE = 1.0

LINE_COLUMNS = ["txn_id", "channel", "store_id", "sku_id", "loyalty_id", "net_amt_usd", "promo_id", "is_return",
                "sale_dt"]
RETURN_COLUMNS = ["return_id", "loyalty_id", "refund_amt_usd", "return_dt"]
SESSION_COLUMNS = ["session_id", "loyalty_id", "product_views", "add_to_cart_cnt", "purchase_flag", "is_bot",
                   "session_dt"]
LEDGER_COLUMNS = ["event_id", "loyalty_id", "event_type", "points", "running_points_balance", "event_ts",
                  "event_dt"]


def _date_lit(value):
    return F.lit(format_date(parse_date(value))).cast("date")


def _window_filter(date_col, snapshot_date, days):
    snapshot = parse_date(snapshot_date)
    start = snapshot - datetime.timedelta(days=int(days) - 1)
    day = F.to_date(F.col(date_col))
    return (day >= _date_lit(start)) & (day <= _date_lit(snapshot))


def _members_only(df):
    return df.where(F.col("loyalty_id").isNotNull() & (F.trim(F.col("loyalty_id")) != ""))


def _sales_lines(lines_df):
    return _members_only(lines_df).where(~F.coalesce(F.col("is_return"), F.lit(False)))


def channel_dimension(spark, channels=CHANNELS):
    """The three-row channel list (channel, channel_priority) used to densify the mix."""
    return spark.createDataFrame([(channel, priority) for priority, channel in enumerate(channels)],
                                 "channel string, channel_priority int")


# ---------------------------------------------------------------------------------------
# feature families
# ---------------------------------------------------------------------------------------
def channel_mix(lines_df, spark=None, channels=CHANNELS):
    """``channel_mix`` map and ``preferred_channel`` per loyalty_id.

    Every member gets all channels (0.0 where they did not buy); members whose net spend is
    zero or negative get an all-zero mix and no preferred channel.  Ties go to the channel
    listed first (STORE, then WEB, then APP).
    """
    session = spark or getattr(lines_df, "sparkSession", None) or lines_df.sql_ctx.sparkSession
    sales = _sales_lines(lines_df)
    spend = (sales.groupBy("loyalty_id", "channel")
             .agg(F.sum(F.col("net_amt_usd").cast("double")).alias("channel_amt")))
    members = sales.select("loyalty_id").distinct()
    channels_df = channel_dimension(session, channels)
    dense = (members.crossJoin(F.broadcast(channels_df))
             .join(spend, ["loyalty_id", "channel"], "left")
             .withColumn("channel_amt", F.greatest(F.coalesce(F.col("channel_amt"), F.lit(0.0)), F.lit(0.0))))
    totals = dense.groupBy("loyalty_id").agg(
        F.sum("channel_amt").alias("_total_amt"),
        F.max(F.struct(F.col("channel_amt"), (-F.col("channel_priority")).alias("_neg_priority"),
                       F.col("channel"))).alias("_best"))
    with_share = (dense.join(totals, "loyalty_id")
                  .withColumn("share", F.when(F.col("_total_amt") > 0,
                                              F.round(F.col("channel_amt") / F.col("_total_amt"), 6))
                              .otherwise(F.lit(0.0))))
    return with_share.groupBy("loyalty_id").agg(
        F.map_from_entries(F.collect_list(F.struct(F.col("channel"), F.col("share")))).alias("channel_mix"),
        F.first(F.when(F.col("_total_amt") > 0, F.col("_best")["channel"]), ignorenulls=True)
         .alias("preferred_channel"))


def category_share(lines_df, products_df):
    """``category_share`` map, ``top_category_cd`` and ``distinct_categories_365d``.

    Lines are mapped to categories through the *current* product hierarchy (re-classified
    SKUs count in their new category); lines of SKUs unknown to the dimension are ignored.
    """
    products = products_df.select("sku_id", "category_cd").where(F.col("category_cd").isNotNull()) \
        .dropDuplicates(["sku_id"])
    spend = (_sales_lines(lines_df).join(F.broadcast(products), "sku_id")
             .groupBy("loyalty_id", "category_cd")
             .agg(F.sum(F.col("net_amt_usd").cast("double")).alias("category_amt")))
    positive = spend.withColumn("category_amt", F.greatest(F.col("category_amt"), F.lit(0.0)))
    totals = positive.groupBy("loyalty_id").agg(F.sum("category_amt").alias("_total_amt"))
    shares = (positive.join(totals, "loyalty_id")
              .withColumn("share", F.when(F.col("_total_amt") > 0,
                                          F.round(F.col("category_amt") / F.col("_total_amt"), 6))
                          .otherwise(F.lit(0.0))))
    return shares.groupBy("loyalty_id").agg(
        F.map_from_entries(F.collect_list(F.struct(F.col("category_cd"), F.col("share")))).alias("category_share"),
        F.max(F.struct(F.col("category_amt"), F.col("category_cd")))["category_cd"].alias("top_category_cd"),
        F.countDistinct("category_cd").cast("int").alias("distinct_categories_365d"))


def purchase_cadence(lines_df):
    """Average days between purchase days, physical stores visited and promo purchase ratio."""
    sales = _sales_lines(lines_df).withColumn("_day", F.to_date(F.col("sale_dt")))
    per_txn = sales.groupBy("loyalty_id", "txn_id").agg(
        F.first("_day").alias("_day"),
        F.max(F.when(F.col("channel") == "STORE", F.col("store_id"))).alias("_store"),
        F.max(F.when(F.col("promo_id").isNotNull() & (F.col("promo_id") != ""), 1).otherwise(0)).alias("_promo"))
    summary = per_txn.groupBy("loyalty_id").agg(
        F.countDistinct("_day").alias("_purchase_days"),
        F.min("_day").alias("_first_day"),
        F.max("_day").alias("_last_day"),
        F.countDistinct("_store").cast("int").alias("distinct_stores_365d"),
        F.count(F.lit(1)).alias("_txns"),
        F.sum("_promo").alias("_promo_txns"))
    return summary.select(
        "loyalty_id",
        F.when(F.col("_purchase_days") >= 2,
               F.datediff(F.col("_last_day"), F.col("_first_day")) / (F.col("_purchase_days") - 1))
         .alias("avg_days_between_purchases"),
        "distinct_stores_365d",
        F.when(F.col("_txns") > 0, F.col("_promo_txns") / F.col("_txns")).alias("promo_purchase_ratio"))


def return_metrics(lines_df, returns_df):
    """``return_rate_365d`` = refunds / gross purchases (USD), capped at 1.

    Members with refunds but no purchases in the window (returns of old receipts) have no
    denominator and get a NULL rate; ``returns_365d`` still counts their returns.
    """
    purchases = (_sales_lines(lines_df).groupBy("loyalty_id")
                 .agg(F.sum(F.col("net_amt_usd").cast("double")).alias("_purchase_amt")))
    refunds = (_members_only(returns_df).groupBy("loyalty_id")
               .agg(F.sum(F.abs(F.col("refund_amt_usd").cast("double"))).alias("_refund_amt"),
                    F.countDistinct("return_id").alias("_returns")))
    joined = purchases.join(refunds, "loyalty_id", "full_outer")
    rate = F.when(F.col("_purchase_amt") > 0,
                  F.least(F.coalesce(F.col("_refund_amt"), F.lit(0.0)) / F.col("_purchase_amt"),
                          F.lit(MAX_RETURN_RATE)))
    return joined.select("loyalty_id", rate.alias("return_rate_365d"),
                         F.coalesce(F.col("_returns"), F.lit(0)).cast("int").alias("returns_365d"))


def web_funnel_metrics(sessions_df, snapshot_date, short_days=WEB_SHORT_DAYS, long_days=WEB_LONG_DAYS):
    """Web/app funnel features of identified, non-bot sessions."""
    snapshot = parse_date(snapshot_date)
    sessions = (_members_only(sessions_df)
                .where(~F.coalesce(F.col("is_bot"), F.lit(False)))
                .where(_window_filter("session_dt", snapshot, long_days)))
    in_short = _window_filter("session_dt", snapshot, short_days)
    purchased = F.coalesce(F.col("purchase_flag"), F.lit(False))
    carted = F.coalesce(F.col("add_to_cart_cnt"), F.lit(0)) > 0
    agg = sessions.groupBy("loyalty_id").agg(
        F.sum(F.when(in_short, 1).otherwise(0)).alias("web_sessions_30d"),
        F.sum(F.when(in_short, F.coalesce(F.col("product_views"), F.lit(0))).otherwise(0))
         .alias("web_product_views_30d"),
        F.sum(F.when(in_short, F.coalesce(F.col("add_to_cart_cnt"), F.lit(0))).otherwise(0))
         .alias("web_add_to_cart_30d"),
        F.sum(F.when(in_short & purchased, 1).otherwise(0)).alias("web_purchases_30d"),
        F.sum(F.when(in_short & carted, 1).otherwise(0)).alias("_cart_sessions_30d"),
        F.sum(F.when(in_short & carted & ~purchased, 1).otherwise(0)).alias("_abandoned_30d"),
        F.count(F.lit(1)).alias("_sessions_90d"),
        F.sum(F.when(purchased, 1).otherwise(0)).alias("_purchases_90d"),
        F.max(F.to_date(F.col("session_dt"))).alias("_last_visit"))
    return agg.select(
        "loyalty_id",
        F.col("web_sessions_30d").cast("int").alias("web_sessions_30d"),
        F.col("web_product_views_30d").cast("int").alias("web_product_views_30d"),
        F.col("web_add_to_cart_30d").cast("int").alias("web_add_to_cart_30d"),
        F.col("web_purchases_30d").cast("int").alias("web_purchases_30d"),
        F.when(F.col("_cart_sessions_30d") > 0, F.col("_abandoned_30d") / F.col("_cart_sessions_30d"))
         .alias("cart_abandon_rate_30d"),
        F.when(F.col("_sessions_90d") > 0, F.col("_purchases_90d") / F.col("_sessions_90d"))
         .alias("web_conversion_rate_90d"),
        F.datediff(_date_lit(snapshot), F.col("_last_visit")).cast("int").alias("days_since_last_web_visit"))


def loyalty_metrics(ledger_df, snapshot_date, days=LONG_WINDOW_DAYS):
    """Points balance at the snapshot, points redeemed and tier changes in the window.

    The balance is the running balance of the member's latest ledger event up to the
    snapshot (ledger rows are read for the window only, so members without an event for a
    year get no balance - CRM accepted that in RDE-1388; the 360 view falls back to 0).
    """
    snapshot = parse_date(snapshot_date)
    ledger = _members_only(ledger_df).where(_window_filter("event_dt", snapshot, days))
    order_key = F.struct(F.col("event_ts"), F.col("event_id"))
    agg = ledger.groupBy("loyalty_id").agg(
        max_by(F.col("running_points_balance"), order_key).alias("points_balance"),
        F.sum(F.when(F.col("event_type") == "REDEEM", F.abs(F.col("points"))).otherwise(0)).alias("_redeemed"),
        F.sum(F.when(F.col("event_type") == "TIER_CHANGE", 1).otherwise(0)).alias("_tier_changes"))
    return agg.select(
        "loyalty_id",
        F.greatest(F.col("points_balance").cast("bigint"), F.lit(0).cast("bigint")).alias("points_balance"),
        F.col("_redeemed").cast("bigint").alias("points_redeemed_365d"),
        F.col("_tier_changes").cast("int").alias("tier_changes_365d"))


EMPTY_MIX_SQL = "map({})".format(", ".join("'%s', 0D" % c for c in CHANNELS))

#: columns produced by the families, with the type used when a family is skipped
FAMILY_COLUMNS = collections.OrderedDict([
    ("channel_mix", "map<string,double>"), ("preferred_channel", "string"),
    ("category_share", "map<string,double>"), ("top_category_cd", "string"), ("distinct_categories_365d", "int"),
    ("avg_days_between_purchases", "double"), ("distinct_stores_365d", "int"), ("promo_purchase_ratio", "double"),
    ("return_rate_365d", "double"),
    ("web_sessions_30d", "int"), ("web_product_views_30d", "int"), ("web_add_to_cart_30d", "int"),
    ("web_purchases_30d", "int"), ("cart_abandon_rate_30d", "double"), ("web_conversion_rate_90d", "double"),
    ("days_since_last_web_visit", "int"),
    ("points_balance", "bigint"), ("points_redeemed_365d", "bigint"), ("tier_changes_365d", "int"),
])


def assemble_behavior_features(customers_df, parts):
    """Join the family frames (each keyed by loyalty_id) onto current members.

    Members without activity in any family are dropped; count features default to 0, rates
    stay NULL when they have no denominator, the channel mix defaults to all zeros.
    """
    active = None
    for part in parts:
        ids = part.select("loyalty_id")
        active = ids if active is None else active.union(ids)
    base = customers_df.select(F.col("customer_sk").cast("bigint").alias("customer_sk"), "loyalty_id")
    if active is not None:
        base = base.join(active.distinct(), "loyalty_id", "inner")
    frame = base
    for part in parts:
        frame = frame.join(part, "loyalty_id", "left")
    for name, data_type in FAMILY_COLUMNS.items():
        if name not in frame.columns:
            # family skipped (source outage) - typed NULLs, defaults applied below
            frame = frame.withColumn(name, F.lit(None).cast(data_type))
    zero_int = F.lit(0).cast("int")
    return frame.select(
        "customer_sk",
        "loyalty_id",
        F.coalesce(F.col("channel_mix"), F.expr(EMPTY_MIX_SQL)).alias("channel_mix"),
        "preferred_channel",
        "category_share",
        "top_category_cd",
        F.coalesce(F.col("distinct_categories_365d"), zero_int).alias("distinct_categories_365d"),
        F.coalesce(F.col("distinct_stores_365d"), zero_int).alias("distinct_stores_365d"),
        to_decimal(F.col("promo_purchase_ratio"), 7, 4).alias("promo_purchase_ratio"),
        to_decimal(F.col("return_rate_365d"), 7, 4).alias("return_rate_365d"),
        to_decimal(F.col("avg_days_between_purchases"), 10, 2).alias("avg_days_between_purchases"),
        F.coalesce(F.col("web_sessions_30d"), zero_int).alias("web_sessions_30d"),
        F.coalesce(F.col("web_product_views_30d"), zero_int).alias("web_product_views_30d"),
        F.coalesce(F.col("web_add_to_cart_30d"), zero_int).alias("web_add_to_cart_30d"),
        F.coalesce(F.col("web_purchases_30d"), zero_int).alias("web_purchases_30d"),
        to_decimal(F.col("cart_abandon_rate_30d"), 7, 4).alias("cart_abandon_rate_30d"),
        to_decimal(F.col("web_conversion_rate_90d"), 7, 4).alias("web_conversion_rate_90d"),
        "days_since_last_web_visit",
        "points_balance",
        F.coalesce(F.col("points_redeemed_365d"), F.lit(0).cast("bigint")).alias("points_redeemed_365d"),
        F.coalesce(F.col("tier_changes_365d"), zero_int).alias("tier_changes_365d"),
    )


# ---------------------------------------------------------------------------------------
# job
# ---------------------------------------------------------------------------------------
class CustomerBehaviorFeaturesJob(FeatureJob):
    """Daily channel, category, cadence, returns, web funnel and loyalty features."""

    job_name = "feat_customer_behavior"
    pipeline = "customer_360"
    input_tables = (Tables.FACT_SALES_LINE, Tables.FACT_RETURNS, Tables.FACT_WEB_SESSIONS,
                    Tables.FACT_LOYALTY_LEDGER, Tables.V_CUSTOMER_CURRENT, Tables.V_PRODUCT_CURRENT)
    output_tables = (Tables.FEAT_CUSTOMER_BEHAVIOR,)
    spark_profile = "large"

    feature_table = Tables.FEAT_CUSTOMER_BEHAVIOR
    feature_group = GROUP_CUSTOMER_BEHAVIOR
    partition_column = "snapshot_dt"
    cadence = CADENCE_DAILY
    key_columns = ("customer_sk",)

    #: families that may be switched off with --param skip_families=web,loyalty (source outages)
    OPTIONAL_FAMILIES = ("web", "loyalty", "returns")

    def __init__(self, spark, config, run_date, dry_run=False, params=None):
        super(CustomerBehaviorFeaturesJob, self).__init__(spark, config, run_date, dry_run=dry_run, params=params)
        self.family_rows = collections.OrderedDict()

    def windows(self):
        return collections.OrderedDict([
            ("long", self.int_setting("long_window_days", "behavior_long_window_days", LONG_WINDOW_DAYS)),
            ("web_short", self.int_setting("web_short_days", "web_short_days", WEB_SHORT_DAYS)),
            ("web_long", self.int_setting("web_long_days", "web_long_days", WEB_LONG_DAYS)),
        ])

    def skipped_families(self):
        skipped = [f.lower() for f in (self.param("skip_families", default=[], cast=list) or [])]
        unknown = [f for f in skipped if f not in self.OPTIONAL_FAMILIES]
        if unknown:
            self.logger.warning("Ignoring unknown skip_families %s (optional: %s)", unknown,
                                ", ".join(self.OPTIONAL_FAMILIES))
        return [f for f in skipped if f in self.OPTIONAL_FAMILIES]

    def _read_window(self, table, date_col, days, columns):
        snapshot = self.snapshot_date()
        return self.read_table(table, self.range_filter(date_col, self.lookback_start(days, snapshot), snapshot),
                               columns=columns)

    def build_features(self):
        snapshot = self.snapshot_date()
        windows = self.windows()
        skipped = self.skipped_families()
        if skipped:
            self.logger.warning("Behaviour families skipped for %s: %s (features default to 0/NULL)",
                                snapshot, ", ".join(skipped))
            self.add_metric("skipped_families", ",".join(skipped))

        lines = self.persist(self._read_window(Tables.FACT_SALES_LINE, "sale_dt", windows["long"], LINE_COLUMNS))
        products = self.read_table(Tables.V_PRODUCT_CURRENT, columns=["sku_id", "category_cd"])
        parts = [channel_mix(lines, self.spark), category_share(lines, products), purchase_cadence(lines)]
        if "returns" not in skipped:
            returns = self._read_window(Tables.FACT_RETURNS, "return_dt", windows["long"], RETURN_COLUMNS)
            parts.append(return_metrics(lines, returns))
        if "web" not in skipped:
            sessions = self._read_window(Tables.FACT_WEB_SESSIONS, "session_dt", windows["web_long"],
                                         SESSION_COLUMNS)
            parts.append(web_funnel_metrics(sessions, snapshot, windows["web_short"], windows["web_long"]))
        if "loyalty" not in skipped:
            ledger = self._read_window(Tables.FACT_LOYALTY_LEDGER, "event_dt", windows["long"], LEDGER_COLUMNS)
            parts.append(loyalty_metrics(ledger, snapshot, windows["long"]))

        customers = self.read_table(Tables.V_CUSTOMER_CURRENT, columns=["customer_sk", "loyalty_id"])
        features = assemble_behavior_features(customers, parts)
        mix = features.groupBy("preferred_channel").agg(F.count(F.lit(1)).alias("n")).collect()
        for row in mix:
            self.add_metric("preferred_channel.%s" % (row["preferred_channel"] or "NONE"), int(row["n"]))
        return features

    def metadata_extra(self):
        return collections.OrderedDict([("windows", self.windows()), ("channels", list(CHANNELS)),
                                        ("skipped_families", self.skipped_families())])


if __name__ == "__main__":
    import sys
    sys.exit(CustomerBehaviorFeaturesJob.main())
