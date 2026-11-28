"""
Customer 360 -- daily snapshot of synth_mart.customer_360.

One row per current, not deleted SynthRewards member (synth_core.v_customer_current) with

* profile: age band, gender, region (address, else the preferred store's region), tier, tenure;
* the latest feature vector (synth_features.v_customer_features_latest: RFM, behaviour, LTV);
* champion model scores of the day (synth_mart.customer_model_scores): churn probability and
  band, top department propensity (``propensity``, with the legacy MLlib family as fallback);
* a marketing segment (:func:`derive_customer_segment`) and a next best action
  (:data:`NBA_RULES`, first matching rule wins).

Consent: customers without marketing consent always get ``NO_CONTACT``; customers contacted
by a CRM campaign in the last ``contact_suppression_days`` (CRM contact-history extract on
the landing zone) get ``RECENTLY_CONTACTED`` instead of a new marketing action.

``sql/marts/mart_customer_360.hql`` is the legacy Hive backfill path of the same table.  The
rules in this module are the reference; the CASE blocks of the HQL were aligned with them in
RDE-2102 -- change both together.  The snapshot is published to CRM by
reporting/jdbc_report_publisher.py (jdbc:reporting/crm.customer_360_extract).

History:
    2021-09  KM   Spark builder becomes primary (RDE-1352)
    2022-07  AS   legacy propensity fallback (RDE-1688)
    2023-03  HW   contact-history suppression, score coverage gate (RDE-1903)
    2023-09  HW   segment / NBA rules re-aligned with the HQL (RDE-2102)
"""
import collections
import datetime
import logging

from pyspark.sql import functions as F
from pyspark.sql import Window

from store_analytics.common.business_rules import DEFAULT_CHURN_BANDS
from store_analytics.common.constants import DEPARTMENTS, LOYALTY_TIERS, REGIONS, STATUS_PARTIAL
from store_analytics.common.date_utils import format_date, parse_date
from store_analytics.common.exceptions import DataQualityError, PartitionNotFoundError
from store_analytics.common.job_base import SparkJob
from store_analytics.common.table_registry import Tables

LOGGER = logging.getLogger(__name__)

CHURN_FAMILY = "churn"
PROPENSITY_FAMILY = "propensity"
PROPENSITY_LEGACY_FAMILY = "propensity_legacy"
#: lower number wins when a customer has scores from both propensity families
PROPENSITY_PRIORITY = collections.OrderedDict([(PROPENSITY_FAMILY, 1), (PROPENSITY_LEGACY_FAMILY, 2)])

DEFAULT_SCORE_LOOKBACK_DAYS = 3
DEFAULT_MAX_FEATURE_AGE_DAYS = 3
DEFAULT_MIN_SCORE_COVERAGE_PCT = 95.0
DEFAULT_CONTACT_SUPPRESSION_DAYS = 7
#: more customers than this changing segment overnight points at a scoring or feature incident
DEFAULT_MAX_SEGMENT_MOVED_PCT = 15.0
NBA_EXPORT_NAME = "customer_360_nba"
CONTACT_HISTORY_SOURCE = "hdfs:/data/synthmart/landing/crm_contact_history"

VIP_LTV_DECILE = 8
RETENTION_LTV_DECILE = 5
NEW_CUSTOMER_TENURE_DAYS = 90
TIER_NUDGE_POINTS = 5000
CROSS_SELL_MIN_SCORE = 0.5
CART_ABANDON_MIN_RATE = 0.6
CART_ABANDON_MIN_SESSIONS = 3

#: (segment, condition) -- first match wins; ``MASS`` otherwise.  Mirrored in mart_customer_360.hql.
SEGMENT_RULES = (
    ("VIP_AT_RISK", "rfm_segment IN ('CHAMPIONS', 'LOYAL') AND churn_risk_band IN ('HIGH', 'CRITICAL')"),
    ("VIP", "rfm_segment IN ('CHAMPIONS', 'LOYAL') AND coalesce(ltv_decile, 0) >= %d" % VIP_LTV_DECILE),
    ("LOYAL_CORE", "rfm_segment IN ('CHAMPIONS', 'LOYAL')"),
    ("GROWTH", "rfm_segment IN ('POTENTIAL_LOYALIST', 'PROMISING')"),
    ("NEW", "rfm_segment = 'NEW' OR coalesce(tenure_days, 0) < %d" % NEW_CUSTOMER_TENURE_DAYS),
    ("AT_RISK", "rfm_segment IN ('AT_RISK', 'NEED_ATTENTION')"),
    ("LAPSED", "rfm_segment IN ('HIBERNATING', 'LOST')"),
)
DEFAULT_SEGMENT = "MASS"

NbaRule = collections.namedtuple("NbaRule", "rule_id action condition description")

#: next best action rules, evaluated in order; ``action`` is a SQL expression (usually a literal)
NBA_RULES = (
    NbaRule("NBA01", "'NO_CONTACT'", "NOT marketing_opt_in",
            "no marketing consent: service messages only"),
    NbaRule("NBA02", "'RECENTLY_CONTACTED'", "recently_contacted",
            "a CRM campaign reached the customer within the suppression window"),
    NbaRule("NBA03", "'RETENTION_CALL'", "customer_segment = 'VIP_AT_RISK'",
            "valuable customer drifting away: store manager / care team call"),
    NbaRule("NBA04", "'RETENTION_OFFER'",
            "churn_risk_band IN ('HIGH', 'CRITICAL') AND coalesce(ltv_decile, 0) >= %d" % RETENTION_LTV_DECILE,
            "high churn risk with above-median value: personalised offer"),
    NbaRule("NBA05", "'WINBACK_COUPON'", "customer_segment = 'LAPSED'", "lapsed: win-back coupon"),
    NbaRule("NBA06", "'CART_RECOVERY'",
            "coalesce(cart_abandon_rate_30d, 0) >= %.2f AND coalesce(web_sessions_30d, 0) >= %d"
            % (CART_ABANDON_MIN_RATE, CART_ABANDON_MIN_SESSIONS),
            "frequent online cart abandonment: reminder journey"),
    NbaRule("NBA07", "'WELCOME_SERIES'", "customer_segment = 'NEW'", "new member onboarding journey"),
    NbaRule("NBA08", "'TIER_UPGRADE_NUDGE'",
            "loyalty_tier IN ('BASIC', 'SILVER') AND coalesce(points_balance, 0) >= %d" % TIER_NUDGE_POINTS,
            "points balance close to the next tier"),
    NbaRule("NBA09", "concat('CROSS_SELL_', upper(propensity_top_category))",
            "propensity_top_score >= %.2f AND propensity_top_category IS NOT NULL "
            "AND propensity_top_category <> coalesce(top_category_cd, '')" % CROSS_SELL_MIN_SCORE,
            "strong propensity for a department the customer does not buy most"),
    NbaRule("NBA10", "'APP_ADOPTION'", "NOT has_app AND preferred_channel = 'WEB'",
            "web shopper without the app"),
)
DEFAULT_ACTION = "NONE"

OUTPUT_COLUMNS = (
    "customer_sk", "loyalty_id", "customer_ref", "age_band", "gender_cd", "region_cd", "preferred_store_id",
    "loyalty_tier", "enrollment_date", "tenure_days", "rfm_segment", "r_score", "f_score", "m_score",
    "monetary_365d", "frequency_365d", "preferred_channel", "top_category_cd", "promo_purchase_ratio",
    "return_rate_365d", "web_conversion_rate_90d", "cart_abandon_rate_30d", "points_balance", "predicted_ltv_36m",
    "ltv_decile", "churn_score", "churn_risk_band", "propensity_top_category", "propensity_top_score",
    "customer_segment", "marketing_opt_in", "next_best_action", "load_ts", "snapshot_dt",
)

FEATURE_COLUMNS = (
    "customer_sk", "recency_days", "frequency_365d", "monetary_365d", "r_score", "f_score", "m_score",
    "rfm_segment", "tenure_days", "preferred_channel", "top_category_cd", "promo_purchase_ratio",
    "return_rate_365d", "web_sessions_30d", "cart_abandon_rate_30d", "web_conversion_rate_90d", "points_balance",
    "predicted_ltv_36m", "ltv_decile", "snapshot_dt",
)
PROFILE_COLUMNS = ("customer_sk", "loyalty_id", "customer_ref", "age_band", "gender_cd", "address",
                   "preferred_store_id", "loyalty_tier", "enrollment_date", "marketing_opt_in", "contact_channels",
                   "is_deleted")


# ---------------------------------------------------------------------------------------------------
# scores
# ---------------------------------------------------------------------------------------------------
def churn_band_expr(score_col="churn_score", bands=None):
    """Column version of business_rules.churn_risk_band for scores without a score_band."""
    table = sorted((bands or DEFAULT_CHURN_BANDS).items(), key=lambda item: float(item[1]), reverse=True)
    score = F.col(score_col)
    expression = None
    for name, lower in table:
        condition = score >= float(lower)
        expression = F.when(condition, F.lit(name)) if expression is None else expression.when(condition, F.lit(name))
    lowest = table[-1][0]
    return F.when(score.isNull(), F.lit(None).cast("string")).otherwise(expression.otherwise(F.lit(lowest)))


def _latest_per_customer(frame, order_cols):
    window = Window.partitionBy("customer_sk").orderBy(*order_cols)
    return frame.withColumn("_rn", F.row_number().over(window)).where(F.col("_rn") == 1).drop("_rn")


def latest_scores(scores_df, as_of, lookback_days=DEFAULT_SCORE_LOOKBACK_DAYS, bands=None):
    """Champion churn and propensity scores per customer as of ``as_of``.

    The newest ``score_dt`` within ``lookback_days`` wins (a skipped scoring day falls back to
    the previous one), then the latest ``scored_ts``.  Propensity: the department with the
    highest probability in ``score_details``; the ``propensity`` family beats
    ``propensity_legacy`` when both scored the customer.

    Returns customer_sk, churn_score, churn_risk_band, churn_score_dt, propensity_top_category,
    propensity_top_score, propensity_family.
    """
    as_of = parse_date(as_of)
    earliest = format_date(as_of - datetime.timedelta(days=max(int(lookback_days), 1) - 1))
    recent = (scores_df
              .where(F.col("score_dt").between(earliest, format_date(as_of)))
              .where(F.coalesce(F.col("is_champion"), F.lit(False))))

    churn = _latest_per_customer(
        recent.where(F.col("model_family") == CHURN_FAMILY)
              .select("customer_sk", F.col("score").cast("double").alias("churn_score"), "score_band", "score_dt",
                      "scored_ts"),
        [F.col("score_dt").desc(), F.col("scored_ts").desc()])
    churn = churn.select(
        "customer_sk", "churn_score",
        F.coalesce(F.col("score_band"), churn_band_expr("churn_score", bands)).alias("churn_risk_band"),
        F.col("score_dt").alias("churn_score_dt"))

    priority = F.lit(None).cast("int")
    for family, rank in PROPENSITY_PRIORITY.items():
        priority = F.when(F.col("model_family") == family, F.lit(rank)).otherwise(priority)
    exploded = (recent.where(F.col("model_family").isin(*PROPENSITY_PRIORITY.keys()))
                .select("customer_sk", "model_family", "score_dt", "scored_ts",
                        F.explode("score_details").alias("dept_name", "probability"))
                # score_details also carries diagnostics such as top_lift; keep department probabilities only
                .where(F.upper(F.col("dept_name")).isin(*DEPARTMENTS.values()))
                .withColumn("family_priority", priority))
    propensity = _latest_per_customer(
        exploded,
        [F.col("family_priority").asc(), F.col("score_dt").desc(), F.col("scored_ts").desc(),
         F.col("probability").desc(), F.col("dept_name").asc()])
    propensity = propensity.select("customer_sk",
                                   F.upper(F.col("dept_name")).alias("propensity_top_category"),
                                   F.col("probability").cast("double").alias("propensity_top_score"),
                                   F.col("model_family").alias("propensity_family"))
    return churn.join(propensity, "customer_sk", "full_outer")


# ---------------------------------------------------------------------------------------------------
# joining and rules
# ---------------------------------------------------------------------------------------------------
def join_customer_sources(customers, features, scores, stores, snapshot_dt):
    """Profile x features x scores, one row per current, not deleted customer."""
    snapshot_dt = format_date(parse_date(snapshot_dt))
    profile = customers
    if "is_deleted" in customers.columns:
        profile = profile.where(~F.coalesce(F.col("is_deleted"), F.lit(False)))
    profile = profile.select(
        "customer_sk", "loyalty_id", "customer_ref", "age_band", "gender_cd",
        F.col("address.region_cd").alias("address_region_cd"),
        "preferred_store_id", "loyalty_tier", "enrollment_date",
        F.coalesce(F.col("marketing_opt_in"), F.lit(False)).alias("marketing_opt_in"),
        F.coalesce(F.array_contains(F.col("contact_channels"), "APP"), F.lit(False)).alias("has_app"))
    feature_cols = [c for c in FEATURE_COLUMNS if c in features.columns]
    feats = features.select(*feature_cols)
    if "snapshot_dt" in feats.columns:
        feats = feats.withColumnRenamed("snapshot_dt", "feature_snapshot_dt")
    regions = F.broadcast(stores.select(F.col("store_id").alias("preferred_store_id"),
                                        F.col("region_cd").alias("store_region_cd")))
    joined = (profile
              .join(feats, "customer_sk", "left")
              .join(scores, "customer_sk", "left")
              .join(regions, "preferred_store_id", "left"))
    tenure = F.coalesce(F.col("tenure_days"), F.datediff(F.lit(snapshot_dt).cast("date"), F.col("enrollment_date")))
    return (joined
            .withColumn("region_cd", F.coalesce(F.col("address_region_cd"), F.col("store_region_cd"), F.lit("UNK")))
            .withColumn("tenure_days", tenure.cast("int"))
            .withColumn("rfm_segment", F.coalesce(F.col("rfm_segment"), F.lit("NEW")))
            .drop("address_region_cd", "store_region_cd"))


def rules_expression(rules, default):
    """Chain ``(value_sql, condition_sql)`` pairs into one CASE column, first match wins."""
    expression = None
    for value_sql, condition_sql in rules:
        condition = F.coalesce(F.expr("(%s)" % condition_sql), F.lit(False))
        value = F.expr(value_sql)
        expression = F.when(condition, value) if expression is None else expression.when(condition, value)
    if expression is None:
        return F.expr(default)
    return expression.otherwise(F.expr(default))


def derive_customer_segment(frame):
    """Marketing segment from RFM segment, churn band, LTV decile and tenure (SEGMENT_RULES)."""
    rules = [("'%s'" % segment, condition) for segment, condition in SEGMENT_RULES]
    return frame.withColumn("customer_segment", rules_expression(rules, "'%s'" % DEFAULT_SEGMENT))


def next_best_action(frame, rules=NBA_RULES):
    """Next best action (first matching NBA rule) plus the id of the rule that fired."""
    if "recently_contacted" not in frame.columns:
        frame = frame.withColumn("recently_contacted", F.lit(False))
    if "has_app" not in frame.columns:
        frame = frame.withColumn("has_app", F.lit(False))
    action = rules_expression([(rule.action, rule.condition) for rule in rules], "'%s'" % DEFAULT_ACTION)
    rule_id = rules_expression([("'%s'" % rule.rule_id, rule.condition) for rule in rules], "'DEFAULT'")
    return frame.withColumn("next_best_action", action).withColumn("nba_rule_id", rule_id)


def apply_contact_suppression(frame, contacts, snapshot_dt, suppression_days=DEFAULT_CONTACT_SUPPRESSION_DAYS):
    """Flag customers contacted by a marketing campaign within ``suppression_days``."""
    if contacts is None:
        return frame.withColumn("recently_contacted", F.lit(False))
    snapshot = parse_date(snapshot_dt)
    earliest = format_date(snapshot - datetime.timedelta(days=int(suppression_days)))
    recent = (contacts
              .where(F.to_date(F.col("contact_ts")) > F.lit(earliest).cast("date"))
              .where(F.to_date(F.col("contact_ts")) <= F.lit(format_date(snapshot)).cast("date"))
              .where(F.upper(F.coalesce(F.col("contact_type"), F.lit("MARKETING"))) == "MARKETING")
              .select(F.trim(F.col("loyalty_id")).alias("loyalty_id"))
              .distinct()
              .withColumn("recently_contacted", F.lit(True)))
    return (frame.join(recent, "loyalty_id", "left")
            .withColumn("recently_contacted", F.coalesce(F.col("recently_contacted"), F.lit(False))))


def finalize_rows(frame, snapshot_dt, load_ts=None):
    """Mart column order and types."""
    load_ts_col = F.lit(load_ts).cast("timestamp") if load_ts is not None else F.current_timestamp()
    return (frame
            .withColumn("monetary_365d", F.col("monetary_365d").cast("decimal(18,2)"))
            .withColumn("promo_purchase_ratio", F.col("promo_purchase_ratio").cast("decimal(7,4)"))
            .withColumn("return_rate_365d", F.col("return_rate_365d").cast("decimal(7,4)"))
            .withColumn("web_conversion_rate_90d", F.col("web_conversion_rate_90d").cast("decimal(7,4)"))
            .withColumn("cart_abandon_rate_30d", F.col("cart_abandon_rate_30d").cast("decimal(7,4)"))
            .withColumn("predicted_ltv_36m", F.col("predicted_ltv_36m").cast("decimal(18,2)"))
            .withColumn("churn_score", F.round(F.col("churn_score"), 6))
            .withColumn("propensity_top_score", F.round(F.col("propensity_top_score"), 6))
            .withColumn("load_ts", load_ts_col)
            .withColumn("snapshot_dt", F.lit(format_date(parse_date(snapshot_dt))))
            .select(*OUTPUT_COLUMNS))


def profile_anomalies(frame):
    """Counts of profile values the CRM extract should never deliver (logged, not fatal).

    Unknown loyalty tiers and regions end up in the "other" bucket of every dashboard; an
    UNKNOWN age band share above a few percent usually means birth dates were dropped by the
    CDC feed again (RDE-1588).
    """
    row = frame.agg(
        F.sum(F.when(~F.coalesce(F.col("loyalty_tier"), F.lit("")).isin(*LOYALTY_TIERS), 1).otherwise(0))
         .alias("unknown_tier"),
        F.sum(F.when(~F.col("region_cd").isin(*REGIONS.keys()), 1).otherwise(0)).alias("unknown_region"),
        F.sum(F.when(F.coalesce(F.col("age_band"), F.lit("UNKNOWN")) == "UNKNOWN", 1).otherwise(0))
         .alias("unknown_age"),
        F.sum(F.when(F.col("preferred_store_id").isNull(), 1).otherwise(0)).alias("no_store"),
        F.sum(F.when(F.col("enrollment_date") > F.current_date(), 1).otherwise(0)).alias("future_enrollment"),
    ).collect()[0]
    return collections.OrderedDict((name, int(row[name] or 0)) for name in
                                   ("unknown_tier", "unknown_region", "unknown_age", "no_store", "future_enrollment"))


def segment_migration(current, previous):
    """from_segment x to_segment counts between the previous and the current snapshot.

    Customers only in the current snapshot come from ``(ENTERED)``, customers that dropped
    out (deleted, merged by the CRM dedup) go to ``(LEFT)``.  ``action_changed`` counts the
    customers of a cell whose next best action changed overnight.
    """
    prev = previous.select("customer_sk", F.col("customer_segment").alias("from_segment"),
                           F.col("next_best_action").alias("previous_action"))
    cur = current.select("customer_sk", F.col("customer_segment").alias("to_segment"), "next_best_action")
    joined = prev.join(cur, "customer_sk", "full_outer")
    changed = (F.col("previous_action").isNotNull() & F.col("next_best_action").isNotNull()
               & (F.col("previous_action") != F.col("next_best_action")))
    return (joined
            .groupBy(F.coalesce(F.col("from_segment"), F.lit("(ENTERED)")).alias("from_segment"),
                     F.coalesce(F.col("to_segment"), F.lit("(LEFT)")).alias("to_segment"))
            .agg(F.count(F.lit(1)).alias("customers"),
                 F.sum(F.when(changed, 1).otherwise(0)).alias("action_changed")))


def migration_summary(rows):
    """Totals of :func:`segment_migration` rows (collected, at most ~100 cells)."""
    stayed = moved = entered = left = changed = 0
    for row in rows:
        count = int(row["customers"])
        changed += int(row["action_changed"] or 0)
        if row["from_segment"] == "(ENTERED)":
            entered += count
        elif row["to_segment"] == "(LEFT)":
            left += count
        elif row["from_segment"] == row["to_segment"]:
            stayed += count
        else:
            moved += count
    both = stayed + moved
    return collections.OrderedDict([
        ("customers_stayed", stayed), ("customers_moved", moved), ("customers_entered", entered),
        ("customers_left", left),
        ("segment_moved_pct", round(100.0 * moved / both, 2) if both else 0.0),
        ("action_changed_pct", round(100.0 * changed / both, 2) if both else 0.0),
    ])


def nba_summary(frame):
    """region x segment x action counts with the median churn score -- CRM campaign planning extract."""
    return (frame.groupBy("region_cd", "customer_segment", "next_best_action", "nba_rule_id")
            .agg(F.count(F.lit(1)).alias("customers"),
                 F.sum(F.when(F.col("marketing_opt_in"), 1).otherwise(0)).alias("opted_in"),
                 F.round(F.expr("percentile_approx(churn_score, 0.5)"), 4).alias("median_churn_score"),
                 F.round(F.avg(F.col("predicted_ltv_36m").cast("double")), 2).alias("avg_predicted_ltv_36m"))
            .orderBy("region_cd", "customer_segment", "next_best_action"))


def profile_counts(frame):
    """segment x action counts (logged and kept as metrics)."""
    return dict(((row["customer_segment"], row["next_best_action"]), row["count"]) for row in
                frame.groupBy("customer_segment", "next_best_action").count().collect())


# ---------------------------------------------------------------------------------------------------
# job
# ---------------------------------------------------------------------------------------------------
class Customer360BuildJob(SparkJob):
    """Build the daily customer 360 snapshot with segment and next best action."""

    job_name = "mart_customer_360"
    pipeline = "customer_360"
    input_tables = (
        Tables.V_CUSTOMER_CURRENT,
        Tables.V_CUSTOMER_FEATURES_LATEST,
        Tables.MART_CUSTOMER_MODEL_SCORES,
        Tables.DIM_STORE,
        Tables.MART_CUSTOMER_360,
    )
    output_tables = (Tables.MART_CUSTOMER_360,)
    input_sources = (CONTACT_HISTORY_SOURCE,)
    output_paths = ("hdfs:/data/synthmart/exports/customer_360_nba",)
    spark_profile = "large"

    def _cfg(self, name, default, cast):
        value = self.param(name)
        if value in (None, ""):
            value = self.config.get("customer_360.%s" % name, default)
        return cast(value)

    def settings(self):
        return {
            "score_lookback_days": self._cfg("score_lookback_days", DEFAULT_SCORE_LOOKBACK_DAYS, int),
            "max_feature_age_days": self._cfg("max_feature_age_days", DEFAULT_MAX_FEATURE_AGE_DAYS, int),
            "min_score_coverage_pct": self._cfg("min_score_coverage_pct", DEFAULT_MIN_SCORE_COVERAGE_PCT, float),
            "contact_suppression_days": self._cfg("contact_suppression_days", DEFAULT_CONTACT_SUPPRESSION_DAYS, int),
            "max_segment_moved_pct": self._cfg("max_segment_moved_pct", DEFAULT_MAX_SEGMENT_MOVED_PCT, float),
            "export_nba_summary": bool(self.param("export_nba_summary", True, cast=bool)),
            "use_contact_history": bool(self.param("use_contact_history",
                                                   self.config.get("customer_360.use_contact_history", True),
                                                   cast=bool)),
        }

    def churn_bands(self):
        bands = self.config.get("models.churn_gbt.score_bands")
        return dict(bands) if bands else None

    # ---------------------------------------------------------------------------------- inputs
    def load_features(self, settings):
        features = self.read_table(Tables.V_CUSTOMER_FEATURES_LATEST)
        latest = features.agg(F.max("snapshot_dt").alias("latest")).collect()[0]["latest"]
        if latest is None:
            raise PartitionNotFoundError("v_customer_features_latest is empty", table=Tables.V_CUSTOMER_FEATURES_LATEST)
        age = (self.run_date - parse_date(latest)).days
        self.add_metric("feature_snapshot_dt", str(latest))
        self.add_metric("feature_age_days", age)
        if age > settings["max_feature_age_days"]:
            raise DataQualityError("customer features are %d day(s) old (snapshot %s, limit %d) -- did "
                                   "feat_customer_rfm / feat_customer_behavior run?"
                                   % (age, latest, settings["max_feature_age_days"]),
                                   rule_id="C360_FEATURE_FRESHNESS")
        return features

    def load_scores(self, settings):
        start = self.run_date - datetime.timedelta(days=settings["score_lookback_days"] - 1)
        scores = self.read_table(Tables.MART_CUSTOMER_MODEL_SCORES,
                                 self.partition_range_filter("score_dt", start, self.run_date),
                                 columns=["customer_sk", "model_family", "score", "score_band", "score_details",
                                          "is_champion", "scored_ts", "score_dt"])
        return latest_scores(scores, self.run_date, settings["score_lookback_days"], self.churn_bands())

    def contact_history_path(self):
        configured = self.config.get("customer_360.contact_history_path")
        if configured:
            return configured
        if self.paths is None:
            return None
        return self.paths.landing_dir("crm_contact_history", self.run_date)

    def load_contact_history(self, settings):
        """CRM contact-history extract (pipe delimited: loyalty_id|campaign_id|contact_ts|channel|contact_type).

        Not a Hive table -- CRM pushes the file with the customer CDC.  Missing file = no
        suppression (logged, counted), not a failure: consent is enforced by NO_CONTACT anyway.
        """
        if not settings["use_contact_history"]:
            return None
        path = self.contact_history_path()
        if not path:
            return None
        try:
            contacts = (self.spark.read
                        .option("sep", "|").option("header", "true")
                        .csv(path)
                        .select("loyalty_id", "contact_ts", "contact_type"))
            contacts.take(1)
        except Exception as exc:  # pylint: disable=broad-except
            self.logger.warning("No CRM contact history at %s (%s); contact suppression skipped", path,
                                str(exc).splitlines()[0] if str(exc) else type(exc).__name__)
            self.add_metric("contact_history_missing", 1)
            return None
        return contacts

    # ---------------------------------------------------------------------------------- execute
    def execute(self):
        settings = self.settings()
        customers = self.read_table(Tables.V_CUSTOMER_CURRENT, columns=list(PROFILE_COLUMNS))
        features = self.load_features(settings)
        scores = self.load_scores(settings)
        stores = self.read_table(Tables.DIM_STORE, columns=["store_id", "region_cd"])

        joined = join_customer_sources(customers, features, scores, stores, self.run_date)
        joined = derive_customer_segment(joined)
        joined = apply_contact_suppression(joined, self.load_contact_history(settings), self.run_date,
                                           settings["contact_suppression_days"])
        joined = self.persist(next_best_action(joined))

        quality = self.check_quality(joined, settings)
        anomalies = profile_anomalies(joined)
        for name, count in anomalies.items():
            if count:
                self.logger.warning("customer 360 profile check %s: %d customer(s)", name, count)
            quality["profile_%s" % name] = count
        # previous snapshot first: the write below may replace a partition we would read
        migration = self.compare_with_previous(joined)
        output = finalize_rows(joined, self.run_date)
        self.write_table(output, Tables.MART_CUSTOMER_360)
        if settings["export_nba_summary"]:
            self.write_export(nba_summary(joined), "nba_summary")

        counts = profile_counts(joined)
        for (segment, action), count in sorted(counts.items()):
            self.logger.info("segment=%-12s action=%-28s customers=%d", segment, action, count)
        metrics = collections.OrderedDict(quality)
        metrics["segments"] = len(set(segment for segment, _ in counts))
        metrics["no_contact"] = sum(c for (s, a), c in counts.items() if a == "NO_CONTACT")
        metrics["recently_contacted"] = sum(c for (s, a), c in counts.items() if a == "RECENTLY_CONTACTED")
        metrics["actionable"] = sum(c for (s, a), c in counts.items()
                                    if a not in ("NO_CONTACT", "RECENTLY_CONTACTED", DEFAULT_ACTION))
        metrics.update(migration or {})
        reasons = []
        if quality["churn_coverage_pct"] < settings["min_score_coverage_pct"]:
            reasons.append("churn score coverage %.2f%% below %.1f%%" % (
                quality["churn_coverage_pct"], settings["min_score_coverage_pct"]))
        if migration and migration["segment_moved_pct"] > settings["max_segment_moved_pct"]:
            reasons.append("%.2f%% of customers changed segment since the previous snapshot (limit %.1f%%)" % (
                migration["segment_moved_pct"], settings["max_segment_moved_pct"]))
        if reasons:
            metrics["status"] = STATUS_PARTIAL
            metrics["partial_reason"] = "; ".join(reasons)
        return metrics

    def compare_with_previous(self, joined):
        """Segment migration against the snapshot of the previous day (None on the first run)."""
        previous_dt = format_date(self.run_date - datetime.timedelta(days=1))
        previous = self.read_table(Tables.MART_CUSTOMER_360, self.partition_filter("snapshot_dt", previous_dt),
                                   columns=["customer_sk", "customer_segment", "next_best_action"])
        rows = segment_migration(joined, previous).collect()
        summary = migration_summary(rows)
        if not (summary["customers_stayed"] or summary["customers_moved"] or summary["customers_left"]):
            self.logger.info("No customer 360 snapshot for %s; segment migration not checked", previous_dt)
            return None
        for row in sorted(rows, key=lambda r: -int(r["customers"]))[:15]:
            if row["from_segment"] != row["to_segment"]:
                self.logger.info("segment %-12s -> %-12s customers=%d", row["from_segment"], row["to_segment"],
                                 row["customers"])
        return summary

    def write_export(self, df, name):
        """CSV extract under /data/synthmart/exports/customer_360_nba/<yyyymmdd>/<name>/."""
        if self.paths is None:
            return None
        path = "%s/%s" % (self.paths.export_dir(NBA_EXPORT_NAME, self.run_date), name)
        if self.dry_run:
            self.logger.info("[dry-run] not writing %s", path)
            return path
        df.coalesce(1).write.mode("overwrite").option("header", "true").csv(self.paths.qualify(path))
        return path

    def check_quality(self, joined, settings):
        """Uniqueness and score coverage of the snapshot (raises on duplicates)."""
        stats = joined.agg(
            F.count(F.lit(1)).alias("rows"),
            F.countDistinct("customer_sk").alias("customers"),
            F.sum(F.when(F.col("churn_score").isNotNull(), 1).otherwise(0)).alias("churn_scored"),
            F.sum(F.when(F.col("propensity_top_score").isNotNull(), 1).otherwise(0)).alias("propensity_scored"),
            F.sum(F.when(F.col("propensity_family") == PROPENSITY_LEGACY_FAMILY, 1).otherwise(0)).alias("legacy"),
            F.sum(F.when(F.col("feature_snapshot_dt").isNull(), 1).otherwise(0)).alias("no_features"),
        ).collect()[0]
        rows = int(stats["rows"] or 0)
        if rows == 0:
            raise DataQualityError("customer 360 snapshot would be empty", rule_id="C360_EMPTY")
        if rows != int(stats["customers"]):
            raise DataQualityError("customer 360 has %d rows for %d customers (duplicate customer_sk from a "
                                   "source join)" % (rows, stats["customers"]), rule_id="C360_UNIQUE_CUSTOMER")
        churn_pct = round(100.0 * int(stats["churn_scored"] or 0) / rows, 2)
        propensity_pct = round(100.0 * int(stats["propensity_scored"] or 0) / rows, 2)
        if churn_pct < settings["min_score_coverage_pct"]:
            self.logger.warning("Only %.2f%% of customers have a churn score for %s", churn_pct, self.run_date_str)
        if int(stats["legacy"] or 0):
            self.logger.warning("%d customer(s) fell back to the legacy MLlib propensity model", stats["legacy"])
        return collections.OrderedDict([
            ("customers", rows),
            ("churn_coverage_pct", churn_pct),
            ("propensity_coverage_pct", propensity_pct),
            ("propensity_legacy_fallback", int(stats["legacy"] or 0)),
            ("customers_without_features", int(stats["no_features"] or 0)),
        ])


if __name__ == "__main__":
    import sys
    sys.exit(Customer360BuildJob.main())
