"""
Daily RFM (recency / frequency / monetary) features per SynthRewards member.

``synth_features.customer_rfm_daily`` partition ``snapshot_dt`` = run date, one row per
current member (``synth_core.v_customer_current``) that bought in the lookback window or
was carried in the previous snapshot.

Definitions (agreed with CRM Analytics, RDE-611 / RDE-1302):

* purchase transaction - a ``fact_sales_txn`` row with a loyalty id that is not a return
  transaction; returns reduce ``monetary_*`` but are not purchases;
* ``recency_days`` - snapshot date minus the last purchase date (carried forward from the
  previous snapshot so members inactive for more than the lookback keep their recency);
* ``frequency_90d`` / ``frequency_365d`` - purchase transactions in the 90 / 365 days ending
  on the snapshot date;
* ``monetary_*`` - USD net amount (``net_amt_usd``) incl. returns; ``avg_basket_value_365d``
  only over purchases;
* scores - quintiles: cut points are the 20/40/60/80th percentiles (``approxQuantile``,
  relative error 0.001) over members with at least one purchase in 365 days; a value equal
  to a cut point falls into the lower bucket and recency is reversed (BR-11).  Same rule as
  ``common.business_rules.rfm_score``, expressed in Spark;
* segment - the R x FM grid of ``business_rules.rfm_segment`` (BR-12), also in
  sql/marts/mart_customer_360.hql.

Customer keys: ``fact_sales_txn.customer_sk`` is the SCD2 version valid at sale time, so the
metrics are grouped by ``loyalty_id`` and re-keyed to the *current* ``customer_sk``.
"""
import collections
import datetime

from pyspark.sql import functions as F

from store_analytics.common.business_rules import rfm_segment as rfm_segment_rule
from store_analytics.common.constants import RFM_SEGMENTS
from store_analytics.common.date_utils import format_date, parse_date
from store_analytics.common.table_registry import Tables
from store_analytics.features.feature_base import CADENCE_DAILY, FeatureJob
from store_analytics.features.feature_definitions import GROUP_CUSTOMER_RFM
from store_analytics.features.window_specs import max_by

DEFAULT_LOOKBACK_DAYS = 365
SHORT_WINDOW_DAYS = 90
QUANTILE_PROBABILITIES = (0.2, 0.4, 0.6, 0.8)
QUANTILE_RELATIVE_ERROR = 0.001

#: cut points used when the snapshot has no purchasing member at all (empty dev partitions);
#: roughly the FY2022 chain distribution
DEFAULT_THRESHOLDS = collections.OrderedDict([
    ("recency_days", [14.0, 35.0, 75.0, 160.0]),
    ("frequency_365d", [1.0, 3.0, 6.0, 14.0]),
    ("monetary_365d", [45.0, 160.0, 420.0, 1150.0]),
])

#: share of members in one segment above which the run logs a warning (threshold drift)
MAX_SEGMENT_SHARE = 0.6

TXN_COLUMNS = ["txn_id", "customer_sk", "loyalty_id", "sale_ts", "net_amt_usd", "is_return_txn", "sale_dt"]


# ---------------------------------------------------------------------------------------
# metric computation (also used by notebooks/analytics/rfm_segmentation_analysis)
# ---------------------------------------------------------------------------------------
def _date_lit(value):
    return F.lit(format_date(parse_date(value))).cast("date")


def prepare_transactions(txn_df, snapshot_date, lookback_days=DEFAULT_LOOKBACK_DAYS):
    """Member transactions inside the lookback window with a ``purchase_dt`` date column."""
    snapshot = parse_date(snapshot_date)
    start = snapshot - datetime.timedelta(days=int(lookback_days) - 1)
    date_col = F.to_date(F.col("sale_dt")) if "sale_dt" in txn_df.columns else F.to_date(F.col("sale_ts"))
    frame = txn_df.withColumn("purchase_dt", date_col)
    if "is_return_txn" not in frame.columns:
        frame = frame.withColumn("is_return_txn", F.col("net_amt_usd") < 0)
    return (frame
            .where(F.col("loyalty_id").isNotNull() & (F.trim(F.col("loyalty_id")) != ""))
            .where((F.col("purchase_dt") >= _date_lit(start)) & (F.col("purchase_dt") <= _date_lit(snapshot))))


def compute_rfm_metrics(txn_df, snapshot_date, lookback_days=DEFAULT_LOOKBACK_DAYS,
                        short_window_days=SHORT_WINDOW_DAYS):
    """RFM metrics per loyalty_id from ``fact_sales_txn`` rows.

    Returns customer_sk (latest SCD2 key seen in the window), loyalty_id, recency_days,
    frequency_90d, frequency_365d, monetary_90d, monetary_365d, avg_basket_value_365d,
    first_purchase_dt, last_purchase_dt.  ``frequency_365d`` means "in the lookback window".
    """
    snapshot = parse_date(snapshot_date)
    short_start = snapshot - datetime.timedelta(days=int(short_window_days) - 1)
    txns = prepare_transactions(txn_df, snapshot, lookback_days)
    is_purchase = ~F.coalesce(F.col("is_return_txn"), F.lit(False))
    in_short = F.col("purchase_dt") >= _date_lit(short_start)
    amount = F.coalesce(F.col("net_amt_usd").cast("decimal(18,2)"), F.lit(0).cast("decimal(18,2)"))
    order_ts = F.coalesce(F.col("sale_ts"), F.col("purchase_dt").cast("timestamp")) \
        if "sale_ts" in txns.columns else F.col("purchase_dt").cast("timestamp")

    metrics = txns.groupBy("loyalty_id").agg(
        max_by(F.col("customer_sk"), order_ts).alias("customer_sk"),
        F.max(F.when(is_purchase, F.col("purchase_dt"))).alias("last_purchase_dt"),
        F.min(F.when(is_purchase, F.col("purchase_dt"))).alias("first_purchase_dt"),
        F.countDistinct(F.when(is_purchase & in_short, F.col("txn_id"))).alias("frequency_90d"),
        F.countDistinct(F.when(is_purchase, F.col("txn_id"))).alias("frequency_365d"),
        F.sum(F.when(in_short, amount).otherwise(F.lit(0).cast("decimal(18,2)"))).alias("monetary_90d"),
        F.sum(amount).alias("monetary_365d"),
        F.sum(F.when(is_purchase, amount)).alias("_purchase_amt"),
    )
    return metrics.select(
        F.col("customer_sk").cast("bigint").alias("customer_sk"),
        "loyalty_id",
        F.datediff(_date_lit(snapshot), F.col("last_purchase_dt")).alias("recency_days"),
        F.col("frequency_90d").cast("int").alias("frequency_90d"),
        F.col("frequency_365d").cast("int").alias("frequency_365d"),
        F.col("monetary_90d").cast("decimal(18,2)").alias("monetary_90d"),
        F.col("monetary_365d").cast("decimal(18,2)").alias("monetary_365d"),
        F.when(F.col("frequency_365d") > 0, F.col("_purchase_amt") / F.col("frequency_365d"))
         .cast("decimal(18,2)").alias("avg_basket_value_365d"),
        "first_purchase_dt",
        "last_purchase_dt",
    )


def _ascending(cuts):
    """Force non-decreasing cut points (approxQuantile can wobble on heavy ties)."""
    fixed = []
    for value in cuts:
        value = float(value)
        fixed.append(max(value, fixed[-1]) if fixed else value)
    return fixed


def compute_score_thresholds(metrics_df, relative_error=QUANTILE_RELATIVE_ERROR,
                             probabilities=QUANTILE_PROBABILITIES, active_only=True):
    """Quintile cut points ``{metric: [p20, p40, p60, p80]}`` for the three RFM metrics.

    Computed over members with at least one purchase in the window (``active_only``) so the
    long tail of dormant members does not push every cut to zero.  Falls back to
    ``DEFAULT_THRESHOLDS`` per metric when there is nothing to compute on.
    """
    frame = metrics_df
    if active_only and "frequency_365d" in frame.columns:
        frame = frame.where(F.col("frequency_365d") > 0)
    columns = list(DEFAULT_THRESHOLDS)
    numeric = frame.select(*[F.col(c).cast("double").alias(c) for c in columns])
    thresholds = collections.OrderedDict()
    for column in columns:
        values = numeric.where(F.col(column).isNotNull()).approxQuantile(column, list(probabilities),
                                                                         float(relative_error))
        if not values or len(values) != len(probabilities):
            thresholds[column] = list(DEFAULT_THRESHOLDS[column])
        else:
            thresholds[column] = _ascending(values)
    return thresholds


def score_expression(column, cuts, higher_is_better=True):
    """Spark column implementing ``business_rules.rfm_score`` for fixed cut points."""
    value = F.col(column).cast("double")
    bucket = F.lit(1)
    for cut in cuts:
        bucket = bucket + F.when(value > F.lit(float(cut)), 1).otherwise(0)
    score = bucket if higher_is_better else F.lit(6) - bucket
    return F.when(value.isNull(), F.lit(1)).otherwise(score).cast("int")


def score_rfm(metrics_df, thresholds):
    """Add ``r_score``, ``f_score``, ``m_score`` (1..5) from the cut points.

    A member with no purchase in the window gets r_score 1 regardless of the carried
    recency - the cut points describe active members only.
    """
    for metric in DEFAULT_THRESHOLDS:
        cuts = thresholds.get(metric)
        if cuts is None or len(cuts) != 4:
            raise ValueError("thresholds for %s must have 4 cut points, got %r" % (metric, cuts))
    r_score = score_expression("recency_days", thresholds["recency_days"], higher_is_better=False)
    if "frequency_365d" in metrics_df.columns:
        r_score = F.when(F.coalesce(F.col("frequency_365d"), F.lit(0)) == 0, F.lit(1)).otherwise(r_score)
    return (metrics_df
            .withColumn("r_score", r_score.cast("int"))
            .withColumn("f_score", score_expression("frequency_365d", thresholds["frequency_365d"]))
            .withColumn("m_score", score_expression("monetary_365d", thresholds["monetary_365d"])))


def segment_expression(r_col="r_score", f_col="f_score", m_col="m_score"):
    """``business_rules.rfm_segment`` as a Spark CASE expression (BR-12)."""
    r = F.coalesce(F.col(r_col), F.lit(1))
    f = F.coalesce(F.col(f_col), F.lit(1))
    m = F.coalesce(F.col(m_col), F.lit(1))
    fm = F.floor((f + m + F.lit(1)) / F.lit(2))  # round half up of (f + m) / 2 on integers
    return (F.when((r >= 4) & (fm >= 4) & (r + fm >= 9), F.lit("CHAMPIONS"))
            .when((r >= 3) & (fm >= 4), F.lit("LOYAL"))
            .when((r >= 4) & (fm >= 2), F.lit("POTENTIAL_LOYALIST"))
            .when(r == 5, F.lit("NEW"))
            .when(r == 4, F.lit("PROMISING"))
            .when(r == 3, F.lit("NEED_ATTENTION"))
            .when(fm >= 3, F.lit("AT_RISK"))
            .when(r == 2, F.lit("HIBERNATING"))
            .otherwise(F.lit("LOST")))


def assign_rfm_segments(scored_df):
    """Add ``rfm_segment`` from the three scores."""
    return scored_df.withColumn("rfm_segment", segment_expression())


def segment_grid():
    """``{(r, f, m): segment}`` for all 125 score combinations (documentation and tests)."""
    grid = collections.OrderedDict()
    for r in range(1, 6):
        for f in range(1, 6):
            for m in range(1, 6):
                grid[(r, f, m)] = rfm_segment_rule(r, f, m)
    return grid


# ---------------------------------------------------------------------------------------
# history and customer attributes
# ---------------------------------------------------------------------------------------
def merge_with_history(metrics_df, customers_df, prior_df, snapshot_date, include_carried=True):
    """Re-key metrics to current members and carry purchase dates from the prior snapshot.

    * ``customers_df`` - v_customer_current (customer_sk, loyalty_id, enrollment_date); members
      that left the programme (deleted) drop out here;
    * ``prior_df`` - previous customer_rfm_daily partition (loyalty_id, first_purchase_dt,
      last_purchase_dt) or None; with ``include_carried`` its members stay in the snapshot with
      zero frequency/monetary;
    * tenure is measured from enrolment, or the first purchase when the CRM has no date.
    """
    snapshot = _date_lit(snapshot_date)
    metrics = metrics_df.withColumnRenamed("customer_sk", "_txn_customer_sk")
    if prior_df is not None:
        prior = prior_df.select("loyalty_id", F.col("first_purchase_dt").alias("_prior_first"),
                                F.col("last_purchase_dt").alias("_prior_last"))
        how = "full_outer" if include_carried else "left"
        merged = metrics.join(prior, "loyalty_id", how)
    else:
        merged = (metrics.withColumn("_prior_first", F.lit(None).cast("date"))
                  .withColumn("_prior_last", F.lit(None).cast("date")))
    customers = customers_df.select(F.col("customer_sk").cast("bigint").alias("customer_sk"), "loyalty_id",
                                    F.col("enrollment_date").cast("date").alias("_enrollment_date"))
    merged = merged.join(customers, "loyalty_id", "inner")

    first_dt = F.least(F.col("first_purchase_dt"), F.col("_prior_first"))
    last_dt = F.greatest(F.col("last_purchase_dt"), F.col("_prior_last"))
    zero_money = F.lit(0).cast("decimal(18,2)")
    return merged.select(
        "customer_sk",
        "loyalty_id",
        F.datediff(snapshot, last_dt).cast("int").alias("recency_days"),
        F.coalesce(F.col("frequency_90d"), F.lit(0)).cast("int").alias("frequency_90d"),
        F.coalesce(F.col("frequency_365d"), F.lit(0)).cast("int").alias("frequency_365d"),
        F.coalesce(F.col("monetary_90d"), zero_money).alias("monetary_90d"),
        F.coalesce(F.col("monetary_365d"), zero_money).alias("monetary_365d"),
        F.col("avg_basket_value_365d"),
        first_dt.alias("first_purchase_dt"),
        last_dt.alias("last_purchase_dt"),
        F.greatest(F.datediff(snapshot, F.coalesce(F.col("_enrollment_date"), first_dt)), F.lit(0))
         .cast("int").alias("tenure_days"),
    )


def segment_distribution(segmented_df):
    """``{segment: members}`` in RFM_SEGMENTS order (9 rows to the driver)."""
    counts = dict((row["rfm_segment"], row["n"]) for row in
                  segmented_df.groupBy("rfm_segment").agg(F.count(F.lit(1)).alias("n")).collect())
    return collections.OrderedDict((segment, int(counts.get(segment, 0))) for segment in RFM_SEGMENTS)


def check_segment_distribution(distribution, max_share=MAX_SEGMENT_SHARE):
    """Warnings for a degenerate segmentation (one segment above ``max_share`` of members)."""
    total = float(sum(distribution.values()))
    if not total:
        return ["no members scored"]
    warnings = []
    for segment, count in distribution.items():
        share = count / total
        if share > max_share:
            warnings.append("%s holds %.1f%% of members (limit %.0f%%) - check the score thresholds"
                            % (segment, 100.0 * share, 100.0 * max_share))
    return warnings


def segment_profile(segmented_df):
    """Members, mean recency and mean 365d spend per segment (for the metadata and the CRM deck)."""
    rows = (segmented_df.groupBy("rfm_segment")
            .agg(F.count(F.lit(1)).alias("members"),
                 F.avg("recency_days").alias("avg_recency_days"),
                 F.avg(F.col("monetary_365d").cast("double")).alias("avg_monetary_365d"),
                 F.avg("frequency_365d").alias("avg_frequency_365d"))
            .collect())
    by_segment = dict((row["rfm_segment"], row) for row in rows)
    profile = collections.OrderedDict()
    for segment in RFM_SEGMENTS:
        row = by_segment.get(segment)
        if row is None:
            continue
        profile[segment] = collections.OrderedDict([
            ("members", int(row["members"])),
            ("avg_recency_days", round(row["avg_recency_days"], 1) if row["avg_recency_days"] is not None else None),
            ("avg_monetary_365d", round(row["avg_monetary_365d"] or 0.0, 2)),
            ("avg_frequency_365d", round(row["avg_frequency_365d"] or 0.0, 2)),
        ])
    return profile


def segment_migration(prior_df, segmented_df):
    """``{(from_segment, to_segment): members}`` between the prior and the new snapshot.

    Members new to the snapshot appear with ``from_segment`` None; at most 90 rows reach
    the driver.
    """
    prior = prior_df.select("loyalty_id", F.col("rfm_segment").alias("_from"))
    moves = (segmented_df.select("loyalty_id", F.col("rfm_segment").alias("_to"))
             .join(prior, "loyalty_id", "left")
             .groupBy("_from", "_to").agg(F.count(F.lit(1)).alias("n")).collect())
    return collections.OrderedDict(((row["_from"], row["_to"]), int(row["n"])) for row in
                                   sorted(moves, key=lambda r: (str(r["_from"]), str(r["_to"]))))


#: moves CRM wants to see every morning (win-back and retention campaigns key off them)
WATCHED_MIGRATIONS = (("CHAMPIONS", "AT_RISK"), ("LOYAL", "AT_RISK"), ("CHAMPIONS", "NEED_ATTENTION"),
                      ("AT_RISK", "LOST"), ("HIBERNATING", "LOST"))


def migration_summary(migration):
    """Share of carried members that changed segment plus the watched moves."""
    carried = sum(n for (src, _), n in migration.items() if src is not None)
    changed = sum(n for (src, dst), n in migration.items() if src is not None and src != dst)
    summary = collections.OrderedDict([
        ("carried_members", carried),
        ("changed_members", changed),
        ("changed_pct", round(100.0 * changed / carried, 4) if carried else None),
        ("new_members", sum(n for (src, _), n in migration.items() if src is None)),
    ])
    for src, dst in WATCHED_MIGRATIONS:
        summary["%s_to_%s" % (src, dst)] = migration.get((src, dst), 0)
    return summary


def threshold_drift(previous, current, max_relative_change=0.25):
    """Messages for cut points that moved more than ``max_relative_change`` since the last run.

    Quintile cut points move a little every day; a large jump means the input changed
    (a late partition, a duplicated load), not the customers.
    """
    messages = []
    for metric, cuts in (current or {}).items():
        before = (previous or {}).get(metric)
        if not before or len(before) != len(cuts):
            continue
        for position, (old, new) in enumerate(zip(before, cuts), 1):
            base = max(abs(float(old)), 1.0)
            change = abs(float(new) - float(old)) / base
            if change > max_relative_change:
                messages.append("%s cut %d moved %.2f -> %.2f (%.0f%%)" % (metric, position, float(old), float(new),
                                                                          100.0 * change))
    return messages


# ---------------------------------------------------------------------------------------
# job
# ---------------------------------------------------------------------------------------
class CustomerRfmJob(FeatureJob):
    """Daily RFM scores and segments of SynthRewards members."""

    job_name = "feat_customer_rfm"
    pipeline = "customer_360"
    input_tables = (Tables.FACT_SALES_TXN, Tables.V_CUSTOMER_CURRENT, Tables.FEAT_CUSTOMER_RFM_DAILY)
    output_tables = (Tables.FEAT_CUSTOMER_RFM_DAILY,)
    spark_profile = "large"

    feature_table = Tables.FEAT_CUSTOMER_RFM_DAILY
    feature_group = GROUP_CUSTOMER_RFM
    partition_column = "snapshot_dt"
    cadence = CADENCE_DAILY
    key_columns = ("customer_sk",)

    def __init__(self, spark, config, run_date, dry_run=False, params=None):
        super(CustomerRfmJob, self).__init__(spark, config, run_date, dry_run=dry_run, params=params)
        self.thresholds = None
        self.distribution = None
        self.profile = None
        self.migration = None
        self.threshold_source = None
        self._prior = None
        self._backfill_date = None

    def snapshot_date(self):
        if self._backfill_date is not None:
            return self._backfill_date
        return super(CustomerRfmJob, self).snapshot_date()

    def lookback_days(self):
        return self.int_setting("lookback_days", "rfm_lookback_days", DEFAULT_LOOKBACK_DAYS)

    def load_transactions(self, lookback_days):
        snapshot = self.snapshot_date()
        start = self.lookback_start(lookback_days, snapshot)
        return self.read_table(Tables.FACT_SALES_TXN, self.range_filter("sale_dt", start, snapshot),
                               columns=TXN_COLUMNS)

    def load_prior_snapshot(self):
        """Previous day's partition (purchase dates carried forward), or None."""
        if not self.param("carry_forward", default=True, cast=bool):
            return None
        prior_dt = self.snapshot_date() - datetime.timedelta(days=1)
        prior = self.read_table(Tables.FEAT_CUSTOMER_RFM_DAILY, self.partition_filter("snapshot_dt", prior_dt),
                                columns=["loyalty_id", "first_purchase_dt", "last_purchase_dt", "rfm_segment"])
        if not prior.take(1):
            self.logger.warning("No %s partition for %s; first/last purchase dates restart from the %d day "
                                "window", Tables.FEAT_CUSTOMER_RFM_DAILY, prior_dt, self.lookback_days())
            self.add_metric("prior_snapshot_missing", 1)
            return None
        return prior

    def resolve_thresholds(self, combined):
        """Cut points: ``--param thresholds_json`` (replays), else computed from the snapshot."""
        override = self.param("thresholds_json")
        if override:
            import json
            parsed = json.loads(override)
            thresholds = collections.OrderedDict((k, _ascending(parsed[k])) for k in DEFAULT_THRESHOLDS)
            self.logger.info("Using RFM thresholds from --param thresholds_json")
            self.threshold_source = "parameter"
            return thresholds
        thresholds = compute_score_thresholds(combined)
        self.threshold_source = "computed"
        previous = (self.previous_metadata() or {}).get("extra", {}).get("thresholds")
        if previous:
            drift = threshold_drift(previous, thresholds,
                                    float(self.feature_setting("max_threshold_change", 0.25)))
            self.add_metric("threshold_drift_warnings", len(drift))
            for message in drift:
                self.logger.warning("RFM threshold drift: %s", message)
            if drift and self.feature_setting("pin_thresholds_on_drift", False):
                self.logger.warning("Re-using the previous snapshot's cut points (pin_thresholds_on_drift)")
                self.threshold_source = "pinned"
                return collections.OrderedDict((k, _ascending(previous[k])) for k in DEFAULT_THRESHOLDS)
        return thresholds

    def build_features(self):
        snapshot = self.snapshot_date()
        lookback = self.lookback_days()
        txns = self.load_transactions(lookback)
        metrics = compute_rfm_metrics(txns, snapshot, lookback_days=lookback)
        customers = self.read_table(Tables.V_CUSTOMER_CURRENT,
                                    columns=["customer_sk", "loyalty_id", "enrollment_date"])
        self._prior = self.load_prior_snapshot()
        combined = merge_with_history(metrics, customers, self._prior, snapshot,
                                      include_carried=self.param("include_carried", default=True, cast=bool))
        combined = self.persist(combined)

        self.thresholds = self.resolve_thresholds(combined)
        for metric, cuts in self.thresholds.items():
            self.logger.info("RFM cut points %s: %s", metric, ", ".join("%.2f" % c for c in cuts))
        segmented = assign_rfm_segments(score_rfm(combined, self.thresholds))

        self.distribution = segment_distribution(segmented)
        for segment, count in self.distribution.items():
            self.add_metric("segment.%s" % segment, count)
        for warning in check_segment_distribution(self.distribution):
            self.logger.warning("RFM distribution: %s", warning)
        self.profile = segment_profile(segmented)
        if self._prior is not None:
            self.migration = migration_summary(segment_migration(self._prior, segmented))
            self.logger.info("Segment migration vs %s: %s", snapshot - datetime.timedelta(days=1),
                             ", ".join("%s=%s" % item for item in self.migration.items()))
            self.add_metric("segment_changed_pct", self.migration["changed_pct"])
        return segmented

    def metadata_extra(self):
        return collections.OrderedDict([
            ("lookback_days", self.lookback_days()),
            ("thresholds", self.thresholds),
            ("threshold_source", self.threshold_source),
            ("segment_distribution", self.distribution),
            ("segment_profile", self.profile),
            ("segment_migration", self.migration),
        ])

    # ------------------------------------------------------------------ backfill
    def backfill_dates(self):
        """Dates of a ``--param backfill_start=YYYY-MM-DD`` run (inclusive, up to the snapshot)."""
        start = self.param("backfill_start", cast=datetime.date)
        if start is None:
            return []
        end = super(CustomerRfmJob, self).snapshot_date()
        if start > end:
            raise ValueError("backfill_start %s is after the snapshot %s" % (start, end))
        max_days = int(self.feature_setting("max_backfill_days", 400))
        days = (end - start).days + 1
        if days > max_days:
            raise ValueError("backfill of %d days exceeds features.customer_rfm.max_backfill_days=%d"
                             % (days, max_days))
        return [start + datetime.timedelta(days=offset) for offset in range(days)]

    def execute(self):
        """One snapshot, or a day-by-day backfill: each day carries the day before forward,
        so the days must run in order and cannot be parallelised."""
        dates = self.backfill_dates()
        if not dates:
            return super(CustomerRfmJob, self).execute()
        self.logger.info("RFM backfill of %d snapshot(s): %s .. %s", len(dates), dates[0], dates[-1])
        written, skipped = [], []
        for snapshot in dates:
            self._backfill_date = snapshot
            result = super(CustomerRfmJob, self).execute()
            self._release_persisted()
            if result.get("status"):
                skipped.append(str(snapshot))
            else:
                written.append(str(snapshot))
        self._backfill_date = None
        return collections.OrderedDict([("backfill_days", len(dates)), ("partitions_written", len(written)),
                                        ("partitions_skipped", ",".join(skipped) or None),
                                        ("partition", written[-1] if written else None)])


if __name__ == "__main__":
    import sys
    sys.exit(CustomerRfmJob.main())
