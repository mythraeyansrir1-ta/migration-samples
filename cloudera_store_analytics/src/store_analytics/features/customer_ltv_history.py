"""
Monthly customer lifetime value history.

Writes ``synth_features.customer_ltv_history`` (partition ``snapshot_month`` = 'YYYY-MM'): one
row per loyalty customer and month from the month of the first purchase, with cumulative and
trailing-12-month spend and margin, a 36-month LTV estimate, the LTV decile and the churn
label used to train the churn model (scoring/champion_challenger.py reads it as labels).

Modes (``--param mode=...``)
----------------------------
``incremental`` (default, monthly on the 2nd from wf_features_scoring_daily)
    Builds the last completed month M from the published snapshot M-1 (cumulative values,
    months_active, cohort) plus 12 months of transactions, and finalises the churn label of
    the snapshots whose 90-day label window closed since the previous run.  When snapshot
    M-1 is missing it falls back to the full-history computation for M.
``rebuild`` (heavy_jobs.yaml ``customer_ltv_rebuild``, monthly on the weekend after period end)
    Recomputes the snapshots ``start_date`` .. ``end_date`` (default: the last
    ``rebuild_months`` = 60 months) from the full transaction history since
    ``history_start``: dense customer x month grid, window functions for the cumulative and
    trailing metrics, churn labels from the following transactions.  40M customers x 60
    months = 2.4B grid rows over ~7B transactions, 20-26 h on the heavy profile.  Snapshots
    are written in batches of ``write_batch_months`` from the persisted grid.

Definitions
-----------
* activity: fact_sales_txn of loyalty customers (anonymous transactions have no loyalty_id);
  returns are netted into amounts but do not count as transactions; margins are converted
  to USD with the transaction's net_amt_usd / net_amt ratio (fact_sales_txn carries margin in
  store currency);
* customers are keyed by the *current* customer_sk of v_customer_current (the fact rows carry
  the SCD2 version key at sale time); deleted customers drop out of the history;
* months_active = cumulative number of months with a purchase; cohort_month = month of the
  first purchase;
* churn_flag_next_90d = no purchase within 90 days after the snapshot month end (business
  rule ``churn_inactivity_days`` is 120 for scoring - the label window is the model's
  prediction horizon, agreed with Data Science in RDE-1650); NULL while the window is open,
  FALSE as soon as a purchase inside the window is seen;
* predicted_ltv_36m = max(trailing 12m margin, 0) / 12 * sum_{m=1..36} (r_seg * d)^m, with d the
  monthly discount factor for 10 % a year and r_seg the monthly retention of the activity
  segment (min(trailing_12m_txn_cnt, 12) in 1-3, 4-6, 7-9, 10-12); constants re-fitted in
  RDE-2066 (Jupyter_Notebooks/modeling/ltv_model_calibration);
* ltv_decile = NTILE(10) by predicted_ltv_36m within the snapshot over customers with a
  positive prediction (10 = highest value), NULL otherwise.

``compat_mode=true`` additionally runs the legacy RDD implementation
(features/rdd_legacy_features.py) for the newest snapshot and logs how often its exact
decile cut-offs agree with the DataFrame deciles - kept for the Finance reconciliation.
"""
import collections
import datetime
import logging

from pyspark import StorageLevel
from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType, IntegerType

from store_analytics.common.constants import STATUS_PARTIAL
from store_analytics.common.dataframe_utils import add_audit_columns, assert_columns
from store_analytics.common.date_utils import (
    add_months,
    format_date,
    is_month_end,
    month_end,
    month_id,
    month_ids_between,
    month_start,
    parse_date,
    parse_month_id,
)
from store_analytics.common.exceptions import ConfigError, DataQualityError
from store_analytics.common.job_base import SparkJob
from store_analytics.common.logging_utils import Timer
from store_analytics.common.table_registry import Tables

LOG = logging.getLogger(__name__)

HEAVY_JOB_KEY = "customer_ltv_rebuild"

DEFAULTS = collections.OrderedDict([
    ("mode", "incremental"),
    ("rebuild_months", 60),
    ("history_start", "2019-02-01"),
    ("churn_window_days", 90),
    ("ltv_horizon_months", 36),
    ("annual_discount_rate", 0.10),
    ("decile_buckets", 10),
    ("write_batch_months", 6),
    ("trailing_months", 12),
    ("compat_mode", False),
    ("min_customers", 1),
    ("max_customer_drop_pct", 2.0),
])

#: activity segment -> (min, max of min(trailing_12m_txn_cnt, 12), monthly retention); RDE-2066
RETENTION_BY_SEGMENT = collections.OrderedDict([
    ("A_01_03", (1, 3, 0.9118)),
    ("B_04_06", (4, 6, 0.9512)),
    ("C_07_09", (7, 9, 0.9719)),
    ("D_10_12", (10, 12, 0.9862)),
])

OUTPUT_COLUMNS = (
    "customer_sk", "loyalty_id", "cohort_month", "months_active", "months_since_first_purchase",
    "cumulative_net_amt", "cumulative_margin_amt", "trailing_12m_net_amt", "trailing_12m_margin_amt",
    "trailing_12m_txn_cnt", "predicted_ltv_36m", "ltv_decile", "churn_flag_next_90d", "load_ts", "snapshot_month",
)

TXN_COLUMNS = ("txn_id", "loyalty_id", "sale_dt", "net_amt", "net_amt_usd", "margin_amt", "is_return_txn")
CUSTOMER_COLUMNS = ("customer_sk", "loyalty_id")
ACTIVITY_COLUMNS = ("loyalty_id", "activity_month", "txn_cnt", "net_amt_usd", "margin_amt_usd", "first_txn_dt",
                    "last_txn_dt")

MONEY = DecimalType(18, 2)


# =======================================================================================
# LTV heuristic and deciles (also used by the calibration notebook)
# =======================================================================================
def monthly_discount_factor(annual_rate):
    """Monthly factor d with (1 + annual_rate) ** -1 = d ** 12."""
    return (1.0 + float(annual_rate)) ** (-1.0 / 12.0)


def ltv_multiplier(monthly_retention, discount_factor, horizon_months):
    """sum_{m=1..H} (r * d)^m - expected discounted months of margin over the horizon."""
    q = float(monthly_retention) * float(discount_factor)
    horizon = int(horizon_months)
    if abs(1.0 - q) < 1e-12:
        return float(horizon)
    return q * (1.0 - q ** horizon) / (1.0 - q)


def segment_multipliers(horizon_months=36, annual_discount_rate=0.10, retention=None):
    """[(lower, upper, multiplier)] per activity segment for the column expression."""
    delta = monthly_discount_factor(annual_discount_rate)
    segments = retention or RETENTION_BY_SEGMENT
    return [(low, high, ltv_multiplier(rate, delta, horizon_months)) for low, high, rate in segments.values()]


def predict_ltv_heuristic(df, horizon_months=36, annual_discount_rate=0.10, retention=None,
                          margin_col="trailing_12m_margin_amt", txn_col="trailing_12m_txn_cnt",
                          output_col="predicted_ltv_36m"):
    """Add ``predicted_ltv_36m`` (DECIMAL(18,2)) from trailing margin and activity segment.

    Customers without a transaction in the trailing 12 months (segment undefined) get 0.00;
    a negative trailing margin (returns exceeding purchases) is floored at 0.
    """
    assert_columns(df, (margin_col, txn_col))
    activity = F.least(F.coalesce(F.col(txn_col), F.lit(0)), F.lit(12))
    multiplier = None
    for low, high, factor in segment_multipliers(horizon_months, annual_discount_rate, retention):
        condition = (activity >= low) & (activity <= high)
        multiplier = F.when(condition, F.lit(factor)) if multiplier is None \
            else multiplier.when(condition, F.lit(factor))
    multiplier = multiplier.otherwise(F.lit(0.0))
    monthly_margin = F.greatest(F.coalesce(F.col(margin_col).cast("double"), F.lit(0.0)), F.lit(0.0)) / F.lit(12.0)
    return df.withColumn(output_col, F.round(monthly_margin * multiplier, 2).cast(MONEY))


def assign_ltv_deciles(df, value_col="predicted_ltv_36m", partition_cols=("snapshot_month",), buckets=10,
                       output_col="ltv_decile"):
    """NTILE(``buckets``) by ``value_col`` ascending (10 = highest) per snapshot.

    Only rows with a positive value are ranked; the others get NULL so that the large group
    of lapsed customers (prediction 0) does not fill the bottom deciles with ties.
    Partition columns missing from the frame are ignored (a single snapshot in a notebook).
    """
    assert_columns(df, (value_col,))
    partitions = [c for c in partition_cols if c in df.columns]
    window = Window.partitionBy(*partitions).orderBy(F.col(value_col).asc()) if partitions \
        else Window.orderBy(F.col(value_col).asc())
    positive = F.coalesce(F.col(value_col), F.lit(0)) > 0
    ranked = df.where(positive).withColumn(output_col, F.ntile(int(buckets)).over(window).cast(IntegerType()))
    unranked = df.where(~positive).withColumn(output_col, F.lit(None).cast(IntegerType()))
    return ranked.unionByName(unranked)


# =======================================================================================
# activity, grid and metrics
# =======================================================================================
def monthly_customer_activity(txn_df, customers_df):
    """Per current customer and month: txn_cnt, net/margin in USD, first/last purchase date.

    ``customers_df`` maps loyalty_id -> current customer_sk (v_customer_current).
    """
    assert_columns(txn_df, TXN_COLUMNS)
    assert_columns(customers_df, CUSTOMER_COLUMNS)
    txns = txn_df.where(F.col("loyalty_id").isNotNull() & (F.trim(F.col("loyalty_id")) != ""))
    is_return = F.coalesce(F.col("is_return_txn"), F.lit(False))
    net_local = F.col("net_amt").cast("double")
    fx_ratio = F.when(net_local.isNull() | (net_local == 0), F.lit(1.0)) \
                .otherwise(F.col("net_amt_usd").cast("double") / net_local)
    sale_date = F.to_date(F.col("sale_dt"))
    activity = (txns.withColumn("activity_month", F.date_format(sale_date, "yyyy-MM"))
                    .withColumn("margin_usd", F.col("margin_amt").cast("double") * fx_ratio)
                    .withColumn("purchase_dt", F.when(~is_return, sale_date))
                    .groupBy("loyalty_id", "activity_month")
                    .agg(F.countDistinct(F.when(~is_return, F.col("txn_id"))).alias("txn_cnt"),
                         F.sum(F.col("net_amt_usd").cast("double")).alias("net_amt_usd"),
                         F.sum("margin_usd").alias("margin_amt_usd"),
                         F.min("purchase_dt").alias("first_txn_dt"),
                         F.max("purchase_dt").alias("last_txn_dt")))
    current = customers_df.select("customer_sk", "loyalty_id").dropDuplicates(["loyalty_id"])
    return activity.join(current, "loyalty_id", "inner")


def first_purchase_months(activity_df):
    """customer_sk, loyalty_id -> cohort_month (first month with a purchase)."""
    return (activity_df.where(F.col("txn_cnt") > 0)
                       .groupBy("customer_sk", "loyalty_id")
                       .agg(F.min("activity_month").alias("cohort_month")))


def build_customer_month_grid(cohorts_df, last_month):
    """Dense customer x month rows from each customer's cohort_month to ``last_month``.

    ``sequence`` over month starts with a one-month interval (Spark 2.4) and ``explode``;
    customers whose cohort is after ``last_month`` produce no rows.
    """
    last_start = format_date(month_start(parse_month_id(last_month)))
    cohort_start = F.to_date(F.concat(F.col("cohort_month"), F.lit("-01")))
    grid = (cohorts_df.where(F.col("cohort_month") <= last_month)
                      .withColumn("_month_start",
                                  F.explode(F.expr("sequence(to_date(concat(cohort_month, '-01')), "
                                                   "to_date('%s'), interval 1 month)" % last_start))))
    return (grid.withColumn("snapshot_month", F.date_format(F.col("_month_start"), "yyyy-MM"))
                .withColumn("months_since_first_purchase",
                            F.round(F.months_between(F.col("_month_start"), cohort_start)).cast(IntegerType()))
                .drop("_month_start"))


def cumulative_and_trailing_metrics(grid_df, activity_df, trailing_months=12):
    """Cumulative and trailing metrics on the dense grid (one row per month, so ROWS = months)."""
    monthly = activity_df.select("customer_sk", F.col("activity_month").alias("snapshot_month"), "txn_cnt",
                                 "net_amt_usd", "margin_amt_usd", "first_txn_dt")
    frame = grid_df.join(monthly, ["customer_sk", "snapshot_month"], "left")
    frame = (frame.withColumn("txn_cnt", F.coalesce(F.col("txn_cnt"), F.lit(0)))
                  .withColumn("net_amt_usd", F.coalesce(F.col("net_amt_usd"), F.lit(0.0)))
                  .withColumn("margin_amt_usd", F.coalesce(F.col("margin_amt_usd"), F.lit(0.0))))
    ordered = Window.partitionBy("customer_sk").orderBy("snapshot_month")
    cumulative = ordered.rowsBetween(Window.unboundedPreceding, 0)
    trailing = ordered.rowsBetween(-(int(trailing_months) - 1), 0)
    following = ordered.rowsBetween(1, Window.unboundedFollowing)
    active = F.when(F.col("txn_cnt") > 0, F.lit(1)).otherwise(F.lit(0))
    return (frame.withColumn("months_active", F.sum(active).over(cumulative).cast(IntegerType()))
                 .withColumn("cumulative_net_amt", F.sum("net_amt_usd").over(cumulative))
                 .withColumn("cumulative_margin_amt", F.sum("margin_amt_usd").over(cumulative))
                 .withColumn("trailing_12m_net_amt", F.sum("net_amt_usd").over(trailing))
                 .withColumn("trailing_12m_margin_amt", F.sum("margin_amt_usd").over(trailing))
                 .withColumn("trailing_12m_txn_cnt", F.sum("txn_cnt").over(trailing).cast(IntegerType()))
                 .withColumn("next_purchase_dt", F.min("first_txn_dt").over(following)))


def label_future_churn(df, data_end_date, window_days=90, next_col="next_purchase_dt"):
    """churn_flag_next_90d from the first purchase after the snapshot month end.

    FALSE when a purchase falls inside (month_end, month_end + window]; TRUE when the window
    has closed by ``data_end_date`` without one; NULL while it is still open.
    """
    month_last_day = F.last_day(F.to_date(F.concat(F.col("snapshot_month"), F.lit("-01"))))
    window_end = F.date_add(month_last_day, int(window_days))
    data_end = F.to_date(F.lit(format_date(parse_date(data_end_date))))
    next_purchase = F.col(next_col)
    flag = (F.when(next_purchase.isNotNull() & (next_purchase <= window_end), F.lit(False))
             .when(window_end <= data_end, F.lit(True))
             .otherwise(F.lit(None).cast("boolean")))
    return df.withColumn("churn_flag_next_90d", flag)


def to_output_frame(df, load_ts=None):
    """Table layout with money columns rounded to cents and load_ts."""
    frame = add_audit_columns(df, load_ts)
    money = lambda name: F.round(F.col(name).cast("double"), 2).cast(MONEY).alias(name)
    return frame.select(
        F.col("customer_sk").cast("bigint").alias("customer_sk"),
        "loyalty_id", "cohort_month",
        F.col("months_active").cast(IntegerType()).alias("months_active"),
        F.col("months_since_first_purchase").cast(IntegerType()).alias("months_since_first_purchase"),
        money("cumulative_net_amt"), money("cumulative_margin_amt"),
        money("trailing_12m_net_amt"), money("trailing_12m_margin_amt"),
        F.col("trailing_12m_txn_cnt").cast(IntegerType()).alias("trailing_12m_txn_cnt"),
        F.col("predicted_ltv_36m").cast(MONEY).alias("predicted_ltv_36m"),
        F.col("ltv_decile").cast(IntegerType()).alias("ltv_decile"),
        F.col("churn_flag_next_90d").cast("boolean").alias("churn_flag_next_90d"),
        "load_ts", "snapshot_month",
    )


def full_history_snapshots(activity_df, first_month, last_month, data_end_date, trailing_months=12,
                           window_days=90, horizon_months=36, annual_discount_rate=0.10, buckets=10):
    """Snapshots ``first_month`` .. ``last_month`` from the complete activity history.

    The grid runs to the month of ``data_end_date`` so that transactions after the last
    snapshot still count for its churn label; rows outside the requested range are dropped
    only after the window functions.
    """
    label_month = max(last_month, month_id(parse_date(data_end_date)))
    cohorts = first_purchase_months(activity_df)
    grid = build_customer_month_grid(cohorts, label_month)
    metrics = cumulative_and_trailing_metrics(grid, activity_df, trailing_months)
    metrics = label_future_churn(metrics, data_end_date, window_days)
    metrics = metrics.where((F.col("snapshot_month") >= first_month) & (F.col("snapshot_month") <= last_month))
    metrics = predict_ltv_heuristic(metrics, horizon_months, annual_discount_rate)
    return assign_ltv_deciles(metrics, buckets=buckets)


def incremental_snapshot(prior_df, activity_df, snapshot_month, data_end_date, trailing_months=12,
                         window_days=90, horizon_months=36, annual_discount_rate=0.10, buckets=10):
    """Snapshot M from the published snapshot M-1 and the trailing months of activity.

    ``activity_df`` must cover months M-(trailing-1) .. M (plus anything after M for the
    label).  Customers of M-1 that left v_customer_current are dropped by the inner join of
    the activity frame upstream and by the customers filter of the caller.
    """
    previous = month_id(add_months(parse_month_id(snapshot_month), -1))
    prior = prior_df.where(F.col("snapshot_month") == previous).select(
        "customer_sk", "loyalty_id", "cohort_month", F.col("months_active").alias("prior_months_active"),
        F.col("cumulative_net_amt").cast("double").alias("prior_cum_net"),
        F.col("cumulative_margin_amt").cast("double").alias("prior_cum_margin"))
    trailing_start = month_id(add_months(parse_month_id(snapshot_month), -(int(trailing_months) - 1)))
    window = activity_df.where((F.col("activity_month") >= trailing_start)
                               & (F.col("activity_month") <= snapshot_month))
    trailing = window.groupBy("customer_sk", "loyalty_id").agg(
        F.sum("txn_cnt").cast(IntegerType()).alias("trailing_12m_txn_cnt"),
        F.sum("net_amt_usd").alias("trailing_12m_net_amt"),
        F.sum("margin_amt_usd").alias("trailing_12m_margin_amt"))
    current = (activity_df.where(F.col("activity_month") == snapshot_month)
                          .select("customer_sk", "loyalty_id", F.col("txn_cnt").alias("month_txn_cnt"),
                                  F.col("net_amt_usd").alias("month_net"),
                                  F.col("margin_amt_usd").alias("month_margin")))
    following = (activity_df.where(F.col("activity_month") > snapshot_month)
                            .groupBy("customer_sk").agg(F.min("first_txn_dt").alias("next_purchase_dt")))

    frame = (prior.join(current, ["customer_sk", "loyalty_id"], "full_outer")
                  .join(trailing, ["customer_sk", "loyalty_id"], "left")
                  .join(following, "customer_sk", "left"))
    month_txn = F.coalesce(F.col("month_txn_cnt"), F.lit(0))
    frame = frame.where(F.col("cohort_month").isNotNull() | (month_txn > 0))
    frame = (frame.withColumn("cohort_month", F.coalesce(F.col("cohort_month"), F.lit(snapshot_month)))
                  .withColumn("snapshot_month", F.lit(snapshot_month))
                  .withColumn("months_active", (F.coalesce(F.col("prior_months_active"), F.lit(0))
                                                + F.when(month_txn > 0, 1).otherwise(0)).cast(IntegerType()))
                  .withColumn("cumulative_net_amt", F.coalesce(F.col("prior_cum_net"), F.lit(0.0))
                              + F.coalesce(F.col("month_net"), F.lit(0.0)))
                  .withColumn("cumulative_margin_amt", F.coalesce(F.col("prior_cum_margin"), F.lit(0.0))
                              + F.coalesce(F.col("month_margin"), F.lit(0.0)))
                  .withColumn("trailing_12m_txn_cnt", F.coalesce(F.col("trailing_12m_txn_cnt"), F.lit(0)))
                  .withColumn("trailing_12m_net_amt", F.coalesce(F.col("trailing_12m_net_amt"), F.lit(0.0)))
                  .withColumn("trailing_12m_margin_amt", F.coalesce(F.col("trailing_12m_margin_amt"), F.lit(0.0)))
                  .withColumn("months_since_first_purchase",
                              F.round(F.months_between(F.to_date(F.lit(snapshot_month + "-01")),
                                                       F.to_date(F.concat(F.col("cohort_month"), F.lit("-01")))))
                              .cast(IntegerType())))
    frame = label_future_churn(frame, data_end_date, window_days)
    frame = predict_ltv_heuristic(frame, horizon_months, annual_discount_rate)
    return assign_ltv_deciles(frame, buckets=buckets)


def relabel_snapshot(snapshot_df, activity_df, data_end_date, window_days=90):
    """Recompute churn_flag_next_90d of a published snapshot with the newer transactions."""
    month = F.col("snapshot_month")
    following = (activity_df.join(snapshot_df.select("customer_sk", "snapshot_month").distinct(), "customer_sk")
                            .where(F.col("activity_month") > month)
                            .groupBy("customer_sk", "snapshot_month")
                            .agg(F.min("first_txn_dt").alias("next_purchase_dt")))
    relabelled = snapshot_df.drop("churn_flag_next_90d").join(following, ["customer_sk", "snapshot_month"], "left")
    return label_future_churn(relabelled, data_end_date, window_days).drop("next_purchase_dt")


def months_with_closing_label_window(previous_data_end, data_end, window_days=90, lookback_months=6):
    """Snapshot months whose label window closed in (previous_data_end, data_end]."""
    previous_data_end, data_end = parse_date(previous_data_end), parse_date(data_end)
    months = []
    for back in range(1, int(lookback_months) + 1):
        first_day = add_months(month_start(data_end), -back)
        closes = month_end(first_day) + datetime.timedelta(days=int(window_days))
        if previous_data_end < closes <= data_end:
            months.append(month_id(first_day))
    return sorted(months)


def last_completed_month(run_date):
    """'YYYY-MM' of the last month fully contained in the data on ``run_date``.

    The job runs with run_date = yesterday, so a run on the 1st sees run_date = last day of
    the previous month, which is then complete.
    """
    run_date = parse_date(run_date)
    if is_month_end(run_date):
        return month_id(run_date)
    return month_id(add_months(month_start(run_date), -1))


def snapshot_summary(output_df):
    """Per snapshot: customers, labelled share, churn rate, mean prediction (small collect)."""
    rows = (output_df.groupBy("snapshot_month")
                     .agg(F.count(F.lit(1)).alias("customers"),
                          F.avg(F.col("churn_flag_next_90d").isNotNull().cast("double")).alias("labelled_share"),
                          F.avg(F.col("churn_flag_next_90d").cast("double")).alias("churn_rate"),
                          F.avg(F.col("predicted_ltv_36m").cast("double")).alias("mean_predicted_ltv"),
                          F.sum(F.when(F.col("trailing_12m_txn_cnt") > 0, 1).otherwise(0)).alias("active_12m"))
                     .orderBy("snapshot_month").collect())
    summary = collections.OrderedDict()
    for row in rows:
        summary[row["snapshot_month"]] = collections.OrderedDict([
            ("customers", int(row["customers"])),
            ("active_12m", int(row["active_12m"] or 0)),
            ("labelled_share", round(float(row["labelled_share"] or 0.0), 4)),
            ("churn_rate", round(float(row["churn_rate"]), 4) if row["churn_rate"] is not None else None),
            ("mean_predicted_ltv", round(float(row["mean_predicted_ltv"] or 0.0), 2)),
        ])
    return summary


def decile_boundaries(output_df, snapshot_month):
    """[(decile, customers, min, max predicted_ltv_36m)] of one snapshot (≤ 10 rows).

    Logged every run: Customer Data Science watch the lower bound of decile 10 - a jump of
    more than ~10 % month on month without a promotion calendar reason means the margin
    feed or the fx conversion changed.
    """
    rows = (output_df.where((F.col("snapshot_month") == snapshot_month) & F.col("ltv_decile").isNotNull())
                     .groupBy("ltv_decile")
                     .agg(F.count(F.lit(1)).alias("customers"),
                          F.min(F.col("predicted_ltv_36m").cast("double")).alias("min_ltv"),
                          F.max(F.col("predicted_ltv_36m").cast("double")).alias("max_ltv"))
                     .orderBy("ltv_decile").collect())
    return [(int(r["ltv_decile"]), int(r["customers"]), round(float(r["min_ltv"]), 2), round(float(r["max_ltv"]), 2))
            for r in rows]


def customer_continuity(prior_df, snapshot_df):
    """(prior customers, carried, new, dropped) between snapshot M-1 and M.

    Every customer of M-1 must appear in M (the grid is dense); only deletions in
    v_customer_current may remove someone.  Returns plain integers.
    """
    prior_keys = prior_df.select("customer_sk").distinct().withColumn("_in_prior", F.lit(1))
    current_keys = snapshot_df.select("customer_sk").distinct().withColumn("_in_current", F.lit(1))
    joined = prior_keys.join(current_keys, "customer_sk", "full_outer")
    row = joined.agg(
        F.sum(F.coalesce(F.col("_in_prior"), F.lit(0))).alias("prior"),
        F.sum(F.when(F.col("_in_prior").isNotNull() & F.col("_in_current").isNotNull(), 1).otherwise(0)).alias("carried"),
        F.sum(F.when(F.col("_in_prior").isNull(), 1).otherwise(0)).alias("new"),
        F.sum(F.when(F.col("_in_current").isNull(), 1).otherwise(0)).alias("dropped"),
    ).collect()[0]
    return tuple(int(row[name] or 0) for name in ("prior", "carried", "new", "dropped"))


def _as_bool(value):
    if isinstance(value, bool):
        return value
    return str(value).strip().lower() in ("1", "true", "yes", "y", "on")


# =======================================================================================
# job
# =======================================================================================
class CustomerLtvHistoryJob(SparkJob):
    """Monthly customer LTV history snapshots (incremental or full rebuild)."""

    job_name = "feat_customer_ltv_history"
    pipeline = "customer_ltv"
    input_tables = (
        Tables.FACT_SALES_TXN,
        Tables.V_CUSTOMER_CURRENT,
        Tables.FEAT_CUSTOMER_LTV_HISTORY,
    )
    output_tables = (Tables.FEAT_CUSTOMER_LTV_HISTORY,)
    spark_profile = "large"

    MODES = ("incremental", "rebuild")

    def __init__(self, spark, config, run_date, dry_run=False, params=None):
        super(CustomerLtvHistoryJob, self).__init__(spark, config, run_date, dry_run=dry_run, params=params)
        self._heavy_params = self.config.get("heavy_jobs.%s.params" % HEAVY_JOB_KEY) or {}
        self.snapshot_metrics = collections.OrderedDict()

    def setting(self, name, cast=None):
        """--param > heavy_jobs.customer_ltv_rebuild.params > DEFAULTS."""
        value = self.param(name)
        if value is None:
            value = self._heavy_params.get(name)
        if value is None:
            value = DEFAULTS.get(name)
        if value is None or cast is None:
            return value
        try:
            if cast is bool:
                return _as_bool(value)
            if cast == "date":
                return parse_date(value)
            return cast(value)
        except (TypeError, ValueError) as exc:
            raise ConfigError("invalid value %r for LTV setting %s: %s" % (value, name, exc), key=name)

    @property
    def mode(self):
        mode = str(self.setting("mode") or "incremental").strip().lower()
        if mode not in self.MODES:
            raise ConfigError("unknown mode %r for %s (expected one of %s)" % (mode, self.job_name, self.MODES),
                              key="mode")
        return mode

    def model_kwargs(self):
        return dict(trailing_months=self.setting("trailing_months", int),
                    window_days=self.setting("churn_window_days", int),
                    horizon_months=self.setting("ltv_horizon_months", int),
                    annual_discount_rate=self.setting("annual_discount_rate", float),
                    buckets=self.setting("decile_buckets", int))

    def snapshot_months(self):
        """Snapshot months to produce, oldest first."""
        last = last_completed_month(self.run_date)
        if self.mode == "incremental":
            explicit = self.param("snapshot_month")
            if explicit:
                parse_month_id(explicit)
                return [str(explicit)]
            return [last]
        start, end = self.param("start_date", cast="date"), self.param("end_date", cast="date")
        if start and end:
            months = month_ids_between(start, end)
        else:
            months = [month_id(add_months(parse_month_id(last), -k))
                      for k in range(self.setting("rebuild_months", int) - 1, -1, -1)]
        months = [m for m in months if m <= last]
        if not months:
            raise ConfigError("no complete month to rebuild up to %s" % self.run_date_str, key="end_date")
        return months

    def pre_checks(self):
        super(CustomerLtvHistoryJob, self).pre_checks()
        if self.setting("ltv_horizon_months", int) <= 0:
            raise ConfigError("ltv_horizon_months must be positive", key="ltv_horizon_months")
        history_start = self.setting("history_start", "date")
        if history_start >= parse_month_id(self.snapshot_months()[0]) and self.mode == "rebuild":
            self.logger.warning("history_start %s is not before the first snapshot; cumulative values start at 0",
                                history_start)

    # ---------------------------------------------------------------------------------
    # inputs
    # ---------------------------------------------------------------------------------
    def load_customers(self):
        return self.read_table(Tables.V_CUSTOMER_CURRENT, columns=list(CUSTOMER_COLUMNS))

    def load_activity(self, start_date, end_date, customers):
        txns = self.read_table(Tables.FACT_SALES_TXN, self.partition_range_filter("sale_dt", start_date, end_date),
                               columns=list(TXN_COLUMNS))
        if self.setting("compat_mode", bool) and self.param("legacy_activity", False, cast=bool):
            return self.legacy_activity(txns, customers)
        return monthly_customer_activity(txns, customers)

    def legacy_activity(self, txns, customers):
        """Monthly activity through the 2019 RDD code path (reconciliation runs only)."""
        from store_analytics.features import rdd_legacy_features as legacy
        counters = legacy.LegacyCounters(self.spark.sparkContext)
        prepared = self._usd_margin_frame(txns)
        activity_rdd = legacy.legacy_monthly_activity_rdd(legacy.txn_frame_to_rdd(prepared), counters)
        frame = legacy.activity_rdd_to_frame(self.spark, activity_rdd)
        frame = frame.persist(StorageLevel.MEMORY_AND_DISK)
        frame.count()
        counters.log("legacy monthly activity")
        current = customers.select("customer_sk", "loyalty_id").dropDuplicates(["loyalty_id"])
        return frame.join(current, "loyalty_id", "inner").select(
            "loyalty_id", "activity_month", "txn_cnt", F.col("net_amt_usd").cast("double").alias("net_amt_usd"),
            F.col("margin_amt_usd").cast("double").alias("margin_amt_usd"), "first_txn_dt", "last_txn_dt",
            "customer_sk")

    @staticmethod
    def _usd_margin_frame(txns):
        net_local = F.col("net_amt").cast("double")
        ratio = F.when(net_local.isNull() | (net_local == 0), F.lit(1.0)) \
                 .otherwise(F.col("net_amt_usd").cast("double") / net_local)
        return txns.withColumn("margin_amt_usd", (F.col("margin_amt").cast("double") * ratio).cast(MONEY))

    def load_prior_snapshot(self, months):
        clause = "snapshot_month IN (%s)" % ", ".join("'%s'" % m for m in sorted(months))
        return self.read_table(Tables.FEAT_CUSTOMER_LTV_HISTORY, clause)

    # ---------------------------------------------------------------------------------
    # incremental
    # ---------------------------------------------------------------------------------
    def run_incremental(self, snapshot_month):
        data_end = self.run_date
        previous = month_id(add_months(parse_month_id(snapshot_month), -1))
        trailing = self.setting("trailing_months", int)
        prev_data_end = month_end(parse_month_id(previous))
        relabel = months_with_closing_label_window(prev_data_end, data_end, self.setting("churn_window_days", int))
        relabel = [m for m in relabel if m < snapshot_month]
        customers = self.load_customers().persist(StorageLevel.MEMORY_AND_DISK)
        cache = [customers]
        try:
            prior_all = self.load_prior_snapshot([previous] + relabel)
            has_prior = bool(prior_all.where(F.col("snapshot_month") == previous).take(1))
            if has_prior:
                earliest = min([parse_month_id(snapshot_month)] + [parse_month_id(m) for m in relabel])
                activity_start = min(add_months(parse_month_id(snapshot_month), -(trailing - 1)), earliest)
                activity = self.load_activity(activity_start, data_end, customers)
                activity = activity.persist(StorageLevel.MEMORY_AND_DISK)
                cache.append(activity)
                current_customers = customers.select("customer_sk").distinct()
                prior = prior_all.join(current_customers, "customer_sk", "left_semi")
                snapshot = incremental_snapshot(prior, activity, snapshot_month, data_end, **self.model_kwargs())
                snapshot = snapshot.persist(StorageLevel.MEMORY_AND_DISK)
                cache.append(snapshot)
                self.check_continuity(prior_all.where(F.col("snapshot_month") == previous), snapshot, previous)
                self.add_metric("seeded_from", previous)
            else:
                self.logger.warning("Snapshot %s not published - computing %s from the full history since %s",
                                    previous, snapshot_month, self.setting("history_start"))
                self.add_metric("fallback_full_history", True)
                activity = self.load_activity(self.setting("history_start", "date"), data_end, customers)
                activity = activity.persist(StorageLevel.MEMORY_AND_DISK)
                cache.append(activity)
                snapshot = full_history_snapshots(activity, snapshot_month, snapshot_month, data_end,
                                                  **self.model_kwargs())
                relabel = []
            frames = [to_output_frame(snapshot)]
            if relabel:
                published = prior_all.where(F.col("snapshot_month").isin(*relabel))
                relabelled = relabel_snapshot(published, activity, data_end, self.setting("churn_window_days", int))
                frames.append(to_output_frame(relabelled.drop("load_ts")))
                self.add_metric("relabelled_months", ",".join(relabel))
            output = frames[0]
            for frame in frames[1:]:
                output = output.unionByName(frame)
            # the output is computed from partitions of the table it overwrites; Spark refuses
            # to overwrite a path the plan still reads, so the lineage is cut first
            output = output.persist(StorageLevel.MEMORY_AND_DISK).localCheckpoint(eager=True)
            cache.append(output)
            self.validate_output(output)
            self.write_table(output, Tables.FEAT_CUSTOMER_LTV_HISTORY, mode="overwrite",
                             partition_cols=["snapshot_month"])
            self.record_summary(output)
            if self.setting("compat_mode", bool):
                self.compat_reconciliation(activity, output, snapshot_month)
        finally:
            for frame in reversed(cache):
                try:
                    frame.unpersist()
                except Exception:  # pylint: disable=broad-except
                    self.logger.debug("unpersist failed", exc_info=True)
        return [snapshot_month] + relabel

    # ---------------------------------------------------------------------------------
    # rebuild
    # ---------------------------------------------------------------------------------
    def run_rebuild(self, months):
        data_end = self.run_date
        history_start = self.setting("history_start", "date")
        customers = self.load_customers().persist(StorageLevel.MEMORY_AND_DISK)
        activity = self.load_activity(history_start, data_end, customers).persist(StorageLevel.MEMORY_AND_DISK)
        cache = [customers, activity]
        written, failed = [], []
        try:
            snapshots = full_history_snapshots(activity, months[0], months[-1], data_end, **self.model_kwargs())
            output = to_output_frame(snapshots).persist(StorageLevel.MEMORY_AND_DISK)
            cache.append(output)
            batch_size = max(1, self.setting("write_batch_months", int))
            batches = [months[i:i + batch_size] for i in range(0, len(months), batch_size)]
            fail_fast = self.param("fail_fast", True, cast=bool)
            for index, batch in enumerate(batches, start=1):
                with Timer() as timer:
                    try:
                        batch_frame = output.where(F.col("snapshot_month").isin(*batch))
                        self.validate_output(batch_frame)
                        self.write_table(batch_frame, Tables.FEAT_CUSTOMER_LTV_HISTORY, mode="overwrite",
                                         partition_cols=["snapshot_month"])
                        written.extend(batch)
                    except DataQualityError:
                        raise
                    except Exception:  # pylint: disable=broad-except
                        if fail_fast:
                            raise
                        self.logger.exception("Batch %s..%s failed (fail_fast=false)", batch[0], batch[-1])
                        failed.extend(batch)
                        continue
                self.logger.info("Batch %d/%d (%s..%s) written in %.1f min", index, len(batches), batch[0],
                                 batch[-1], timer.elapsed / 60.0)
            self.record_summary(output.where(F.col("snapshot_month").isin(*written)) if written else None)
            if self.setting("compat_mode", bool) and written:
                self.compat_reconciliation(activity, output, written[-1])
        finally:
            for frame in reversed(cache):
                try:
                    frame.unpersist()
                except Exception:  # pylint: disable=broad-except
                    self.logger.debug("unpersist failed", exc_info=True)
        return written, failed

    # ---------------------------------------------------------------------------------
    # checks, summaries, reconciliation
    # ---------------------------------------------------------------------------------
    def validate_output(self, output):
        """Uniqueness and monotonicity checks that are cheap on the persisted frame."""
        row = output.agg(
            F.count(F.lit(1)).alias("rows"),
            F.countDistinct("customer_sk", "snapshot_month").alias("keys"),
            F.sum(F.when(F.col("months_active") > F.col("months_since_first_purchase") + 1, 1).otherwise(0))
             .alias("active_gt_tenure"),
            F.sum(F.when(F.col("trailing_12m_txn_cnt") < 0, 1).otherwise(0)).alias("negative_txn"),
            F.sum(F.when(F.col("cohort_month") > F.col("snapshot_month"), 1).otherwise(0)).alias("future_cohort"),
        ).collect()[0]
        rows = int(row["rows"] or 0)
        problems = collections.OrderedDict()
        if rows != int(row["keys"] or 0):
            problems["duplicate_keys"] = rows - int(row["keys"] or 0)
        for name in ("active_gt_tenure", "negative_txn", "future_cohort"):
            if row[name]:
                problems[name] = int(row[name])
        if rows < self.setting("min_customers", int):
            problems["too_few_rows"] = rows
        if problems:
            raise DataQualityError("customer_ltv_history output failed checks: %s"
                                   % ", ".join("%s=%s" % item for item in problems.items()),
                                   rule_id="LTV_HISTORY_INTEGRITY", details=dict(problems))
        return rows

    def check_continuity(self, prior, snapshot, previous):
        """Warn (and stop above the threshold) when customers of M-1 vanish from M."""
        total, carried, new, dropped = customer_continuity(prior, snapshot)
        self.add_metric("continuity.carried", carried)
        self.add_metric("continuity.new", new)
        self.add_metric("continuity.dropped", dropped)
        if not total:
            return 0.0
        dropped_pct = round(100.0 * dropped / total, 3)
        self.logger.info("Continuity vs %s: %d carried, %d new, %d dropped (%.3f%%)", previous, carried, new,
                         dropped, dropped_pct)
        if dropped_pct > self.setting("max_customer_drop_pct", float):
            raise DataQualityError("%.2f%% of the customers of %s are missing from the new snapshot - "
                                   "v_customer_current incomplete?" % (dropped_pct, previous),
                                   rule_id="LTV_HISTORY_CONTINUITY", details={"dropped": dropped, "prior": total})
        return dropped_pct

    def record_summary(self, output):
        if output is None:
            return
        summary = snapshot_summary(output)
        for month, stats in summary.items():
            self.snapshot_metrics[month] = stats
            self.logger.info("Snapshot %s: %s", month, ", ".join("%s=%s" % item for item in stats.items()))
        if summary:
            newest = max(summary)
            boundaries = decile_boundaries(output, newest)
            for decile, customers, low, high in boundaries:
                self.logger.info("  %s decile %2d: %d customers, predicted LTV %.2f .. %.2f", newest, decile,
                                 customers, low, high)
            if boundaries:
                self.add_metric("%s.top_decile_min_ltv" % newest, boundaries[-1][2])

    def compat_reconciliation(self, activity, output, snapshot_month):
        """Legacy exact deciles of trailing margin vs the DataFrame ltv_decile (Finance check)."""
        from store_analytics.features import rdd_legacy_features as legacy
        snapshot_end = month_end(parse_month_id(snapshot_month))
        trailing = self.setting("trailing_months", int)
        start = add_months(parse_month_id(snapshot_month), -(trailing - 1))
        rows = activity.where((F.col("activity_month") >= month_id(start))
                              & (F.col("activity_month") <= snapshot_month))
        txn_like = rows.select("loyalty_id", F.col("last_txn_dt").alias("sale_dt"), "net_amt_usd",
                               F.col("margin_amt_usd"), F.lit(False).alias("is_return_txn"))
        lookback_days = (snapshot_end - start).days + 1
        counters = legacy.LegacyCounters(self.spark.sparkContext)
        freq = legacy.legacy_customer_frequency_rdd(legacy.txn_frame_to_rdd(txn_like.where(
            F.col("sale_dt").isNotNull())), snapshot_end, lookback_days, counters)
        freq = freq.filter(lambda item: item[1].margin_amt > 0).cache()
        summary = legacy.collect_customer_summary(freq, value_field="margin_amt",
                                                  n_buckets=self.setting("decile_buckets", int))
        legacy_deciles = legacy.legacy_deciles_rdd(freq, summary["thresholds"])
        current = (output.where((F.col("snapshot_month") == snapshot_month) & F.col("ltv_decile").isNotNull())
                         .select("loyalty_id", "ltv_decile").rdd.map(lambda r: (r[0], r[1])))
        agreement, compared = legacy.decile_agreement(legacy_deciles, current)
        freq.unpersist()
        counters.log("compat reconciliation")
        self.add_metric("compat.customers", summary["customers"])
        self.add_metric("compat.decile_agreement_pct", agreement)
        self.add_metric("compat.compared", compared)
        self.logger.info("compat_mode %s: legacy vs current decile agreement %s%% over %d customers", snapshot_month,
                         agreement, compared)
        return agreement

    # ---------------------------------------------------------------------------------
    # execute
    # ---------------------------------------------------------------------------------
    def execute(self):
        mode = self.mode
        months = self.snapshot_months()
        self.logger.info("%s mode, snapshot month(s) %s..%s (%d)", mode, months[0], months[-1], len(months))
        failed = []
        if mode == "incremental":
            written = self.run_incremental(months[-1])
        else:
            written, failed = self.run_rebuild(months)
        metrics = collections.OrderedDict([
            ("mode", mode),
            ("first_snapshot", months[0]),
            ("last_snapshot", months[-1]),
            ("snapshots_written", len(written)),
        ])
        for month, stats in self.snapshot_metrics.items():
            for key in ("customers", "active_12m", "churn_rate", "mean_predicted_ltv"):
                if stats.get(key) is not None:
                    metrics["%s.%s" % (month, key)] = stats[key]
        if failed:
            metrics["status"] = STATUS_PARTIAL
            metrics["partial_reason"] = "snapshot months failed: %s" % ", ".join(failed)
        return metrics


def main(argv=None):
    return CustomerLtvHistoryJob.main(argv)


if __name__ == "__main__":
    import sys
    sys.exit(main())
