"""
Market basket affinity: sku pair metrics per fiscal period and store cluster.

Writes ``synth_features.basket_affinity_pairs`` (partition ``period_id`` = fiscal period id,
``CLUSTERED BY (antecedent_sku) INTO 256 BUCKETS``), which feeds
``sql/marts/mart_market_basket_recommendations.hql`` (analytics/market_basket_mart.py) and from
there the e-commerce recommendation carousel (``jdbc:reporting/ecom.product_recommendations``).

Modes (``--param mode=...``)
----------------------------
``rolling`` (default, weekly from wf_features_scoring_daily on Sundays)
    Keeps the last ``rolling_periods`` (13) completed fiscal periods published.  The most
    recently completed period is (re)computed while the run is inside the late-arrival
    window after its end (late POS files land up to 7 days late), periods missing from the
    rolling window are filled, at most ``max_fill_periods`` per run, newest first.  When
    every period is present the run is SKIPPED.
``backfill`` (heavy_jobs.yaml ``basket_affinity_history``, run_heavy_backfill.py)
    Rebuilds every fiscal period overlapping ``start_date`` .. ``end_date``.  Ranges that do
    not start/end on period boundaries are widened to whole periods: a partial period would
    overwrite its partition with a fraction of the baskets.  ``resume=true`` skips periods
    already present in the table.  Periods are processed one pass at a time
    (``periods_per_pass``, default 1) and each pass is written before the next one starts,
    so a failure costs one period, not the whole three years.

Method (identical to sql/marts/heavy_basket_affinity_history.hql, keep them in step)
---------------------------------------------------------------------------------
* basket = distinct skus of one sale transaction, all channels.  Return lines, non-positive
  quantities and pharmacy (D80, privacy review PRIV-118) are excluded; baskets with fewer
  than ``business.basket_min_size`` or more than ``business.basket_max_size`` skus are dropped.
* store cluster = the cluster assigned to the store at the period end by
  store_performance_features; a period without an assignment takes the nearest one of the
  store (last before, else first after); stores never clustered (S0900, new stores) get -1.
* support(A,B) = baskets(A,B) / baskets, confidence(A->B) = baskets(A,B) / baskets(A),
  lift(A->B) = confidence(A->B) / support(B), conviction(A->B) = (1 - support(B)) /
  (1 - confidence(A->B)), NULL when confidence is 1.  All per period x store cluster.
* pairs seen in fewer than ``min_pair_txn_count`` baskets or with lift below ``min_lift``
  are dropped, then the top ``max_consequents`` consequents per antecedent by lift are kept.

Skew
----
Pair generation is a self-join of each basket with itself on ``a.sku < b.sku`` (n*(n-1)/2
rows per basket).  Milk, bananas and carrier bags sit in 9-30 % of all baskets, so a plain
group-by on the pair key sends all of their pairs to a few reducers (2022-09 runs: largest
task 61 GB, median 180 MB, executor OOM, FetchFailed).  Spark 2.4 has no adaptive skew
handling, so pairs touching a hot sku (more than ``hot_sku_threshold`` of the cluster's
baskets) are counted in two phases with a salt of ``salt_buckets`` values (RDE-2471).

Production volume (cdh-prod, 60 workers x 16 vcores / 128 GB, queue root.synthmart.heavy):
~20B sales lines / ~4.3B baskets / ~50B candidate pairs for the 3-year history, 22-31 h
(documented 26 h); one period ~35-50 minutes; the weekly rolling run ~10-30 minutes.

Change history
--------------
2020-05   RDE-735   MO  first Spark version of the 2020 exploration notebook, chain level
2021-02   RDE-1088  MO  per store cluster, conviction, both directions
2022-01   RDE-1560  KM  hot sku detection shared with the Hive history file
2022-07   RDE-1710  MO  nearest-period cluster assignment, cluster -1 for unclustered stores
2022-10   RDE-2471  KM  salted two-phase pair counts, per-pass writes in backfill mode
2023-03   RDE-1880  HW  pharmacy excluded, candidate pair volume guard before generation
2023-11   RDE-2390  HW  rolling mode fills gaps in the 13-period window, late-arrival recompute
"""
import collections
import datetime
import logging

from pyspark import StorageLevel
from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

from store_analytics.common.constants import STATUS_PARTIAL, UNKNOWN_SK
from store_analytics.common.dataframe_utils import add_audit_columns, assert_columns
from store_analytics.common.date_utils import (
    date_range,
    fiscal_period_info,
    fiscal_periods_between,
    format_date,
    format_fiscal_period_id,
    trailing_fiscal_periods,
)
from store_analytics.common.exceptions import ConfigError, DataQualityError
from store_analytics.common.job_base import SparkJob
from store_analytics.common.logging_utils import Timer
from store_analytics.common.table_registry import Tables

LOG = logging.getLogger(__name__)

#: store_cluster_id for stores without any cluster assignment (online DC, new stores)
UNCLUSTERED = UNKNOWN_SK

#: name of the workload in config/heavy_jobs.yaml; its ``params`` section overrides DEFAULTS
HEAVY_JOB_KEY = "basket_affinity_history"

DEFAULTS = collections.OrderedDict([
    ("mode", "rolling"),
    ("rolling_periods", 13),
    ("max_fill_periods", 3),
    ("late_window_days", 7),
    ("min_pair_txn_count", 25),
    ("min_lift", 1.0),
    ("min_confidence", 0.0),
    ("max_consequents", 200),
    ("hot_sku_threshold", 0.005),
    ("salt_buckets", 32),
    ("excluded_departments", "D80"),
    ("periods_per_pass", 1),
    ("max_backfill_periods", 39),
    ("max_candidate_pairs_per_period", 12000000000),
    ("pairs_per_cluster_hour", 2000000000),
    ("collect_summary", True),
    ("truncate_lineage", True),
    ("validate_output", True),
    ("stability_check", True),
    ("stability_top_pct", 5),
    ("stability_min_retention_pct", 40.0),
    ("category_summary_min_baskets", 1000),
])

#: columns of synth_features.basket_affinity_pairs in table order (partition column last)
OUTPUT_COLUMNS = (
    "antecedent_sku", "consequent_sku", "antecedent_category_cd", "consequent_category_cd",
    "store_cluster_id", "pair_txn_count", "antecedent_txn_count", "consequent_txn_count",
    "total_txn_count", "support", "confidence", "lift", "conviction", "load_ts", "period_id",
)

#: grouping keys a frame may carry; functions use the subset that is present
GROUP_KEY_CANDIDATES = ("period_id", "store_cluster_id")

LINE_COLUMNS = ("txn_id", "sku_id", "store_id", "channel", "qty", "is_return", "sale_dt")
TXN_COLUMNS = ("txn_id", "line_count", "is_return_txn", "sale_dt")
PRODUCT_COLUMNS = ("sku_id", "dept_cd", "category_cd")
CLUSTER_COLUMNS = ("store_id", "store_cluster_id", "fiscal_period_id")

PeriodWindow = collections.namedtuple("PeriodWindow", "period_id start end")

ONE_DAY = datetime.timedelta(days=1)


# =======================================================================================
# calendar helpers
# =======================================================================================
def period_window(info):
    """PeriodWindow for a date_utils.FiscalPeriod."""
    return PeriodWindow(format_fiscal_period_id(info.fiscal_year, info.fiscal_period),
                        info.period_start, info.period_end)


def rolling_period_windows(as_of, n):
    """The ``n`` most recent *completed* fiscal periods before ``as_of``, oldest first."""
    return [period_window(p) for p in trailing_fiscal_periods(as_of, n, include_current=False)]


def backfill_period_windows(start, end):
    """Whole fiscal periods overlapping ``[start, end]``, oldest first."""
    return [period_window(p) for p in fiscal_periods_between(start, end)]


def group_passes(windows, periods_per_pass):
    """Split period windows into consecutive passes of ``periods_per_pass`` periods."""
    size = max(1, int(periods_per_pass))
    return [windows[i:i + size] for i in range(0, len(windows), size)]


def fiscal_calendar_frame(spark, windows):
    """(calendar_dt STRING, period_id STRING) for every day of the given periods.

    Built on the driver from date_utils (a few hundred rows) instead of joining dim_date: the
    20B-line scan only needs a broadcastable day -> period map, the Hive file uses its
    FiscalPeriodUDF for the same reason (RDE-1302).
    """
    rows = []
    for window in windows:
        for day in date_range(window.start, window.end):
            rows.append((format_date(day), window.period_id))
    schema = StructType([StructField("calendar_dt", StringType(), False),
                         StructField("period_id", StringType(), False)])
    return spark.createDataFrame(rows, schema)


def group_keys(df, extra=()):
    """The grouping keys present in ``df`` (period_id, store_cluster_id) plus ``extra``."""
    return [c for c in GROUP_KEY_CANDIDATES if c in df.columns] + list(extra)


# =======================================================================================
# baskets
# =======================================================================================
def eligible_products(products_df, excluded_departments=("D80",)):
    """Current products that may appear in baskets (sku_id, category_cd, dept_cd).

    Pharmacy is excluded on privacy grounds (PRIV-118): affinity between OTC health items
    and other products was judged to reveal health conditions through recommendations.
    """
    assert_columns(products_df, PRODUCT_COLUMNS)
    products = products_df.select("sku_id", "category_cd", "dept_cd").dropDuplicates(["sku_id"])
    excluded = [d for d in (excluded_departments or ()) if d]
    if excluded:
        products = products.where(~F.coalesce(F.col("dept_cd").isin(*excluded), F.lit(False)))
    return products


def multi_item_transactions(txn_df, min_size):
    """Keys of sale transactions that can form a basket (enough lines, not a return).

    ``line_count`` counts lines, not distinct skus, so ``line_count >= min_size`` is a
    necessary condition only; it removes the ~35 % single-line transactions before the
    line aggregation, which is the second largest shuffle of the job.
    """
    assert_columns(txn_df, TXN_COLUMNS)
    return (txn_df.where(~F.coalesce(F.col("is_return_txn"), F.lit(False)))
                  .where(F.col("line_count") >= int(min_size))
                  .select("txn_id", "sale_dt"))


def build_baskets(lines_df, products_df, calendar_df=None, txn_keys_df=None, min_size=2, max_size=40,
                  period_id=None):
    """One row per sale transaction: period_id, txn_id, store_id, channel, items, basket_size.

    ``items`` is the sorted array of distinct eligible skus.  The period comes from
    ``period_id`` (a literal, single-period pass) or from ``calendar_df``
    (calendar_dt -> period_id, broadcast) when a pass covers several periods.
    ``txn_keys_df`` (txn_id, sale_dt) restricts the lines to multi-item transactions.
    """
    assert_columns(lines_df, LINE_COLUMNS)
    if period_id is None and calendar_df is None:
        raise ValueError("build_baskets needs period_id or calendar_df")
    lines = (lines_df.where(~F.coalesce(F.col("is_return"), F.lit(False)))
                     .where(F.col("qty") > 0)
                     .where(F.col("sku_id").isNotNull() & F.col("txn_id").isNotNull()))
    if txn_keys_df is not None:
        lines = lines.join(txn_keys_df, ["txn_id", "sale_dt"], "left_semi")
    lines = lines.join(F.broadcast(products_df.select("sku_id")), "sku_id", "inner")
    if period_id is not None:
        lines = lines.withColumn("period_id", F.lit(period_id))
    else:
        lines = lines.join(F.broadcast(calendar_df), lines["sale_dt"] == calendar_df["calendar_dt"], "inner") \
                     .drop("calendar_dt")
    baskets = (lines.groupBy("period_id", "txn_id", "store_id", "channel")
                    .agg(F.sort_array(F.collect_set("sku_id")).alias("items")))
    baskets = baskets.withColumn("basket_size", F.size("items"))
    return baskets.where((F.col("basket_size") >= int(min_size)) & (F.col("basket_size") <= int(max_size)))


def baskets_from_lines(lines_df, keys=()):
    """Minimal baskets from any frame with txn_id/sku_id (ad-hoc analysis in notebooks).

    Unlike :func:`build_baskets` no product, size or return filter is applied; whatever
    grouping keys the frame carries are kept.
    """
    assert_columns(lines_df, ("txn_id", "sku_id"))
    key_cols = [k for k in keys if k in lines_df.columns]
    grouped = (lines_df.where(F.col("sku_id").isNotNull())
                       .groupBy(*(key_cols + ["txn_id"]))
                       .agg(F.sort_array(F.collect_set("sku_id")).alias("items")))
    return grouped.withColumn("basket_size", F.size("items")).where(F.col("basket_size") >= 2)


# =======================================================================================
# store clusters
# =======================================================================================
def resolve_store_clusters(spark, assignments_df, period_ids):
    """store_id x period_id -> store_cluster_id using the nearest assignment of the store.

    ``assignments_df`` carries (store_id, fiscal_period_id, store_cluster_id) rows from
    store_performance_features.  For each target period the latest assignment at or before
    the period wins, otherwise the earliest one after it (history before clustering
    started in FY2020).  fiscal_period_id strings sort chronologically (``FY2023P09`` <
    ``FY2023P10``) because the period is zero padded.  Stores without any assignment are
    simply absent; callers default them to :data:`UNCLUSTERED`.
    """
    assert_columns(assignments_df, CLUSTER_COLUMNS)
    targets = spark.createDataFrame([(p,) for p in sorted(set(period_ids))],
                                    StructType([StructField("period_id", StringType(), False)]))
    assigned = (assignments_df.where(F.col("store_cluster_id").isNotNull())
                              .select("store_id", "fiscal_period_id",
                                      F.col("store_cluster_id").cast(IntegerType()).alias("store_cluster_id"))
                              .dropDuplicates(["store_id", "fiscal_period_id"]))
    candidates = assigned.crossJoin(F.broadcast(targets))
    is_before = F.col("fiscal_period_id") <= F.col("period_id")
    window = Window.partitionBy("store_id", "period_id").orderBy(
        F.when(is_before, F.lit(0)).otherwise(F.lit(1)).asc(),
        F.when(is_before, F.col("fiscal_period_id")).desc_nulls_last(),
        F.when(~is_before, F.col("fiscal_period_id")).asc_nulls_last(),
    )
    return (candidates.withColumn("_rank", F.row_number().over(window))
                      .where(F.col("_rank") == 1)
                      .select("store_id", "period_id", "store_cluster_id"))


def attach_store_clusters(baskets_df, store_clusters_df):
    """Add store_cluster_id to baskets (broadcast join, -1 for unclustered stores)."""
    joined = baskets_df.join(F.broadcast(store_clusters_df), ["store_id", "period_id"], "left")
    return joined.withColumn("store_cluster_id",
                             F.coalesce(F.col("store_cluster_id"), F.lit(UNCLUSTERED)).cast(IntegerType()))


# =======================================================================================
# counts
# =======================================================================================
def count_item_support(baskets_df):
    """(item_counts, totals) per period x store cluster.

    item_counts: keys + sku_id + txn_count (baskets containing the sku);
    totals: keys + total_txn_count (baskets that passed the size filter) + candidate_pairs.
    """
    keys = group_keys(baskets_df)
    item_counts = (baskets_df.select(*(keys + [F.explode("items").alias("sku_id")]))
                             .groupBy(*(keys + ["sku_id"]))
                             .agg(F.count(F.lit(1)).alias("txn_count")))
    size = F.col("basket_size").cast("bigint")
    totals = (baskets_df.groupBy(*keys)
                        .agg(F.count(F.lit(1)).alias("total_txn_count"),
                             F.sum(size * (size - F.lit(1)) / F.lit(2)).cast("bigint").alias("candidate_pairs"),
                             F.avg("basket_size").alias("avg_basket_size")))
    return item_counts, totals


def identify_hot_skus(item_counts_df, totals_df, threshold):
    """Skus present in more than ``threshold`` (a fraction) of their cluster's baskets."""
    keys = group_keys(totals_df)
    joined = item_counts_df.join(totals_df.select(*(keys + ["total_txn_count"])), keys, "inner") \
        if keys else item_counts_df.crossJoin(totals_df.select("total_txn_count"))
    share = F.col("txn_count") / F.col("total_txn_count")
    return (joined.where(share > float(threshold))
                  .select(*(keys + ["sku_id", share.alias("share_of_baskets")])))


def explode_basket_items(baskets_df, keys):
    """keys + txn_id + sku_id, one row per distinct sku of a basket."""
    return baskets_df.select(*(list(keys) + ["txn_id", F.explode("items").alias("sku_id")]))


def generate_pairs(df, hot_sku_threshold=0.005, salt_buckets=32, hot_skus=None):
    """Salted partial pair counts (phase 1): keys + sku_a + sku_b + salt + partial_txn_count.

    ``df`` is a basket frame (``items`` array, from :func:`build_baskets`) or plain sales
    lines with txn_id/sku_id, which are grouped into baskets first.  Each basket is joined
    with itself on ``a.sku_id < b.sku_id``.  Pairs where either sku is hot (share of the
    cluster's baskets above ``hot_sku_threshold``, or listed in ``hot_skus``) get a salt
    ``pmod(hash(txn_id), salt_buckets)``, all other pairs salt 0, so the group-by below
    spreads one hot pair key over ``salt_buckets`` reducers.  :func:`aggregate_pair_counts`
    removes the salt.  ``salt_buckets=1`` disables salting.
    """
    salt_buckets = 1 if salt_buckets is None else int(salt_buckets)
    if salt_buckets < 1:
        raise ValueError("salt_buckets must be >= 1, got %r" % salt_buckets)
    baskets = df if "items" in df.columns else baskets_from_lines(df, GROUP_KEY_CANDIDATES)
    keys = group_keys(baskets)
    items = explode_basket_items(baskets, keys)
    left, right = items.alias("a"), items.alias("b")
    condition = [F.col("a.txn_id") == F.col("b.txn_id"), F.col("a.sku_id") < F.col("b.sku_id")]
    condition += [F.col("a." + k) == F.col("b." + k) for k in keys]
    pairs = left.join(right, condition, "inner").select(
        *([F.col("a." + k).alias(k) for k in keys]
          + [F.col("a.txn_id").alias("txn_id"), F.col("a.sku_id").alias("sku_a"), F.col("b.sku_id").alias("sku_b")]))

    if salt_buckets > 1:
        if hot_skus is None:
            item_counts, totals = count_item_support(baskets)
            hot_skus = identify_hot_skus(item_counts, totals, hot_sku_threshold)
        hot = F.broadcast(hot_skus.select(*(keys + ["sku_id"])).distinct().withColumn("_hot", F.lit(True)))
        hot_a = hot.withColumnRenamed("sku_id", "sku_a").withColumnRenamed("_hot", "_hot_a")
        hot_b = hot.withColumnRenamed("sku_id", "sku_b").withColumnRenamed("_hot", "_hot_b")
        pairs = pairs.join(hot_a, keys + ["sku_a"], "left").join(hot_b, keys + ["sku_b"], "left")
        is_hot = F.coalesce(F.col("_hot_a"), F.lit(False)) | F.coalesce(F.col("_hot_b"), F.lit(False))
        salt = F.when(is_hot, F.expr("pmod(hash(txn_id), %d)" % salt_buckets)).otherwise(F.lit(0))
    else:
        salt = F.lit(0)
    pairs = pairs.withColumn("salt", salt.cast(IntegerType()))
    return (pairs.groupBy(*(keys + ["sku_a", "sku_b", "salt"]))
                 .agg(F.count(F.lit(1)).alias("partial_txn_count")))


def aggregate_pair_counts(partials_df, min_pair_txn_count=1):
    """Phase 2: sum the salted partials into keys + sku_a + sku_b + pair_txn_count.

    The support threshold is applied here, before the pairs are doubled into both
    directions, which halves the rows going into the metric joins.
    """
    keys = group_keys(partials_df)
    counts = (partials_df.groupBy(*(keys + ["sku_a", "sku_b"]))
                         .agg(F.sum("partial_txn_count").cast("bigint").alias("pair_txn_count")))
    if min_pair_txn_count and int(min_pair_txn_count) > 1:
        counts = counts.where(F.col("pair_txn_count") >= int(min_pair_txn_count))
    return counts


def direct_pairs(pair_counts_df):
    """Unordered pairs (sku_a < sku_b) -> both directions as antecedent/consequent rows."""
    keys = group_keys(pair_counts_df)
    directions = F.array(
        F.struct(F.col("sku_a").alias("antecedent_sku"), F.col("sku_b").alias("consequent_sku")),
        F.struct(F.col("sku_b").alias("antecedent_sku"), F.col("sku_a").alias("consequent_sku")),
    )
    exploded = pair_counts_df.select(*(keys + ["pair_txn_count", F.explode(directions).alias("_d")]))
    return exploded.select(*(keys + [F.col("_d.antecedent_sku").alias("antecedent_sku"),
                                     F.col("_d.consequent_sku").alias("consequent_sku"),
                                     "pair_txn_count"]))


# =======================================================================================
# metrics
# =======================================================================================
def _ratio(numerator, denominator):
    num = numerator.cast("double")
    den = denominator.cast("double")
    return F.when(den.isNull() | (den == 0), F.lit(None).cast("double")).otherwise(num / den)


def compute_affinity_metrics(pairs_df, item_counts_df=None, totals_df=None):
    """Support, confidence, lift and conviction for directed sku pairs.

    Two call styles:

    * ``compute_affinity_metrics(pair_counts, item_counts, totals)`` - unordered pair counts
      from :func:`aggregate_pair_counts` are expanded to both directions and joined with the
      item and basket counts of their period x cluster (the job);
    * ``compute_affinity_metrics(directed)`` - the frame already carries pair_txn_count,
      antecedent_txn_count, consequent_txn_count and total_txn_count (e.g. rows of
      basket_affinity_pairs re-checked in a notebook); existing metric columns are replaced.

    All other columns are kept.  conviction is NULL when confidence is 1 (the antecedent
    never appears without the consequent), as in the Hive history file.
    """
    if item_counts_df is not None:
        if totals_df is None:
            raise ValueError("compute_affinity_metrics needs totals_df together with item_counts_df")
        directed = direct_pairs(pairs_df)
        keys = group_keys(directed)
        antecedent = item_counts_df.select(*(keys + [F.col("sku_id").alias("antecedent_sku"),
                                                     F.col("txn_count").alias("antecedent_txn_count")]))
        consequent = item_counts_df.select(*(keys + [F.col("sku_id").alias("consequent_sku"),
                                                     F.col("txn_count").alias("consequent_txn_count")]))
        totals = totals_df.select(*(keys + ["total_txn_count"]))
        frame = (directed.join(antecedent, keys + ["antecedent_sku"], "inner")
                         .join(consequent, keys + ["consequent_sku"], "inner"))
        frame = frame.join(F.broadcast(totals), keys, "inner") if keys else frame.crossJoin(totals)
    else:
        frame = pairs_df
    assert_columns(frame, ("pair_txn_count", "antecedent_txn_count", "consequent_txn_count", "total_txn_count"))

    pair = F.col("pair_txn_count")
    antecedent_cnt = F.col("antecedent_txn_count")
    consequent_support = _ratio(F.col("consequent_txn_count"), F.col("total_txn_count"))
    confidence = _ratio(pair, antecedent_cnt)
    frame = (frame.withColumn("support", _ratio(pair, F.col("total_txn_count")))
                  .withColumn("confidence", confidence)
                  .withColumn("lift", F.when(consequent_support > 0, confidence / consequent_support)
                                       .otherwise(F.lit(None).cast("double")))
                  .withColumn("conviction",
                              F.when(pair >= antecedent_cnt, F.lit(None).cast("double"))
                               .otherwise((F.lit(1.0) - consequent_support) / (F.lit(1.0) - confidence))))
    return frame


def attach_categories(metrics_df, products_df):
    """antecedent_category_cd / consequent_category_cd from the current product catalogue."""
    categories = F.broadcast(products_df.select("sku_id", "category_cd").dropDuplicates(["sku_id"]))
    left = categories.select(F.col("sku_id").alias("antecedent_sku"),
                             F.col("category_cd").alias("antecedent_category_cd"))
    right = categories.select(F.col("sku_id").alias("consequent_sku"),
                              F.col("category_cd").alias("consequent_category_cd"))
    return metrics_df.join(left, "antecedent_sku", "left").join(right, "consequent_sku", "left")


def top_n_per_antecedent(df, n, rank_col=None):
    """Keep the ``n`` best consequents per antecedent (lift, then confidence, then sku).

    Partitioned by whichever of period_id / store_cluster_id the frame carries plus
    antecedent_sku.  The rank is dropped unless ``rank_col`` names a column to keep it in
    (the recommendation mart calls it rec_rank).
    """
    n = int(n)
    if n <= 0:
        raise ValueError("n must be positive, got %r" % n)
    partition = group_keys(df, ["antecedent_sku"])
    order = [F.col("lift").desc_nulls_last(), F.col("confidence").desc_nulls_last(), F.col("consequent_sku").asc()]
    column = rank_col or "_consequent_rank"
    ranked = df.withColumn(column, F.row_number().over(Window.partitionBy(*partition).orderBy(*order)))
    ranked = ranked.where(F.col(column) <= n)
    return ranked if rank_col else ranked.drop(column)


def prune_pairs(metrics_df, min_pair_txn_count=25, min_lift=1.0, min_confidence=0.0, max_consequents=200):
    """Drop weak associations, then keep the top ``max_consequents`` per antecedent.

    Lift below 1 means the skus are bought together *less* often than chance; merchandising
    only uses positive associations.  Rows with an undefined lift are dropped as well.
    """
    pruned = metrics_df.where(F.col("lift").isNotNull())
    if min_pair_txn_count:
        pruned = pruned.where(F.col("pair_txn_count") >= int(min_pair_txn_count))
    if min_lift is not None:
        pruned = pruned.where(F.col("lift") >= float(min_lift))
    if min_confidence:
        pruned = pruned.where(F.col("confidence") >= float(min_confidence))
    if max_consequents:
        pruned = top_n_per_antecedent(pruned, max_consequents)
    return pruned


def to_output_frame(metrics_df, load_ts=None):
    """Select the basket_affinity_pairs columns (partition column last) with load_ts."""
    frame = add_audit_columns(metrics_df, load_ts)
    return frame.select(
        F.col("antecedent_sku"), F.col("consequent_sku"),
        F.col("antecedent_category_cd"), F.col("consequent_category_cd"),
        F.col("store_cluster_id").cast(IntegerType()).alias("store_cluster_id"),
        F.col("pair_txn_count").cast("bigint").alias("pair_txn_count"),
        F.col("antecedent_txn_count").cast("bigint").alias("antecedent_txn_count"),
        F.col("consequent_txn_count").cast("bigint").alias("consequent_txn_count"),
        F.col("total_txn_count").cast("bigint").alias("total_txn_count"),
        F.col("support").cast("double").alias("support"),
        F.col("confidence").cast("double").alias("confidence"),
        F.col("lift").cast("double").alias("lift"),
        F.col("conviction").cast("double").alias("conviction"),
        F.col("load_ts"),
        F.col("period_id"),
    )


# =======================================================================================
# volume estimates and summaries
# =======================================================================================
def estimate_pair_volume(baskets_df):
    """Single-row aggregate of a basket frame: baskets, candidate pairs, basket sizes.

    ``candidate_pairs`` = sum of n*(n-1)/2 is the row count the self-join will produce
    before any threshold.  Returns a dict of plain Python numbers (0 for an empty frame).
    """
    size = F.col("basket_size").cast("bigint")
    row = baskets_df.agg(
        F.count(F.lit(1)).alias("baskets"),
        F.sum(size * (size - F.lit(1)) / F.lit(2)).alias("candidate_pairs"),
        F.avg("basket_size").alias("avg_basket_size"),
        F.max("basket_size").alias("max_basket_size"),
    ).collect()[0]
    return collections.OrderedDict([
        ("baskets", int(row["baskets"] or 0)),
        ("candidate_pairs", int(row["candidate_pairs"] or 0)),
        ("avg_basket_size", round(float(row["avg_basket_size"] or 0.0), 3)),
        ("max_basket_size", int(row["max_basket_size"] or 0)),
    ])


def estimate_runtime_hours(candidate_pairs, pairs_per_hour):
    """Rough pair-stage runtime from the candidate pair count (heavy profile throughput)."""
    if not pairs_per_hour or float(pairs_per_hour) <= 0:
        return None
    return round(float(candidate_pairs) / float(pairs_per_hour), 2)


def summarize_pairs(output_df):
    """Per-period summary of written pairs: rows, antecedents, clusters, median lift."""
    rows = (output_df.groupBy("period_id")
                     .agg(F.count(F.lit(1)).alias("pair_rows"),
                          F.approx_count_distinct("antecedent_sku").alias("antecedent_skus"),
                          F.countDistinct("store_cluster_id").alias("clusters"),
                          F.expr("percentile_approx(lift, 0.5)").alias("median_lift"),
                          F.max("total_txn_count").alias("max_cluster_baskets"))
                     .orderBy("period_id")
                     .collect())
    summary = collections.OrderedDict()
    for row in rows:
        summary[row["period_id"]] = collections.OrderedDict([
            ("pair_rows", int(row["pair_rows"])),
            ("antecedent_skus", int(row["antecedent_skus"])),
            ("clusters", int(row["clusters"])),
            ("median_lift", round(float(row["median_lift"]), 4) if row["median_lift"] is not None else None),
            ("max_cluster_baskets", int(row["max_cluster_baskets"] or 0)),
        ])
    return summary


def cluster_volume_breakdown(totals_df):
    """Baskets and candidate pairs per period x cluster (≤ 7 rows per period) for the audit log."""
    keys = group_keys(totals_df)
    rows = totals_df.select(*(keys + ["total_txn_count", "candidate_pairs"])).orderBy(*keys).collect()
    breakdown = collections.OrderedDict()
    for row in rows:
        label = "/".join(str(row[k]) for k in keys) or "all"
        breakdown[label] = (int(row["total_txn_count"] or 0), int(row["candidate_pairs"] or 0))
    return breakdown


#: invariant name -> condition that must hold for every published row
AFFINITY_INVARIANTS = collections.OrderedDict([
    ("pair_le_antecedent", "pair_txn_count <= antecedent_txn_count"),
    ("pair_le_consequent", "pair_txn_count <= consequent_txn_count"),
    ("antecedent_le_total", "antecedent_txn_count <= total_txn_count"),
    ("consequent_le_total", "consequent_txn_count <= total_txn_count"),
    ("support_in_range", "support > 0 AND support <= 1"),
    ("confidence_in_range", "confidence > 0 AND confidence <= 1"),
    ("support_le_confidence", "support <= confidence + 1e-12"),
    ("lift_positive", "lift > 0"),
    ("not_self_pair", "antecedent_sku <> consequent_sku"),
    ("category_known", "antecedent_category_cd IS NOT NULL AND consequent_category_cd IS NOT NULL"),
])


#: invariants whose failure stops the write (an unknown category only warns)
BLOCKING_INVARIANTS = frozenset(name for name in AFFINITY_INVARIANTS if name != "category_known")


def validate_affinity_frame(df, invariants=None):
    """Count rows violating each invariant in one aggregate; returns {name: violations}.

    A violation means the counts were joined across the wrong period/cluster (it happened
    once when store clusters were re-numbered mid-year, RDE-1744) - never publish those.
    """
    checks = invariants or AFFINITY_INVARIANTS
    aggregates = [F.sum(F.when(F.coalesce(F.expr(condition), F.lit(False)), F.lit(0)).otherwise(F.lit(1)))
                  .alias(name) for name, condition in checks.items()]
    aggregates.append(F.count(F.lit(1)).alias("_rows"))
    row = df.agg(*aggregates).collect()[0]
    result = collections.OrderedDict((name, int(row[name] or 0)) for name in checks)
    result["_rows"] = int(row["_rows"] or 0)
    return result


def top_pairs(df, top_pct=5, min_pair_txn_count=100):
    """The strongest ``top_pct`` % of pairs by lift per period x cluster (well supported pairs only)."""
    keys = group_keys(df)
    candidates = df.where(F.col("pair_txn_count") >= int(min_pair_txn_count))
    percentile = F.ntile(100).over(Window.partitionBy(*keys).orderBy(F.col("lift").desc()))
    return (candidates.withColumn("_lift_percentile", percentile)
                      .where(F.col("_lift_percentile") <= int(top_pct))
                      .select(*(keys + ["antecedent_sku", "consequent_sku"])))


def pair_stability(current_df, previous_df, top_pct=5, min_pair_txn_count=100):
    """Share of the current period's top pairs that were also top pairs in the previous period.

    Merchandising only trusts associations that survive from one period to the next; the
    usual retention is 55-65 %.  Much lower values mean a catalogue re-mapping split skus
    between periods.  Returns (top_pairs, carried, retention_pct) as plain numbers.
    """
    join_cols = ["store_cluster_id", "antecedent_sku", "consequent_sku"]
    current = top_pairs(current_df, top_pct, min_pair_txn_count).select(*join_cols).distinct()
    previous = top_pairs(previous_df, top_pct, min_pair_txn_count).select(*join_cols).distinct()
    flagged = current.join(previous.withColumn("_carried", F.lit(1)), join_cols, "left")
    row = flagged.agg(F.count(F.lit(1)).alias("top_pairs"),
                      F.sum(F.coalesce(F.col("_carried"), F.lit(0))).alias("carried")).collect()[0]
    total, carried = int(row["top_pairs"] or 0), int(row["carried"] or 0)
    retention = round(100.0 * carried / total, 1) if total else None
    return total, carried, retention


def category_affinity_summary(df, min_pair_baskets=1000, limit=20):
    """Weighted lift of cross-category associations, strongest first (merchandising deck)."""
    cross = df.where(F.col("antecedent_category_cd") != F.col("consequent_category_cd"))
    rows = (cross.groupBy("antecedent_category_cd", "consequent_category_cd")
                 .agg(F.count(F.lit(1)).alias("sku_pairs"),
                      F.sum("pair_txn_count").alias("pair_baskets"),
                      (F.sum(F.col("lift") * F.col("pair_txn_count")) / F.sum("pair_txn_count")).alias("weighted_lift"))
                 .where(F.col("pair_baskets") >= int(min_pair_baskets))
                 .orderBy(F.col("weighted_lift").desc(), "antecedent_category_cd", "consequent_category_cd")
                 .limit(int(limit))
                 .collect())
    return [(row["antecedent_category_cd"], row["consequent_category_cd"], int(row["sku_pairs"]),
             int(row["pair_baskets"]), round(float(row["weighted_lift"]), 3)) for row in rows]


def _as_bool(value):
    if isinstance(value, bool):
        return value
    return str(value).strip().lower() in ("1", "true", "yes", "y", "on")


# =======================================================================================
# job
# =======================================================================================
class BasketAffinityJob(SparkJob):
    """Basket affinity pairs per fiscal period and store cluster (rolling or backfill)."""

    job_name = "feat_basket_affinity"
    pipeline = "market_basket"
    input_tables = (
        Tables.FACT_SALES_LINE,
        Tables.FACT_SALES_TXN,
        Tables.V_PRODUCT_CURRENT,
        Tables.FEAT_STORE_PERFORMANCE,
        Tables.FEAT_BASKET_AFFINITY_PAIRS,
    )
    output_tables = (Tables.FEAT_BASKET_AFFINITY_PAIRS,)
    spark_profile = "heavy"

    MODES = ("rolling", "backfill")

    def __init__(self, spark, config, run_date, dry_run=False, params=None):
        super(BasketAffinityJob, self).__init__(spark, config, run_date, dry_run=dry_run, params=params)
        self._heavy_params = self.config.get("heavy_jobs.%s.params" % HEAVY_JOB_KEY) or {}
        self.period_metrics = collections.OrderedDict()

    # ---------------------------------------------------------------------------------
    # settings
    # ---------------------------------------------------------------------------------
    def setting(self, name, cast=None):
        """--param > heavy_jobs.basket_affinity_history.params > DEFAULTS."""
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
            if cast is list:
                if isinstance(value, (list, tuple)):
                    return [str(v).strip() for v in value if str(v).strip()]
                return [v.strip() for v in str(value).split(",") if v.strip()]
            return cast(value)
        except (TypeError, ValueError) as exc:
            raise ConfigError("invalid value %r for basket affinity setting %s: %s" % (value, name, exc), key=name)

    @property
    def mode(self):
        mode = str(self.setting("mode") or "rolling").strip().lower()
        if mode not in self.MODES:
            raise ConfigError("unknown mode %r for %s (expected one of %s)" % (mode, self.job_name, self.MODES),
                              key="mode")
        return mode

    def basket_size_limits(self):
        min_size = self.config.get_int("business.basket_min_size", 2)
        max_size = self.config.get_int("business.basket_max_size", 40)
        min_size = int(self.param("basket_min_size", min_size, cast=int))
        max_size = int(self.param("basket_max_size", max_size, cast=int))
        if min_size < 2 or max_size < min_size:
            raise ConfigError("invalid basket size limits min=%s max=%s" % (min_size, max_size),
                              key="business.basket_min_size")
        return min_size, max_size

    def pre_checks(self):
        super(BasketAffinityJob, self).pre_checks()
        mode = self.mode
        if mode == "backfill" and not (self.param("start_date") and self.param("end_date")):
            raise ConfigError("backfill mode needs --start-date and --end-date", key="start_date")
        if self.setting("salt_buckets", int) < 1:
            raise ConfigError("salt_buckets must be >= 1", key="salt_buckets")
        if not 0 < self.setting("hot_sku_threshold", float) < 1:
            raise ConfigError("hot_sku_threshold is a fraction of baskets (0..1)", key="hot_sku_threshold")
        self.basket_size_limits()

    # ---------------------------------------------------------------------------------
    # period selection
    # ---------------------------------------------------------------------------------
    def existing_periods(self, period_ids):
        """period_id partitions of basket_affinity_pairs among ``period_ids`` (≤ 13 rows)."""
        if not period_ids:
            return set()
        clause = "period_id IN (%s)" % ", ".join("'%s'" % p for p in sorted(period_ids))
        rows = (self.read_table(Tables.FEAT_BASKET_AFFINITY_PAIRS, clause, columns=["period_id"])
                    .distinct().collect())
        return set(row["period_id"] for row in rows)

    def rolling_targets(self):
        """Periods to compute in rolling mode (newest first in priority, returned oldest first)."""
        windows = rolling_period_windows(self.run_date, self.setting("rolling_periods", int))
        if not windows:
            return [], "no completed fiscal period before %s" % self.run_date_str
        forced = set(self.setting("force_periods", list) or [])
        latest = windows[-1]
        existing = self.existing_periods([w.period_id for w in windows])
        days_after_end = (self.run_date - latest.end).days
        in_late_window = days_after_end <= self.setting("late_window_days", int)

        targets = []
        if latest.period_id not in existing or in_late_window or latest.period_id in forced:
            targets.append(latest)
        missing = [w for w in reversed(windows[:-1]) if w.period_id not in existing or w.period_id in forced]
        fill_limit = self.setting("max_fill_periods", int)
        if len(missing) > fill_limit:
            self.logger.warning("%d periods missing from the rolling window, filling the newest %d this run: %s",
                                len(missing), fill_limit, ", ".join(w.period_id for w in missing))
        targets.extend(missing[:fill_limit])
        self.add_metric("rolling_window", "%s..%s" % (windows[0].period_id, latest.period_id))
        self.add_metric("periods_already_present", len(existing))
        self.add_metric("late_window_recompute", bool(in_late_window and latest.period_id in existing))
        if not targets:
            return [], "all %d periods %s..%s present and %s is outside the late-arrival window" % (
                len(windows), windows[0].period_id, latest.period_id, latest.period_id)
        return sorted(targets, key=lambda w: w.start), None

    def backfill_targets(self):
        start = self.param("start_date", cast="date")
        end = self.param("end_date", cast="date")
        windows = backfill_period_windows(start, end)
        if not windows:
            return [], "no fiscal period between %s and %s" % (start, end)
        if windows[0].start != start or windows[-1].end != end:
            self.logger.warning("Backfill range %s..%s widened to whole fiscal periods %s..%s (%s..%s)",
                                start, end, windows[0].period_id, windows[-1].period_id,
                                windows[0].start, windows[-1].end)
        limit = self.setting("max_backfill_periods", int)
        if len(windows) > limit:
            raise ConfigError("backfill of %d periods exceeds max_backfill_periods=%d; split the range or raise "
                              "the limit in heavy_jobs.yaml" % (len(windows), limit), key="max_backfill_periods")
        if self.param("resume", False, cast=bool):
            existing = self.existing_periods([w.period_id for w in windows])
            if existing:
                self.logger.info("resume=true: skipping %d period(s) already built: %s", len(existing),
                                 ", ".join(sorted(existing)))
            windows = [w for w in windows if w.period_id not in existing]
            if not windows:
                return [], "every period of %s..%s is already built" % (start, end)
        return windows, None

    # ---------------------------------------------------------------------------------
    # reference data
    # ---------------------------------------------------------------------------------
    def load_products(self):
        products = self.read_table(Tables.V_PRODUCT_CURRENT, columns=list(PRODUCT_COLUMNS))
        return eligible_products(products, self.setting("excluded_departments", list))

    def load_store_clusters(self, windows):
        last_period = max(w.period_id for w in windows)
        assignments = self.read_table(Tables.FEAT_STORE_PERFORMANCE, "fiscal_period_id <= '%s'" % last_period,
                                      columns=list(CLUSTER_COLUMNS))
        clusters = resolve_store_clusters(self.spark, assignments, [w.period_id for w in windows])
        return clusters

    # ---------------------------------------------------------------------------------
    # one pass (one or more periods)
    # ---------------------------------------------------------------------------------
    def read_pass_inputs(self, windows):
        start, end = windows[0].start, windows[-1].end
        date_filter = self.partition_range_filter("sale_dt", start, end)
        lines = self.read_table(Tables.FACT_SALES_LINE, date_filter, columns=list(LINE_COLUMNS))
        txns = self.read_table(Tables.FACT_SALES_TXN, date_filter, columns=list(TXN_COLUMNS))
        return lines, txns

    def build_pass_baskets(self, windows, products, store_clusters):
        min_size, max_size = self.basket_size_limits()
        lines, txns = self.read_pass_inputs(windows)
        txn_keys = multi_item_transactions(txns, min_size)
        if len(windows) == 1:
            baskets = build_baskets(lines, products, txn_keys_df=txn_keys, min_size=min_size, max_size=max_size,
                                    period_id=windows[0].period_id)
        else:
            calendar = fiscal_calendar_frame(self.spark, windows)
            baskets = build_baskets(lines, products, calendar_df=calendar, txn_keys_df=txn_keys,
                                    min_size=min_size, max_size=max_size)
        return attach_store_clusters(baskets, store_clusters)

    def guard_volume(self, label, volume, period_count):
        """Stop before pair generation when the candidate volume is implausible (INC-4471)."""
        limit = self.setting("max_candidate_pairs_per_period", float) * max(1, period_count)
        estimate = estimate_runtime_hours(volume["candidate_pairs"], self.setting("pairs_per_cluster_hour", float))
        self.logger.info("%s: %d baskets, %d candidate pairs (avg size %.2f, max %d), pair stage estimate %s h",
                         label, volume["baskets"], volume["candidate_pairs"], volume["avg_basket_size"],
                         volume["max_basket_size"], estimate if estimate is not None else "?")
        if volume["candidate_pairs"] > limit:
            raise DataQualityError(
                "%s: %d candidate pairs exceed the guard of %d - check business.basket_max_size and for duplicated "
                "fact_sales_line partitions before re-running" % (label, volume["candidate_pairs"], int(limit)),
                rule_id="BASKET_PAIR_VOLUME", details=dict(volume))
        return estimate

    def compute_pass(self, windows, products, store_clusters, cache):
        """Baskets -> counts -> salted pairs -> metrics -> pruned output frame for a pass.

        Frames cached on the way are appended to ``cache``; the caller releases them once
        the pass is written.
        """
        label = windows[0].period_id if len(windows) == 1 else "%s..%s" % (windows[0].period_id,
                                                                         windows[-1].period_id)
        baskets = self.build_pass_baskets(windows, products, store_clusters)
        baskets = baskets.persist(StorageLevel.MEMORY_AND_DISK)
        cache.append(baskets)
        if self.setting("truncate_lineage", bool):
            # the basket frame is read four times (volume, item counts, hot skus, pairs);
            # a local checkpoint keeps retries of the pair stage from re-scanning 20B lines
            baskets = baskets.localCheckpoint(eager=True)
            cache.append(baskets)
        volume = estimate_pair_volume(baskets)
        if volume["baskets"] == 0:
            self.logger.warning("%s: no baskets after filtering - nothing written for this pass", label)
            return None, volume, None
        estimate = self.guard_volume(label, volume, len(windows))

        item_counts, totals = count_item_support(baskets)
        item_counts = item_counts.persist(StorageLevel.MEMORY_AND_DISK)
        totals = totals.persist(StorageLevel.MEMORY_AND_DISK)
        cache.extend([item_counts, totals])
        breakdown = cluster_volume_breakdown(totals)
        for cluster_label, (cluster_baskets, cluster_pairs) in breakdown.items():
            self.logger.info("  %s: %d baskets, %d candidate pairs", cluster_label, cluster_baskets, cluster_pairs)

        hot_threshold = self.setting("hot_sku_threshold", float)
        hot_skus = identify_hot_skus(item_counts, totals, hot_threshold).persist(StorageLevel.MEMORY_AND_DISK)
        cache.append(hot_skus)
        hot_count = hot_skus.count()
        self.logger.info("%s: %d hot sku x cluster combinations above %.2f%% of baskets, salt_buckets=%d",
                         label, hot_count, hot_threshold * 100, self.setting("salt_buckets", int))
        self.increment_metric("hot_sku_cluster_rows", hot_count)

        partials = generate_pairs(baskets, hot_sku_threshold=hot_threshold,
                                  salt_buckets=self.setting("salt_buckets", int), hot_skus=hot_skus)
        pair_counts = aggregate_pair_counts(partials, self.setting("min_pair_txn_count", int))
        metrics = compute_affinity_metrics(pair_counts, item_counts, totals)
        metrics = attach_categories(metrics, products)
        pruned = prune_pairs(metrics,
                             min_pair_txn_count=self.setting("min_pair_txn_count", int),
                             min_lift=self.setting("min_lift", float),
                             min_confidence=self.setting("min_confidence", float),
                             max_consequents=self.setting("max_consequents", int))
        return to_output_frame(pruned), volume, estimate

    def validate_pass(self, output, label):
        """Block the write when count invariants fail; unknown categories only warn."""
        violations = validate_affinity_frame(output)
        rows = violations.pop("_rows")
        blocking = dict((name, count) for name, count in violations.items()
                        if count and name in BLOCKING_INVARIANTS)
        warnings = dict((name, count) for name, count in violations.items()
                        if count and name not in BLOCKING_INVARIANTS)
        if warnings:
            self.logger.warning("%s: %s of %d rows (products missing from v_product_current?)", label,
                                ", ".join("%s=%d" % item for item in sorted(warnings.items())), rows)
        if blocking:
            raise DataQualityError("%s: basket affinity invariants violated (%s) - not published" % (
                label, ", ".join("%s=%d" % item for item in sorted(blocking.items()))),
                rule_id="BASKET_AFFINITY_INVARIANTS", details=blocking)
        return rows

    def check_stability(self, output, window):
        """Compare the top pairs of a freshly built period with the published previous period."""
        previous = period_window(fiscal_period_info(window.start - ONE_DAY))
        previous_df = self.read_table(Tables.FEAT_BASKET_AFFINITY_PAIRS,
                                      self.partition_filter("period_id", previous.period_id))
        current_df = output.where(F.col("period_id") == window.period_id)
        min_pairs = 4 * self.setting("min_pair_txn_count", int)
        total, carried, retention = pair_stability(current_df, previous_df, self.setting("stability_top_pct", int),
                                                   min_pairs)
        if retention is None:
            self.logger.info("%s: no comparable top pairs in %s, stability not checked", window.period_id,
                             previous.period_id)
            return None
        self.logger.info("%s: %d of %d top pairs carried over from %s (%.1f%%)", window.period_id, carried,
                         total, previous.period_id, retention)
        if retention < self.setting("stability_min_retention_pct", float):
            self.logger.warning("%s: top-pair retention %.1f%% vs %s is unusually low - check for a catalogue "
                                "re-mapping or a store cluster re-numbering", window.period_id, retention,
                                previous.period_id)
        return retention

    def write_pass(self, output):
        # Spark 2.4 cannot write Hive-compatible bucket files; with enforcement on the insert
        # into the bucketed table fails. Hive reads the files unbucketed (no bucket map joins
        # on this table), the Hive history file rewrites the partitions properly bucketed.
        self.spark.conf.set("hive.enforce.bucketing", "false")
        self.spark.conf.set("hive.enforce.sorting", "false")
        self.write_table(output, Tables.FEAT_BASKET_AFFINITY_PAIRS, mode="overwrite", partition_cols=["period_id"])

    def process_pass(self, windows, products, store_clusters):
        label = ",".join(w.period_id for w in windows)
        cache = []
        summary, retention = {}, {}
        try:
            with Timer() as timer:
                output, volume, estimate = self.compute_pass(windows, products, store_clusters, cache)
                if output is None:
                    for window in windows:
                        self.period_metrics[window.period_id] = collections.OrderedDict(
                            [("baskets", 0), ("status", "EMPTY")])
                    return 0
                output = output.persist(StorageLevel.MEMORY_AND_DISK)
                cache.append(output)
                if self.setting("validate_output", bool):
                    self.validate_pass(output, label)
                self.write_pass(output)
                if self.setting("collect_summary", bool):
                    summary = summarize_pairs(output)
                    for row in category_affinity_summary(output, self.setting("category_summary_min_baskets", int),
                                                         limit=10):
                        self.logger.info("  category affinity %s -> %s: %d sku pairs, %d baskets, lift %.3f", *row)
                if self.setting("stability_check", bool):
                    for window in windows:
                        retention[window.period_id] = self.check_stability(output, window)
        finally:
            for frame in reversed(cache):
                try:
                    frame.unpersist()
                except Exception:  # pylint: disable=broad-except
                    self.logger.debug("unpersist failed for a pass frame", exc_info=True)
        written = 0
        for window in windows:
            stats = collections.OrderedDict(summary.get(window.period_id) or {})
            stats.setdefault("pair_rows", None)
            stats["baskets"] = volume["baskets"] if len(windows) == 1 else None
            stats["candidate_pairs"] = volume["candidate_pairs"] if len(windows) == 1 else None
            stats["estimated_pair_hours"] = estimate
            stats["top_pair_retention_pct"] = retention.get(window.period_id)
            stats["status"] = "WRITTEN"
            self.period_metrics[window.period_id] = stats
            written += 1
        self.logger.info("Pass %s written in %.1f min (%d candidate pairs)", label, timer.elapsed / 60.0,
                         volume["candidate_pairs"])
        self.increment_metric("candidate_pairs", volume["candidate_pairs"])
        self.increment_metric("baskets", volume["baskets"])
        return written

    def plan(self, passes, products, store_clusters, mode):
        """``plan_only=true``: basket volumes and pair-stage estimates per pass, nothing written.

        Operators run this on Friday before a weekend backfill to check that the estimate
        fits the coordinator timeout (2880 minutes) and to pick ``periods_per_pass``.
        """
        metrics = collections.OrderedDict([("mode", mode), ("plan_only", True), ("passes", len(passes))])
        total_pairs, total_hours = 0, 0.0
        for index, pass_windows in enumerate(passes, start=1):
            label = ",".join(w.period_id for w in pass_windows)
            baskets = self.build_pass_baskets(pass_windows, products, store_clusters)
            volume = estimate_pair_volume(baskets)
            hours = estimate_runtime_hours(volume["candidate_pairs"], self.setting("pairs_per_cluster_hour", float))
            limit = self.setting("max_candidate_pairs_per_period", float) * len(pass_windows)
            over_guard = volume["candidate_pairs"] > limit
            self.logger.info("plan %d/%d %s: baskets=%d candidate_pairs=%d avg_size=%.2f est_hours=%s%s", index,
                             len(passes), label, volume["baskets"], volume["candidate_pairs"],
                             volume["avg_basket_size"], hours, " OVER GUARD" if over_guard else "")
            metrics["%s.baskets" % label] = volume["baskets"]
            metrics["%s.candidate_pairs" % label] = volume["candidate_pairs"]
            metrics["%s.estimated_pair_hours" % label] = hours
            if over_guard:
                metrics["%s.over_guard" % label] = True
            total_pairs += volume["candidate_pairs"]
            total_hours += hours or 0.0
        metrics["candidate_pairs"] = total_pairs
        metrics["estimated_pair_hours"] = round(total_hours, 2)
        timeout_hours = self.config.get_float("heavy_jobs.%s.estimated_runtime_hours.max" % HEAVY_JOB_KEY, None)
        if timeout_hours and total_hours > timeout_hours:
            self.logger.warning("Estimated pair stage %.1f h exceeds the documented maximum of %.1f h",
                                total_hours, timeout_hours)
        return metrics

    # ---------------------------------------------------------------------------------
    # execute
    # ---------------------------------------------------------------------------------
    def execute(self):
        mode = self.mode
        self.add_metric("mode", mode)
        if mode == "backfill":
            windows, skip_reason = self.backfill_targets()
        else:
            windows, skip_reason = self.rolling_targets()
        if not windows:
            return self.skip(skip_reason, mode=mode)

        self.logger.info("%s mode: %d period(s) to build: %s", mode, len(windows),
                         ", ".join(w.period_id for w in windows))
        products = self.load_products().persist(StorageLevel.MEMORY_AND_DISK)
        store_clusters = self.load_store_clusters(windows).persist(StorageLevel.MEMORY_AND_DISK)
        passes = group_passes(windows, self.setting("periods_per_pass", int))
        if self.param("plan_only", False, cast=bool):
            try:
                return self.plan(passes, products, store_clusters, mode)
            finally:
                products.unpersist()
                store_clusters.unpersist()
        failed, written = [], 0
        fail_fast = self.param("fail_fast", True, cast=bool)
        try:
            for index, pass_windows in enumerate(passes, start=1):
                self.logger.info("Pass %d/%d: %s (%s..%s)", index, len(passes),
                                 ",".join(w.period_id for w in pass_windows), pass_windows[0].start,
                                 pass_windows[-1].end)
                try:
                    written += self.process_pass(pass_windows, products, store_clusters)
                except DataQualityError:
                    raise
                except Exception as exc:  # pylint: disable=broad-except
                    if fail_fast or mode != "backfill":
                        raise
                    self.logger.exception("Pass %d failed, continuing with the next one (fail_fast=false)", index)
                    for window in pass_windows:
                        failed.append(window.period_id)
                        self.period_metrics[window.period_id] = collections.OrderedDict(
                            [("status", "FAILED"), ("error", str(exc)[:200])])
        finally:
            products.unpersist()
            store_clusters.unpersist()

        metrics = collections.OrderedDict([
            ("mode", mode),
            ("periods_requested", len(windows)),
            ("periods_written", written),
            ("first_period", windows[0].period_id),
            ("last_period", windows[-1].period_id),
        ])
        for period_id, stats in self.period_metrics.items():
            for key, value in stats.items():
                if value is not None:
                    metrics["%s.%s" % (period_id, key)] = value
        if failed:
            metrics["status"] = STATUS_PARTIAL
            metrics["partial_reason"] = "periods failed: %s (re-run with resume=true)" % ", ".join(failed)
            metrics["failed_periods"] = ",".join(failed)
        return metrics


def describe_period(as_of):
    """Human readable fiscal period of a date, used in log lines of the runner scripts."""
    info = fiscal_period_info(as_of)
    return "%s (%s..%s, %d days)" % (format_fiscal_period_id(info.fiscal_year, info.fiscal_period),
                                     info.period_start, info.period_end,
                                     (info.period_end - info.period_start).days + 1)


def candidate_pairs_for_size(basket_size):
    """n*(n-1)/2 - used by the tuning notebook to size basket_max_size."""
    n = int(basket_size)
    return n * (n - 1) // 2 if n > 1 else 0


def main(argv=None):
    return BasketAffinityJob.main(argv)


if __name__ == "__main__":
    import sys
    sys.exit(main())
