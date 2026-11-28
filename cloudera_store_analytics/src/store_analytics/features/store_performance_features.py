"""
Fiscal period store performance features (``synth_features.store_performance_features``).

Runs on the last day of a fiscal period (or ``--param fiscal_period_id=FY2023P12`` /
``force=true`` for re-runs) and writes partition ``fiscal_period_id``.  One row per store
with sales in the period.

* net sales, transactions, average ticket, units per transaction, margin % - fact_sales_txn
  (USD; return transactions reduce net sales and margin but are not transactions);
* comp sales growth % - versus the same fiscal period last year, dates shifted by 364 days
  so weekdays line up; only for stores ``is_comparable`` in dim_store and with LY sales;
* return rate % - fact_returns refunds / gross sales; stock-out rate % - stocked-out SKU days /
  SKU days in fact_inventory_daily; loyalty penetration % - member transactions / transactions;
* sales per square foot - net sales / dim_store.sq_footage;
* store cluster - ``analytics.store_clustering.assign_store_clusters`` with the published
  centroids of ``models.store_clustering_kmeans`` (champion version) so cluster ids stay
  stable between periods; ``--param refit_clusters=true`` fits k-means afresh.  When
  clustering fails the previous period's assignment is carried forward and the run ends
  PARTIAL (basket affinity and elasticity group by cluster, so a NULL cluster would drop
  stores from both).

Percentages are percent units with 4 decimals, like common.business_rules.
"""
import collections
import importlib

from pyspark.sql import functions as F

from store_analytics.common.constants import STATUS_PARTIAL
from store_analytics.common.dataframe_utils import to_decimal
from store_analytics.common.date_utils import (
    fiscal_period_bounds,
    format_fiscal_period_id,
    parse_fiscal_period_id,
    previous_fiscal_period,
    same_day_last_year,
)
from store_analytics.common.table_registry import Tables
from store_analytics.features.feature_base import CADENCE_PERIOD_END, FeatureJob
from store_analytics.features.feature_definitions import GROUP_STORE_PERFORMANCE, STORE_CLUSTER_FEATURES

CLUSTERING_MODULE = "store_analytics.analytics.store_clustering"
CLUSTER_MODEL_NAME = "store_clustering_kmeans"
DEFAULT_K = 6
DEFAULT_SEED = 42

TXN_COLUMNS = ["txn_id", "store_id", "loyalty_id", "unit_count", "gross_amt", "net_amt_usd", "margin_amt",
               "is_return_txn", "sale_dt"]


def period_window(fiscal_period):
    """``(start, end, ly_start, ly_end)`` of a fiscal period id."""
    year, period = parse_fiscal_period_id(fiscal_period)
    start, end = fiscal_period_bounds(year, period)
    return start, end, same_day_last_year(start), same_day_last_year(end)


def _pct(numerator, denominator):
    return F.when(denominator.isNotNull() & (denominator != 0), F.lit(100.0) * numerator / denominator)


def sales_metrics(txn_df):
    """Per store: net sales, gross sales, margin, purchase txns, units, member txns."""
    is_purchase = ~F.coalesce(F.col("is_return_txn"), F.lit(False))
    member = F.col("loyalty_id").isNotNull() & (F.trim(F.col("loyalty_id")) != "")
    return txn_df.groupBy("store_id").agg(
        F.sum(F.col("net_amt_usd").cast("double")).alias("net_sales_amt"),
        F.sum(F.when(is_purchase, F.col("net_amt_usd").cast("double"))).alias("_purchase_amt"),
        F.sum(F.col("margin_amt").cast("double")).alias("_margin_amt"),
        F.countDistinct(F.when(is_purchase, F.col("txn_id"))).alias("txn_count"),
        F.sum(F.when(is_purchase, F.col("unit_count"))).alias("_units"),
        F.countDistinct(F.when(is_purchase & member, F.col("txn_id"))).alias("_member_txns"))


def ly_sales(txn_ly_df):
    return txn_ly_df.groupBy("store_id").agg(F.sum(F.col("net_amt_usd").cast("double")).alias("_ly_net_sales"))


def return_metrics(returns_df):
    return returns_df.groupBy("store_id").agg(F.sum(F.abs(F.col("refund_amt_usd").cast("double")))
                                              .alias("_refund_amt"))


def stockout_metrics(inventory_df):
    return inventory_df.groupBy("store_id").agg(
        F.count(F.lit(1)).alias("_sku_days"),
        F.sum(F.when(F.coalesce(F.col("is_stockout"), F.lit(False)), 1).otherwise(0)).alias("_stockout_days"))


def compute_store_metrics(sales_df, ly_df, returns_df, stockouts_df, stores_df):
    """Assemble the period metrics per store (rows only for stores with sales)."""
    stores = stores_df.select("store_id", F.col("store_sk").cast("bigint").alias("store_sk"), "sq_footage",
                              F.coalesce(F.col("is_comparable"), F.lit(False)).alias("_is_comparable"))
    joined = (sales_df.join(stores, "store_id", "left")
              .join(ly_df, "store_id", "left")
              .join(returns_df, "store_id", "left")
              .join(stockouts_df, "store_id", "left"))
    net = F.col("net_sales_amt")
    comp = F.when(F.col("_is_comparable") & (F.col("_ly_net_sales") > 0),
                  F.lit(100.0) * (net - F.col("_ly_net_sales")) / F.col("_ly_net_sales"))
    gross = F.coalesce(F.col("_purchase_amt"), F.lit(0.0))
    return joined.select(
        "store_sk", "store_id",
        to_decimal(net, 18, 2).alias("net_sales_amt"),
        to_decimal(comp, 9, 4).alias("comp_sales_growth_pct"),
        F.col("txn_count").cast("bigint").alias("txn_count"),
        to_decimal(F.when(F.col("txn_count") > 0, F.col("_purchase_amt") / F.col("txn_count")), 18, 2)
         .alias("avg_ticket"),
        to_decimal(F.when(F.col("txn_count") > 0, F.col("_units") / F.col("txn_count")), 9, 4).alias("units_per_txn"),
        to_decimal(_pct(F.col("_margin_amt"), net), 9, 4).alias("margin_pct"),
        to_decimal(F.least(_pct(F.coalesce(F.col("_refund_amt"), F.lit(0.0)), gross), F.lit(100.0)), 9, 4)
         .alias("return_rate"),
        to_decimal(_pct(F.col("_stockout_days"), F.col("_sku_days")), 9, 4).alias("stockout_rate"),
        to_decimal(_pct(F.col("_member_txns"), F.col("txn_count")), 9, 4).alias("loyalty_penetration_pct"),
        to_decimal(F.when(F.col("sq_footage") > 0, net / F.col("sq_footage")), 12, 4).alias("sales_per_sqft"),
    )


def load_centroids(job, model_name=CLUSTER_MODEL_NAME):
    """Published centroids of the clustering champion, or None (k-means is then refit)."""
    version = job.config.get("models.%s.champion_version" % model_name)
    if not version:
        job.logger.warning("models.%s.champion_version is not configured; clusters will be refit", model_name)
        return None, None
    try:
        path = job.paths.model_artifact(model_name, version, "centroids.json")
        from store_analytics.common.hdfs_utils import HdfsClient
        payload = HdfsClient(job.config).read_json(path)
    except Exception as exc:  # pylint: disable=broad-except
        job.logger.warning("Could not load centroids of %s %s: %s", model_name, version, exc)
        return None, version
    # the whole payload is handed over: assign_store_clusters needs the feature names and scaler
    # parameters stored next to the centroid coordinates, not just the coordinates
    return payload, version


def assign_clusters(job, metrics_df, centroids, k=DEFAULT_K, seed=DEFAULT_SEED):
    """Call analytics.store_clustering; returns (frame with cluster columns, mode used)."""
    module = importlib.import_module(CLUSTERING_MODULE)
    features = metrics_df.select(*(["store_sk", "store_id"] + [
        F.coalesce(F.col(c).cast("double"), F.lit(0.0)).alias(c) for c in STORE_CLUSTER_FEATURES]))
    if centroids is not None:
        try:
            clustered = module.assign_store_clusters(job.spark, features, feature_cols=list(STORE_CLUSTER_FEATURES),
                                                     k=k, seed=seed, centroids=centroids)
            return clustered.select("store_id", "store_cluster_id", "cluster_label"), "centroids"
        except Exception as exc:  # pylint: disable=broad-except
            job.logger.warning("Assignment to published centroids failed (%s); refitting k-means", exc)
    clustered = module.assign_store_clusters(job.spark, features, feature_cols=list(STORE_CLUSTER_FEATURES), k=k,
                                             seed=seed, centroids=None)
    return clustered.select("store_id", "store_cluster_id", "cluster_label"), "refit"


class StorePerformanceFeaturesJob(FeatureJob):
    """Fiscal period store KPIs, comp growth and store clusters."""

    job_name = "feat_store_performance"
    pipeline = "exec_kpi"
    input_tables = (Tables.FACT_SALES_TXN, Tables.FACT_RETURNS, Tables.FACT_INVENTORY_DAILY, Tables.DIM_STORE,
                    Tables.FEAT_STORE_PERFORMANCE)
    output_tables = (Tables.FEAT_STORE_PERFORMANCE,)
    spark_profile = "medium"

    feature_table = Tables.FEAT_STORE_PERFORMANCE
    feature_group = GROUP_STORE_PERFORMANCE
    partition_column = "fiscal_period_id"
    cadence = CADENCE_PERIOD_END
    key_columns = ("store_id",)

    def __init__(self, spark, config, run_date, dry_run=False, params=None):
        super(StorePerformanceFeaturesJob, self).__init__(spark, config, run_date, dry_run=dry_run, params=params)
        self.cluster_mode = None
        self.cluster_model_version = None
        self.period = None

    def _read_range(self, table, column, start, end, columns):
        return self.read_table(table, self.range_filter(column, start, end), columns=columns)

    def previous_period_id(self, fiscal_period):
        year, period = parse_fiscal_period_id(fiscal_period)
        prev_year, prev_period = previous_fiscal_period(year, period)
        return format_fiscal_period_id(prev_year, prev_period)

    def carried_clusters(self, fiscal_period):
        """Cluster assignment of the previous period (fallback when clustering fails)."""
        previous = self.previous_period_id(fiscal_period)
        prior = self.read_table(Tables.FEAT_STORE_PERFORMANCE, self.partition_filter("fiscal_period_id", previous),
                                columns=["store_id", "store_cluster_id", "cluster_label"])
        return prior.dropDuplicates(["store_id"]), previous

    def cluster_stores(self, metrics_df, fiscal_period):
        k = self.int_setting("k", "store_cluster_k", int(self.config.get("models.%s.k" % CLUSTER_MODEL_NAME,
                                                                           DEFAULT_K) or DEFAULT_K))
        centroids = None
        if not self.param("refit_clusters", default=False, cast=bool):
            centroids, self.cluster_model_version = load_centroids(self)
        try:
            clusters, self.cluster_mode = assign_clusters(self, metrics_df, centroids, k=k)
        except Exception as exc:  # pylint: disable=broad-except
            clusters, previous = self.carried_clusters(fiscal_period)
            self.cluster_mode = "carried_forward"
            self.logger.error("Store clustering failed (%s); carrying clusters of %s forward", exc, previous)
            self.add_metric("cluster_error", str(exc)[:200])
        self.add_metric("cluster_mode", self.cluster_mode)
        return metrics_df.join(clusters, "store_id", "left")

    def build_features(self):
        fiscal_period = self.partition_value()
        start, end, ly_start, ly_end = period_window(fiscal_period)
        self.period = collections.OrderedDict([("fiscal_period_id", fiscal_period), ("start", str(start)),
                                               ("end", str(end)), ("ly_start", str(ly_start)),
                                               ("ly_end", str(ly_end))])
        if end > self.snapshot_date() and not self.param("force", cast=bool):
            self.logger.warning("Period %s ends %s, after the snapshot %s: metrics cover a partial period",
                                fiscal_period, end, self.snapshot_date())
        self.logger.info("Store performance %s: %s .. %s (LY %s .. %s)", fiscal_period, start, end, ly_start, ly_end)

        txns = self._read_range(Tables.FACT_SALES_TXN, "sale_dt", start, end, TXN_COLUMNS)
        txns_ly = self._read_range(Tables.FACT_SALES_TXN, "sale_dt", ly_start, ly_end, ["store_id", "net_amt_usd"])
        returns = self._read_range(Tables.FACT_RETURNS, "return_dt", start, end, ["store_id", "refund_amt_usd"])
        inventory = self._read_range(Tables.FACT_INVENTORY_DAILY, "snapshot_dt", start, end,
                                     ["store_id", "sku_id", "is_stockout"])
        stores = self.read_table(Tables.DIM_STORE, columns=["store_id", "store_sk", "sq_footage", "is_comparable"])

        metrics = compute_store_metrics(sales_metrics(txns), ly_sales(txns_ly), return_metrics(returns),
                                        stockout_metrics(inventory), stores)
        metrics = self.persist(metrics)
        if not metrics.take(1):
            return None
        return self.cluster_stores(metrics, fiscal_period)

    def metadata_extra(self):
        return collections.OrderedDict([("period", self.period), ("cluster_mode", self.cluster_mode),
                                        ("cluster_model", CLUSTER_MODEL_NAME),
                                        ("cluster_model_version", self.cluster_model_version),
                                        ("cluster_features", list(STORE_CLUSTER_FEATURES))])

    def execute(self):
        metrics = super(StorePerformanceFeaturesJob, self).execute()
        if self.cluster_mode == "carried_forward" and metrics.get("status") is None:
            metrics = collections.OrderedDict(metrics)
            metrics["status"] = STATUS_PARTIAL
            metrics["partial_reason"] = "store clusters carried forward from the previous period"
        return metrics


if __name__ == "__main__":
    import sys
    sys.exit(StorePerformanceFeaturesJob.main())
