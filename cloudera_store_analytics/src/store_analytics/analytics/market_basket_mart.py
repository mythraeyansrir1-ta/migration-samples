"""
Market basket recommendations -- runs ``sql/marts/mart_market_basket_recommendations.hql``.

The affinity pairs of a fiscal period (synth_features.basket_affinity_pairs, written by
feat_basket_affinity after period end) are turned into ranked "frequently bought together"
lists per store cluster by the HQL; this job decides *whether* and *for which period* to run
it, validates the input partition, runs the file through SqlRunner and checks the publication
summary the file ends with against the previous period.

The e-commerce recommendation service reads the lists through
reporting/jdbc_report_publisher.py (jdbc:reporting/ecom.product_recommendations).  The
publisher only ships a period when this job wrote ``_PUBLISH_STATUS.json`` with
``"publish": true`` into ``/data/synthmart/exports/market_basket_recs/<yyyymmdd>/`` --
a cluster whose list coverage collapsed (less than half of last period's SKUs with
recommendations) blocks the publication, the website keeps last period's lists.

History:
    2021-04  MO   cluster lists, triggered from the Oozie marts workflow (RDE-1160)
    2023-01  PN   runs the HQL through SqlRunner instead of a hive2 action (RDE-1862)
    2023-07  PN   coverage gate and publish status file (RDE-2011)
"""
import collections
import json
import logging

from pyspark.sql import functions as F

from store_analytics.common.constants import STATUS_PARTIAL
from store_analytics.common.date_utils import (
    fiscal_period_from_id,
    format_fiscal_period_id,
    parse_fiscal_period_id,
    previous_fiscal_period,
    trailing_fiscal_periods,
)
from store_analytics.common.exceptions import ConfigError, DataQualityError
from store_analytics.common.job_base import SparkJob
from store_analytics.common.table_registry import Tables

LOGGER = logging.getLogger(__name__)

SQL_FILE = "marts/mart_market_basket_recommendations.hql"
EXPORT_NAME = "market_basket_recs"
PUBLISH_STATUS_FILE = "_PUBLISH_STATUS.json"

DEFAULT_MIN_LIFT = 1.2
DEFAULT_TOP_N = 10
#: a cluster must keep at least this share of last period's SKUs with recommendations
DEFAULT_MIN_COVERAGE_RATIO = 0.5
DEFAULT_MIN_PAIRS_PER_CLUSTER = 100
CHAIN_CLUSTER_ID = -1

ClusterSummary = collections.namedtuple("ClusterSummary",
                                        "store_cluster_id skus_with_recs rec_rows avg_lift same_category_pct full_lists")


def target_period_id(run_date, explicit=None):
    """Fiscal period to build: ``explicit`` when given, else the last completed period."""
    if explicit:
        year, period = parse_fiscal_period_id(explicit)
        return format_fiscal_period_id(year, period)
    last = trailing_fiscal_periods(run_date, 1, include_current=False)[0]
    return format_fiscal_period_id(last.fiscal_year, last.fiscal_period)


def prior_period_id(period_id):
    year, period = parse_fiscal_period_id(period_id)
    return format_fiscal_period_id(*previous_fiscal_period(year, period))


def summary_from_rows(rows):
    """Parse the publication summary SELECT at the end of the HQL."""
    summaries = []
    for row in rows or []:
        data = row.asDict() if hasattr(row, "asDict") else dict(row)
        summaries.append(ClusterSummary(
            int(data["store_cluster_id"]), int(data.get("skus_with_recs") or 0), int(data.get("rec_rows") or 0),
            float(data["avg_lift"]) if data.get("avg_lift") is not None else None,
            float(data["same_category_pct"]) if data.get("same_category_pct") is not None else None,
            int(data.get("full_lists") or 0)))
    return sorted(summaries, key=lambda item: item.store_cluster_id)


def coverage_problems(current, previous_counts, min_ratio=DEFAULT_MIN_COVERAGE_RATIO):
    """Clusters whose SKU coverage fell below ``min_ratio`` of the previous period.

    ``previous_counts`` maps store_cluster_id -> skus_with_recs of the previous period;
    clusters new this period are fine, clusters that disappeared are problems.
    """
    problems = []
    current_by_cluster = dict((item.store_cluster_id, item) for item in current)
    for cluster_id, previous in sorted(previous_counts.items()):
        if not previous:
            continue
        now = current_by_cluster.get(cluster_id)
        skus = now.skus_with_recs if now is not None else 0
        if skus < previous * float(min_ratio):
            problems.append({"store_cluster_id": cluster_id, "skus_with_recs": skus, "previous": previous,
                             "ratio": round(float(skus) / previous, 4)})
    return problems


def list_stability(current_recs, prior_recs):
    """Mean Jaccard similarity of the recommendation lists of (cluster, sku) keys present in both periods.

    A sudden drop (lists reshuffled for most SKUs) usually means the affinity input changed --
    a different cluster model or a basket definition change -- rather than shoppers.
    """
    def lists(frame):
        return (frame.groupBy("store_cluster_id", "sku_id")
                .agg(F.collect_set("recommended_sku").alias("recs")))

    joined = lists(current_recs).alias("c").join(lists(prior_recs).alias("p"), ["store_cluster_id", "sku_id"])
    inter = F.size(F.array_intersect(F.col("c.recs"), F.col("p.recs")))
    union = F.size(F.array_union(F.col("c.recs"), F.col("p.recs")))
    row = (joined.select(F.when(union > 0, inter / union).alias("jaccard"))
           .agg(F.count(F.lit(1)).alias("keys"), F.avg("jaccard").alias("mean_jaccard"))
           .collect()[0])
    keys = int(row["keys"] or 0)
    return {"keys_compared": keys,
            "mean_jaccard": round(float(row["mean_jaccard"]), 4) if keys and row["mean_jaccard"] is not None else None}


class MarketBasketMartJob(SparkJob):
    """Build per-cluster product recommendations for the last completed fiscal period."""

    job_name = "mart_market_basket"
    pipeline = "market_basket"
    input_tables = (Tables.FEAT_BASKET_AFFINITY_PAIRS, Tables.V_PRODUCT_CURRENT, Tables.MART_MARKET_BASKET_RECS)
    output_tables = (Tables.MART_MARKET_BASKET_RECS,)
    output_paths = ("hdfs:/data/synthmart/exports/market_basket_recs",)
    spark_profile = "medium"

    def settings(self):
        min_lift = float(self.param("min_lift", self.config.get("market_basket.min_lift", DEFAULT_MIN_LIFT)))
        top_n = int(self.param("top_n", self.config.get("market_basket.top_n", DEFAULT_TOP_N)))
        if min_lift < 1.0:
            raise ConfigError("min_lift below 1.0 recommends products bought together less than by chance",
                              key="min_lift")
        if not 1 <= top_n <= 50:
            raise ConfigError("top_n must be between 1 and 50, got %d" % top_n, key="top_n")
        return {
            "period_id": target_period_id(self.run_date, self.param("period_id")),
            "min_lift": min_lift,
            "top_n": top_n,
            "min_coverage_ratio": float(self.param("min_coverage_ratio", self.config.get(
                "market_basket.min_coverage_ratio", DEFAULT_MIN_COVERAGE_RATIO))),
            "min_pairs_per_cluster": int(self.param("min_pairs_per_cluster", self.config.get(
                "market_basket.min_pairs_per_cluster", DEFAULT_MIN_PAIRS_PER_CLUSTER))),
            "force": bool(self.param("force", False, cast=bool)),
        }

    def sql_params(self, settings):
        # min_lift / top_n are substituted unquoted into the HQL: pass normalised numbers only
        return {"period_id": settings["period_id"], "min_lift": "%.4f" % settings["min_lift"],
                "top_n": str(int(settings["top_n"]))}

    # ---------------------------------------------------------------------------------- checks
    def affinity_profile(self, period_id):
        """Pairs per store cluster in the affinity partition (empty dict = partition missing)."""
        pairs = self.read_table(Tables.FEAT_BASKET_AFFINITY_PAIRS, {"period_id": period_id},
                                columns=["store_cluster_id", "lift"])
        return dict((row["store_cluster_id"], int(row["pairs"])) for row in
                    pairs.groupBy("store_cluster_id").agg(F.count(F.lit(1)).alias("pairs")).collect())

    def existing_recommendations(self, period_id):
        """skus_with_recs per cluster already in the mart for ``period_id``."""
        recs = self.read_table(Tables.MART_MARKET_BASKET_RECS, {"period_id": period_id},
                               columns=["store_cluster_id", "sku_id"])
        return dict((row["store_cluster_id"], int(row["skus"])) for row in
                    recs.groupBy("store_cluster_id").agg(F.countDistinct("sku_id").alias("skus")).collect())

    def recommendation_lists(self, period_id):
        return self.read_table(Tables.MART_MARKET_BASKET_RECS, {"period_id": period_id},
                               columns=["store_cluster_id", "sku_id", "recommended_sku"])

    # ---------------------------------------------------------------------------------- execute
    def execute(self):
        settings = self.settings()
        period_id = settings["period_id"]
        period = fiscal_period_from_id(period_id)
        if period.period_end >= self.run_date:
            return self.skip("fiscal period %s is not closed yet (ends %s)" % (period_id, period.period_end),
                             period_id=period_id)

        profile = self.affinity_profile(period_id)
        if not profile:
            return self.skip("no basket affinity pairs for %s yet (feat_basket_affinity runs after period end)"
                             % period_id, period_id=period_id)
        existing = self.existing_recommendations(period_id)
        if existing and not settings["force"]:
            return self.skip("recommendations for %s already built (%d clusters); pass --param force=true to "
                             "rebuild" % (period_id, len(existing)), period_id=period_id)

        thin = dict((cluster, pairs) for cluster, pairs in profile.items()
                    if pairs < settings["min_pairs_per_cluster"] and cluster != CHAIN_CLUSTER_ID)
        if thin:
            self.logger.warning("Clusters with few affinity pairs in %s (lists will be mostly chain-wide "
                                "back-fill): %s", period_id, thin)

        self.logger.info("Building recommendations for %s (min_lift=%.2f, top_n=%d) from %d affinity pairs in "
                         "%d clusters", period_id, settings["min_lift"], settings["top_n"], sum(profile.values()),
                         len(profile))
        summary_df = self.sql.run_file(SQL_FILE, self.sql_params(settings))
        if self.dry_run:
            return {"period_id": period_id, "affinity_pairs": sum(profile.values()), "clusters_in": len(profile)}
        if summary_df is None:
            raise DataQualityError("%s returned no publication summary" % SQL_FILE, rule_id="MB_SUMMARY")
        summary = summary_from_rows(summary_df.collect())
        if not summary:
            raise DataQualityError("no recommendations written for %s (min_lift %.2f too strict?)"
                                   % (period_id, settings["min_lift"]), rule_id="MB_EMPTY")

        prior_id = prior_period_id(period_id)
        previous = self.existing_recommendations(prior_id)
        stability = list_stability(self.recommendation_lists(period_id), self.recommendation_lists(prior_id))
        problems = coverage_problems(summary, previous, settings["min_coverage_ratio"])
        publish = not problems
        self.write_publish_status(period_id, publish, summary, problems)

        metrics = collections.OrderedDict([
            ("period_id", period_id),
            ("affinity_pairs", sum(profile.values())),
            ("clusters", len(summary)),
            ("skus_with_recs", sum(item.skus_with_recs for item in summary if item.store_cluster_id != CHAIN_CLUSTER_ID)),
            ("rec_rows", sum(item.rec_rows for item in summary)),
            ("full_lists", sum(item.full_lists for item in summary)),
            ("publish", publish),
            ("lists_compared", stability["keys_compared"]),
            ("list_stability_jaccard", stability["mean_jaccard"]),
        ])
        for item in summary:
            self.logger.info("cluster %3d: %6d skus, %7d rows, avg lift %s, same category %s%%", item.store_cluster_id,
                             item.skus_with_recs, item.rec_rows, item.avg_lift, item.same_category_pct)
        if problems:
            metrics["status"] = STATUS_PARTIAL
            metrics["partial_reason"] = "publication blocked, coverage dropped in cluster(s) %s" % ", ".join(
                str(p["store_cluster_id"]) for p in problems)
        return metrics

    # ---------------------------------------------------------------------------------- publish status
    def hdfs_client(self):
        from store_analytics.common.hdfs_utils import HdfsClient
        return HdfsClient(self.config, dry_run=self.dry_run)

    def publish_status_path(self):
        return "%s/%s" % (self.paths.export_dir(EXPORT_NAME, self.run_date), PUBLISH_STATUS_FILE)

    def write_publish_status(self, period_id, publish, summary, problems):
        payload = {
            "period_id": period_id,
            "run_id": self.run_id,
            "run_date": self.run_date_str,
            "publish": bool(publish),
            "clusters": [item._asdict() for item in summary],
            "coverage_problems": problems,
        }
        path = self.publish_status_path()
        self.hdfs_client().write_text(path, json.dumps(payload, indent=2, sort_keys=True))
        self.logger.info("Publish status for %s written to %s (publish=%s)", period_id, path, publish)
        return path


if __name__ == "__main__":
    import sys
    sys.exit(MarketBasketMartJob.main())
