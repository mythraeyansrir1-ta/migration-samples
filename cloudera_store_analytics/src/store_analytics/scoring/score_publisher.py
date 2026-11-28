"""
Publish the day's customer scores to the CRM reporting database (``publish_scores``).

CRM campaigns read ``crm.customer_scores`` in the reporting PostgreSQL (JDBC source
``reporting``), one row per customer:

    customer_ref, loyalty_id, score_dt, churn_score, churn_risk_band, churn_model_version,
    churn_reason_1..3, propensity_top_department, propensity_top_score, propensity_top_lift,
    propensity_model_version, legacy_top_department, marketing_opt_in, published_ts

Only champion rows are published.  The table is replaced as a whole (``overwrite`` with
``truncate`` so grants and indexes survive) - CRM wanted a snapshot, not deltas
(RDE-1733).  Because a truncate of a half-empty score set would immediately empty
campaign audiences, the job compares the row count with the last successful publish
(state JSON in the watermark directory) and refuses to publish when it dropped by more than
``scoring.publish.max_drop_pct`` unless ``--param force=true``.
"""
import collections
import json
import logging

from store_analytics.common import jdbc_utils
from store_analytics.common.constants import STATUS_SKIPPED
from store_analytics.common.date_utils import utc_now
from store_analytics.common.exceptions import DataQualityError, PartitionNotFoundError
from store_analytics.common.job_base import SparkJob
from store_analytics.common.table_registry import Tables

LOG = logging.getLogger(__name__)

TARGET_SOURCE = "reporting"
TARGET_TABLE = "crm.customer_scores"
DEFAULT_MAX_DROP_PCT = 20.0
DEFAULT_MIN_ROWS = 1
REASON_COUNT = 3

PUBLISH_COLUMNS = ("customer_ref", "loyalty_id", "score_dt", "churn_score", "churn_risk_band", "churn_model_version",
                   "churn_reason_1", "churn_reason_2", "churn_reason_3", "propensity_top_department",
                   "propensity_top_score", "propensity_top_lift", "propensity_model_version",
                   "legacy_top_department", "marketing_opt_in", "published_ts")

#: plain-language reasons for the retention call scripts (feature -> text when it raises risk)
REASON_TEXT = {
    "recency_days": "No recent purchase",
    "frequency_90d": "Fewer visits in the last 90 days",
    "frequency_365d": "Fewer visits this year",
    "monetary_90d": "Lower spend in the last 90 days",
    "monetary_365d": "Lower spend this year",
    "avg_days_between_purchases": "Longer gaps between visits",
    "trailing_12m_txn_cnt": "Fewer transactions in 12 months",
    "days_since_last_web_visit": "Not visiting the website/app",
    "web_sessions_30d": "Less online browsing",
    "points_balance": "Low points engagement",
    "points_redeemed_365d": "Not redeeming points",
    "tenure_days": "Recently joined",
    "months_active": "Few active months",
    "distinct_categories_365d": "Narrow basket",
    "return_rate_365d": "High return rate",
    "cart_abandon_rate_30d": "Abandoned online carts",
}


def reason_text(feature):
    return REASON_TEXT.get(feature, feature.replace("_", " ").capitalize() if feature else None)


class ScorePublishJob(SparkJob):
    """Publish champion churn and propensity scores to crm.customer_scores."""

    job_name = "publish_scores"
    pipeline = "customer_360"
    input_tables = (Tables.MART_CUSTOMER_MODEL_SCORES, Tables.V_CUSTOMER_CURRENT)
    output_tables = ()
    output_paths = ("jdbc:reporting/crm.customer_scores",)
    spark_profile = "medium"

    def __init__(self, spark, config, run_date, dry_run=False, params=None):
        super(ScorePublishJob, self).__init__(spark, config, run_date, dry_run=dry_run, params=params)
        self.hdfs = None

    def _hdfs(self):
        if self.hdfs is None:
            from store_analytics.common.hdfs_utils import HdfsClient
            self.hdfs = HdfsClient(self.config, dry_run=self.dry_run)
        return self.hdfs

    def setting(self, key, default=None):
        value = self.config.get("scoring.publish.%s" % key)
        return default if value is None else value

    # -- inputs -----------------------------------------------------------------------------
    def family_scores(self, family):
        from pyspark.sql import functions as F
        return (self.read_table(Tables.MART_CUSTOMER_MODEL_SCORES,
                                {"score_dt": self.run_date_str, "model_family": family})
                .where(F.col("is_champion")))

    def churn_part(self):
        from pyspark.sql import functions as F
        churn = self.family_scores("churn")
        if not churn.take(1):
            raise PartitionNotFoundError("no champion churn scores for %s" % self.run_date_str,
                                         table=Tables.MART_CUSTOMER_MODEL_SCORES, partition=self.run_date_str)
        columns = [F.col("customer_sk"), F.col("loyalty_id"), F.col("score").alias("churn_score"),
                   F.col("score_band").alias("churn_risk_band"), F.col("model_version").alias("churn_model_version")]
        # reasons only for drivers that push the risk up (SQL higher-order filter, Spark 2.4)
        churn = churn.withColumn("__risk_drivers", F.expr("filter(top_drivers, d -> d.contribution > 0)"))
        for i in range(REASON_COUNT):
            columns.append(F.col("__risk_drivers")[i]["feature"].alias("churn_reason_feature_%d" % (i + 1)))
        return churn.select(*columns)

    def propensity_part(self):
        from pyspark.sql import functions as F
        frame = self.family_scores("propensity")
        return frame.select(
            "customer_sk",
            F.col("top_drivers")[0]["feature"].alias("propensity_top_department"),
            F.col("score").alias("propensity_top_score"),
            F.col("score_details").getItem("top_lift").alias("propensity_top_lift"),
            F.col("model_version").alias("propensity_model_version"))

    def legacy_part(self):
        from pyspark.sql import functions as F
        frame = self.family_scores("propensity_legacy")
        return frame.select("customer_sk", F.col("top_drivers")[0]["feature"].alias("legacy_top_department"))

    def build(self):
        from pyspark.sql import functions as F
        churn = self.churn_part()
        propensity = self.propensity_part()
        legacy = self.legacy_part()
        customers = self.read_table(Tables.V_CUSTOMER_CURRENT,
                                    columns=["customer_sk", "customer_ref", "marketing_opt_in"])
        published = (churn.join(customers, "customer_sk", "inner")
                     .join(propensity, "customer_sk", "left")
                     .join(legacy, "customer_sk", "left"))
        reason_udf = F.udf(reason_text, "string")
        for i in range(1, REASON_COUNT + 1):
            published = published.withColumn("churn_reason_%d" % i, reason_udf(F.col("churn_reason_feature_%d" % i)))
        published = (published
                     .withColumn("score_dt", F.lit(self.run_date_str).cast("date"))
                     .withColumn("churn_score", F.round("churn_score", 6))
                     .withColumn("propensity_top_score", F.round("propensity_top_score", 6))
                     .withColumn("propensity_top_lift", F.round("propensity_top_lift", 4))
                     .withColumn("published_ts", F.lit(utc_now().replace(microsecond=0, tzinfo=None))
                                 .cast("timestamp")))
        return published.select(*PUBLISH_COLUMNS)

    # -- guard rails ---------------------------------------------------------------------------
    def state_path(self):
        if self.paths is None:
            return None
        return self.paths.watermark_file(self.job_name)

    def last_state(self):
        path = self.state_path()
        if path is None or not self._hdfs().exists(path):
            return {}
        try:
            return json.loads(self._hdfs().cat(path))
        except ValueError:
            self.logger.warning("Unreadable publish state %s; treating as first publish", path)
            return {}

    def check_volume(self, rows, state):
        min_rows = int(self.setting("min_rows", DEFAULT_MIN_ROWS))
        if rows < min_rows:
            raise DataQualityError("only %d rows to publish (min %d)" % (rows, min_rows), rule_id="PUBLISH_MIN_ROWS")
        previous = state.get("rows")
        if not previous:
            return None
        drop_pct = 100.0 * (previous - rows) / float(previous)
        limit = float(self.setting("max_drop_pct", DEFAULT_MAX_DROP_PCT))
        if drop_pct > limit and not self.param("force", False, cast=bool):
            raise DataQualityError("publish volume dropped %.1f%% vs %s (%d -> %d rows, limit %.1f%%); "
                                   "use --param force=true after checking the scores"
                                   % (drop_pct, state.get("score_dt"), previous, rows, limit),
                                   rule_id="PUBLISH_VOLUME_DROP",
                                   details={"previous": previous, "current": rows})
        return round(drop_pct, 4)

    def write_state(self, rows, bands):
        path = self.state_path()
        if path is None:
            return None
        state = collections.OrderedDict([("score_dt", self.run_date_str), ("rows", rows), ("run_id", self.run_id),
                                         ("churn_band_counts", bands), ("target", TARGET_TABLE)])
        self._hdfs().write_json(path, state)
        return path

    # -- execute -------------------------------------------------------------------------------
    def execute(self):
        state = self.last_state()
        if state.get("score_dt") == self.run_date_str and not self.param("force", False, cast=bool):
            return {"status": STATUS_SKIPPED, "skip_reason": "scores of %s already published (run %s)"
                    % (self.run_date_str, state.get("run_id"))}
        published = self.persist(self.build())
        rows = published.count()
        drop_pct = self.check_volume(rows, state)
        bands = dict((r["churn_risk_band"], int(r["count"])) for r in
                     published.groupBy("churn_risk_band").count().collect())
        with_propensity = published.where("propensity_top_department IS NOT NULL").count()
        metrics = collections.OrderedDict([
            ("rows_published", rows), ("rows_with_propensity", with_propensity),
            ("volume_change_pct", None if drop_pct is None else -drop_pct), ("target", TARGET_TABLE),
        ])
        metrics.update(("churn_band.%s" % k, v) for k, v in sorted(bands.items(), key=lambda kv: str(kv[0])))
        if self.dry_run:
            self.logger.info("[dry-run] would publish %d rows to %s.%s", rows, TARGET_SOURCE, TARGET_TABLE)
            return metrics
        summary = jdbc_utils.write_jdbc_table(published, TARGET_SOURCE, TARGET_TABLE, self.config, mode="overwrite",
                                              batch_size=self.setting("batch_size"), truncate=True)
        metrics["jdbc_num_partitions"] = summary.get("num_partitions") if isinstance(summary, dict) else None
        metrics["state_file"] = self.write_state(rows, bands)
        return metrics


if __name__ == "__main__":
    import sys
    sys.exit(ScorePublishJob.main())
