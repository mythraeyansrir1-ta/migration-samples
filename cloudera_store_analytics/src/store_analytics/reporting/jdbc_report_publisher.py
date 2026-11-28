"""
Publication of mart extracts to the reporting PostgreSQL database (``report_jdbc_publish``).

Two downstream systems read from ``reporting-db``:

* the CRM campaign tool reads ``crm.customer_360_extract`` -- marketing-consented customers of
  the latest ``synth_mart.customer_360`` snapshot with segment, churn risk and next best action;
* the web store reads ``ecom.product_recommendations`` -- the top-N "frequently bought
  together" recommendations per SKU and store cluster from
  ``synth_mart.market_basket_recommendations``.

Each publication is a full refresh: ``TRUNCATE`` + insert through Spark's JDBC writer
(``truncate=true`` keeps grants and indexes; a drop/re-create broke the CRM views in 2021).
Before the truncate the job checks the extract against the row count currently in the target
and refuses to publish an extract that shrank by more than ``max_shrink_pct`` -- an empty
partition upstream must not wipe the campaign audience.  ``--param allow_shrink=true`` overrides
after a deliberate change (e.g. a consent clean-up).

Every publication appends one row to ``crm.publish_log`` (publication, source partition, rows,
run id, timestamp) that the downstream teams use to detect stale data.

The connection comes from ``jdbc.sources.reporting`` (password alias resolved at runtime).
"""
from collections import OrderedDict, namedtuple
from functools import reduce

from store_analytics.common.constants import STATUS_PARTIAL
from store_analytics.common.date_utils import utc_now
from store_analytics.common.exceptions import ConfigError, DataQualityError, JobExecutionError
from store_analytics.common.job_base import SparkJob
from store_analytics.common.table_registry import Tables

JDBC_SOURCE = "reporting"
PUBLISH_LOG_TABLE = "crm.publish_log"
DEFAULT_MAX_SHRINK_PCT = 20.0

Publication = namedtuple("Publication", "name source_table partition_column target_table key_columns columns "
                                        "string_lengths")

PUBLICATIONS = OrderedDict([
    ("customer_360_extract", Publication(
        name="customer_360_extract",
        source_table=Tables.MART_CUSTOMER_360,
        partition_column="snapshot_dt",
        target_table="crm.customer_360_extract",
        key_columns=("loyalty_id",),
        columns=OrderedDict([
            ("loyalty_id", "loyalty_id"), ("customer_ref", "customer_ref"), ("age_band", "age_band"),
            ("region_cd", "region_cd"), ("preferred_store_id", "preferred_store_id"),
            ("loyalty_tier", "loyalty_tier"), ("rfm_segment", "rfm_segment"),
            ("customer_segment", "customer_segment"), ("preferred_channel", "preferred_channel"),
            ("top_category_cd", "top_category_cd"), ("churn_score", "churn_score"),
            ("churn_risk_band", "churn_risk_band"), ("propensity_top_category", "propensity_top_category"),
            ("propensity_top_score", "propensity_top_score"), ("predicted_ltv_36m", "predicted_ltv_36m"),
            ("ltv_decile", "ltv_decile"), ("points_balance", "points_balance"),
            ("next_best_action", "next_best_action"), ("snapshot_dt", "snapshot_dt"),
        ]),
        string_lengths={"customer_segment": 40, "next_best_action": 60, "propensity_top_category": 40,
                        "rfm_segment": 30},
    )),
    ("product_recommendations", Publication(
        name="product_recommendations",
        source_table=Tables.MART_MARKET_BASKET_RECS,
        partition_column="period_id",
        target_table="ecom.product_recommendations",
        key_columns=("store_cluster_id", "sku_id", "rec_rank"),
        columns=OrderedDict([
            ("store_cluster_id", "store_cluster_id"), ("sku_id", "sku_id"), ("recommended_sku", "recommended_sku"),
            ("recommended_product_name", "recommended_name"), ("rec_rank", "rec_rank"), ("lift", "lift"),
            ("confidence", "confidence"), ("support", "support"), ("same_category_flag", "same_category_flag"),
            ("period_id", "period_id"),
        ]),
        string_lengths={"recommended_name": 120},
    )),
])


class JdbcReportPublisherJob(SparkJob):
    """Full-refresh publication of the CRM and web store extracts to reporting-db."""

    job_name = "report_jdbc_publish"
    pipeline = "customer_360"
    input_tables = (Tables.MART_CUSTOMER_360, Tables.MART_MARKET_BASKET_RECS)
    output_tables = ()
    output_paths = ("jdbc:reporting/crm.customer_360_extract", "jdbc:reporting/ecom.product_recommendations",
                    "jdbc:reporting/crm.publish_log")
    spark_profile = "medium"

    def publications(self):
        requested = self.param("publications", cast=list) or \
            self.config.get_list("reports.jdbc_publish.publications", None) or list(PUBLICATIONS)
        unknown = [p for p in requested if p not in PUBLICATIONS]
        if unknown:
            raise ConfigError("unknown publication(s) %s (known: %s)" % (", ".join(unknown), ", ".join(PUBLICATIONS)),
                              key="reports.jdbc_publish.publications")
        return [PUBLICATIONS[p] for p in requested]

    def _jdbc(self):
        import importlib
        return importlib.import_module("store_analytics.common.jdbc_utils")

    # ------------------------------------------------------------------------------------
    # extracts
    # ------------------------------------------------------------------------------------
    def latest_partition(self, publication):
        from pyspark.sql import functions as F
        explicit = self.param("%s_partition" % publication.name)
        if explicit:
            return str(explicit)
        column = publication.partition_column
        frame = self.read_table(publication.source_table, columns=[column])
        if column == "snapshot_dt":
            frame = frame.where(F.col(column) <= self.run_date_str)
        latest = frame.agg(F.max(column).alias("latest")).collect()[0]["latest"]
        return str(latest) if latest is not None else None

    def build_extract(self, publication, partition):
        """Source rows of ``partition`` shaped to the target table's columns."""
        from pyspark.sql import functions as F
        frame = self.read_table(publication.source_table, self.partition_filter(publication.partition_column, partition))
        if publication.name == "customer_360_extract":
            frame = frame.where(F.col("marketing_opt_in") == F.lit(True))
            frame = frame.where(F.col("loyalty_id").isNotNull())
        elif publication.name == "product_recommendations":
            top_n = int(self.param("top_n", self.config.get("reports.jdbc_publish.recommendations_top_n", 10),
                                   cast=int))
            min_lift = float(self.param("min_lift", self.config.get("reports.jdbc_publish.min_lift", 1.2),
                                        cast=float))
            frame = frame.where((F.col("rec_rank") <= top_n) & (F.col("lift") >= min_lift))
        columns = []
        for source, target in publication.columns.items():
            column = F.col(source)
            length = publication.string_lengths.get(target)
            if length:
                column = F.substring(column, 1, int(length))
            columns.append(column.alias(target))
        extract = frame.select(*columns)
        return (extract.withColumn("publish_run_id", F.lit(self.run_id))
                .withColumn("published_ts", F.lit(utc_now().strftime("%Y-%m-%d %H:%M:%S")).cast("timestamp")))

    def validate_extract(self, publication, extract):
        """Row count, key nulls and key duplicates; returns the row count."""
        from pyspark.sql import functions as F
        keys = list(publication.key_columns)
        any_null = reduce(lambda a, b: a | b, [F.col(k).isNull() for k in keys])
        stats = extract.agg(F.count(F.lit(1)).alias("rows"),
                            F.sum(F.when(any_null, 1).otherwise(0)).alias("null_keys")).collect()[0]
        rows, null_keys = int(stats["rows"]), int(stats["null_keys"] or 0)
        if null_keys:
            raise DataQualityError("%s: %d row(s) with NULL key columns %s" % (publication.name, null_keys, keys),
                                   rule_id="publish_%s_keys" % publication.name)
        duplicates = extract.groupBy(*keys).count().where(F.col("count") > 1).count()
        if duplicates:
            raise DataQualityError("%s: %d duplicate key(s) on %s" % (publication.name, duplicates, keys),
                                   rule_id="publish_%s_unique" % publication.name)
        return rows

    def current_target_rows(self, publication):
        jdbc = self._jdbc()
        try:
            frame = jdbc.read_jdbc_table(self.spark, JDBC_SOURCE,
                                         "SELECT COUNT(*) AS row_count FROM %s" % publication.target_table, self.config)
            return int(frame.collect()[0][0])
        except Exception as exc:  # pylint: disable=broad-except
            self.logger.warning("Cannot count %s (%s); shrink check skipped", publication.target_table, exc)
            return None

    def check_shrink(self, publication, new_rows, current_rows):
        if not current_rows or self.param("allow_shrink", False, cast=bool):
            return None
        limit = float(self.config.get("reports.jdbc_publish.max_shrink_pct", DEFAULT_MAX_SHRINK_PCT))
        shrink_pct = (current_rows - new_rows) * 100.0 / current_rows
        if shrink_pct > limit:
            raise DataQualityError("%s would shrink from %d to %d rows (%.1f%% > %.1f%%); pass "
                                   "--param allow_shrink=true if intended" % (publication.target_table, current_rows,
                                                                              new_rows, shrink_pct, limit),
                                   rule_id="publish_%s_shrink" % publication.name)
        return round(shrink_pct, 2)

    # ------------------------------------------------------------------------------------
    def publish(self, publication):
        partition = self.latest_partition(publication)
        if partition is None:
            raise JobExecutionError("%s has no partition to publish" % publication.source_table,
                                    job_name=self.job_name, run_id=self.run_id)
        extract = self.persist(self.build_extract(publication, partition))
        rows = self.validate_extract(publication, extract)
        if rows == 0:
            raise DataQualityError("%s extract of %s=%s is empty" % (publication.name, publication.partition_column,
                                                                      partition), rule_id="publish_%s_rows" % publication.name)
        current = self.current_target_rows(publication)
        shrink = self.check_shrink(publication, rows, current)
        outcome = OrderedDict([("partition", partition), ("rows", rows), ("previous_rows", current),
                               ("shrink_pct", shrink)])
        if self.dry_run:
            self.logger.info("[dry-run] would publish %d rows of %s to %s", rows, partition, publication.target_table)
            return outcome
        jdbc = self._jdbc()
        jdbc.write_jdbc_table(extract, JDBC_SOURCE, publication.target_table, self.config, mode="overwrite",
                              truncate=True)
        self.log_publication(publication, partition, rows)
        self.logger.info("Published %d rows of %s=%s to %s", rows, publication.partition_column, partition,
                         publication.target_table)
        return outcome

    def log_publication(self, publication, partition, rows):
        from pyspark.sql import Row
        record = Row(publication=publication.name, target_table=publication.target_table,
                     source_table=publication.source_table, source_partition=partition, row_count=rows,
                     run_id=self.run_id, env=self.env, published_ts=utc_now().strftime("%Y-%m-%d %H:%M:%S"))
        frame = self.spark.createDataFrame([record])
        try:
            self._jdbc().write_jdbc_table(frame, JDBC_SOURCE, PUBLISH_LOG_TABLE, self.config, mode="append")
        except Exception as exc:  # pylint: disable=broad-except
            self.logger.warning("Could not append to %s: %s", PUBLISH_LOG_TABLE, exc)
            self.increment_metric("publish_log_failures")

    def execute(self):
        metrics = OrderedDict()
        failures = []
        publications = self.publications()
        for publication in publications:
            try:
                outcome = self.publish(publication)
            except (DataQualityError, JobExecutionError) as exc:
                if self.param("fail_fast", False, cast=bool):
                    raise
                self.logger.error("Publication %s failed: %s", publication.name, exc)
                failures.append("%s: %s" % (publication.name, exc.message))
                continue
            for key, value in outcome.items():
                metrics["%s.%s" % (publication.name, key)] = value
        metrics["published"] = len(publications) - len(failures)
        if failures and len(failures) == len(publications):
            raise JobExecutionError("no publication succeeded: %s" % "; ".join(failures),
                                    job_name=self.job_name, run_id=self.run_id)
        if failures:
            metrics["status"] = STATUS_PARTIAL
            metrics["partial_reason"] = "; ".join(failures)[:500]
        return metrics


if __name__ == "__main__":
    import sys
    sys.exit(JdbcReportPublisherJob.main())
