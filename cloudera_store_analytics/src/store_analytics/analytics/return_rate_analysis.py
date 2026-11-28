"""
ReturnRateAnalysisJob - weekly return rate analysis export for finance and merchandising.

Over a trailing window (default 28 days ending on the run date) it compares returns
(synth_core.fact_returns) with sales (synth_core.fact_sales_line, return lines excluded)
and exports under ``/data/synthmart/exports/return_rate_analysis/<yyyymmdd>/``:

``category_return_rates``  units / amount return rates and reason-group mix per category x channel
``store_return_risk``      per store: return rate, fraud-suspect, no-receipt and unmatched shares,
                           restock rate and a risk band
``high_return_skus``       SKUs whose return rate is significantly above their category
                           (binomial z-score, minimum volume) - the list buyers take to suppliers
``daily_store_anomalies``  days on which a store's return rate spiked (rolling z-score)
``_SUMMARY.json``          chain return rate against ``business.kpi_targets.return_rate_pct``

Return rate definitions (finance glossary, RDE-1630): units rate = returned units / sold
units; amount rate = refunds (USD) / net sales (USD); both in percent.  Returns are counted
on the return date, not the original sale date - a sale-cohort view is in the cohort
notebooks.  Reason groups follow BR-07 (business_rules.return_reason_group).
"""
import collections
import json
import logging

from store_analytics.common import business_rules
from store_analytics.common.constants import RETURN_REASON_GROUPS
from store_analytics.common.date_utils import add_days, format_date
from store_analytics.common.job_base import SparkJob
from store_analytics.common.table_registry import Tables

LOG = logging.getLogger(__name__)

REASON_GROUPS = tuple(sorted(set(RETURN_REASON_GROUPS.values())))
DEFAULT_LOOKBACK_DAYS = 28
DEFAULT_MIN_UNITS = 20
DEFAULT_Z_THRESHOLD = 3.0
DEFAULT_ANOMALY_HISTORY_DAYS = 90
#: store risk bands on the share of returns that are fraud suspects or without receipt (percent)
STORE_RISK_BANDS = (("CRITICAL", 25.0), ("HIGH", 15.0), ("MEDIUM", 8.0), ("LOW", 0.0))


def sales_base(sales_df, dims):
    """Sold units, net sales (USD) and transactions per ``dims`` (return lines excluded)."""
    from pyspark.sql import functions as F

    sales = sales_df.where(~F.coalesce(F.col("is_return"), F.lit(False)) & (F.col("qty") > 0))
    return sales.groupBy(*dims).agg(
        F.sum("qty").cast("long").alias("units_sold"),
        F.sum(F.col("net_amt_usd").cast("double")).alias("net_sales_usd"),
        F.countDistinct("txn_id").alias("sales_txns"))


def returns_base(returns_df, dims):
    """Returned units, refunds (USD) and risk counts per ``dims``."""
    from pyspark.sql import functions as F

    reason = F.upper(F.col("return_reason_cd"))
    return returns_df.groupBy(*dims).agg(
        F.sum(F.abs(F.col("return_qty"))).cast("long").alias("units_returned"),
        F.sum(F.abs(F.col("refund_amt_usd").cast("double"))).alias("refund_usd"),
        F.count(F.lit(1)).alias("return_count"),
        F.sum(F.coalesce(F.col("is_fraud_suspect"), F.lit(False)).cast("int")).alias("fraud_suspect_count"),
        F.sum((reason == "NO_RECEIPT").cast("int")).alias("no_receipt_count"),
        F.sum(F.col("original_txn_id").isNull().cast("int")).alias("unmatched_count"),
        F.sum(F.coalesce(F.col("restock_flag"), F.lit(False)).cast("int")).alias("restocked_count"))


def return_rates(sales_df, returns_df, dims):
    """Join of :func:`sales_base` and :func:`returns_base` with the two rates in percent."""
    from pyspark.sql import functions as F

    joined = sales_base(sales_df, dims).join(returns_base(returns_df, dims), list(dims), "full_outer")
    for column in ("units_sold", "units_returned", "return_count", "fraud_suspect_count", "no_receipt_count",
                   "unmatched_count", "restocked_count", "sales_txns"):
        joined = joined.withColumn(column, F.coalesce(F.col(column), F.lit(0)))
    for column in ("net_sales_usd", "refund_usd"):
        joined = joined.withColumn(column, F.round(F.coalesce(F.col(column), F.lit(0.0)), 2))
    return (joined
            .withColumn("return_rate_units_pct", F.round(F.when(F.col("units_sold") > 0,
                                                                F.col("units_returned") / F.col("units_sold") * 100), 4))
            .withColumn("return_rate_amt_pct", F.round(F.when(F.col("net_sales_usd") > 0,
                                                              F.col("refund_usd") / F.col("net_sales_usd") * 100), 4)))


def reason_mix(returns_df, dims):
    """Share of returned units per reason group (``<group>_pct`` columns) per ``dims``."""
    from pyspark.sql import functions as F

    group_col = F.coalesce(F.col("return_reason_group"),
                           F.udf(business_rules.return_reason_group)(F.col("return_reason_cd")))
    pivoted = (returns_df.withColumn("_group", group_col)
                         .groupBy(*dims).pivot("_group", list(REASON_GROUPS))
                         .agg(F.sum(F.abs(F.col("return_qty")))))
    total = None
    for group in REASON_GROUPS:
        pivoted = pivoted.withColumn(group, F.coalesce(F.col(group), F.lit(0)))
        total = F.col(group) if total is None else total + F.col(group)
    pivoted = pivoted.withColumn("_total", total)
    for group in REASON_GROUPS:
        pivoted = pivoted.withColumn("%s_pct" % group.lower(),
                                     F.round(F.when(F.col("_total") > 0, F.col(group) / F.col("_total") * 100), 2))
    return pivoted.drop("_total", *REASON_GROUPS)


def flag_high_return_skus(sku_rates, category_rates, min_units=DEFAULT_MIN_UNITS, z_threshold=DEFAULT_Z_THRESHOLD):
    """SKU rates with the category rate, binomial z-score and ``is_high_return`` flag.

    ``z = (p - p_cat) / sqrt(p_cat * (1 - p_cat) / n)`` with p the SKU units return rate
    (capped at 1 - returns can exceed sales in a short window), n the sold units.
    """
    from pyspark.sql import functions as F

    cat = category_rates.select("category_cd", F.col("units_sold").alias("cat_units_sold"),
                                F.col("units_returned").alias("cat_units_returned"))
    frame = sku_rates.join(cat, "category_cd", "left")
    p = F.least(F.col("units_returned") / F.col("units_sold"), F.lit(1.0))
    p_cat = F.col("cat_units_returned") / F.col("cat_units_sold")
    valid = (F.col("units_sold") > 0) & (F.col("cat_units_sold") > 0) & (p_cat > 0) & (p_cat < 1)
    z = F.when(valid, (p - p_cat) / F.sqrt(p_cat * (F.lit(1.0) - p_cat) / F.col("units_sold")))
    return (frame.withColumn("category_return_rate_pct", F.round(p_cat * 100, 4))
                 .withColumn("return_rate_zscore", F.round(z, 3))
                 .withColumn("is_high_return", F.coalesce((F.col("units_sold") >= F.lit(int(min_units)))
                                                          & (z >= F.lit(float(z_threshold))), F.lit(False)))
                 .drop("cat_units_sold", "cat_units_returned"))


def store_risk_band_col(risk_share_col):
    from pyspark.sql import functions as F

    share = F.col(risk_share_col)
    expr = F.when(share.isNull(), F.lit("LOW"))
    for band, floor in STORE_RISK_BANDS[:-1]:
        expr = expr.when(share >= F.lit(floor), F.lit(band))
    return expr.otherwise(F.lit(STORE_RISK_BANDS[-1][0]))


class ReturnRateAnalysisJob(SparkJob):
    """Trailing-window return rates by category, store and SKU, exported as CSV."""

    job_name = "analysis_return_rate_analysis"
    pipeline = "finance_margin"
    input_tables = (Tables.FACT_RETURNS, Tables.FACT_SALES_LINE, Tables.V_PRODUCT_CURRENT, Tables.DIM_STORE)
    output_tables = ()
    output_paths = ("hdfs:/data/synthmart/exports/return_rate_analysis",)
    spark_profile = "medium"

    EXPORT_NAME = "return_rate_analysis"

    def _setting(self, key, default, cast):
        return self.param(key, self.config.get("analytics.return_rate.%s" % key, default), cast=cast)

    def execute(self):
        from pyspark.sql import functions as F

        lookback = self._setting("lookback_days", DEFAULT_LOOKBACK_DAYS, int)
        min_units = self._setting("min_units", DEFAULT_MIN_UNITS, int)
        z_threshold = self._setting("z_threshold", DEFAULT_Z_THRESHOLD, float)
        history_days = self._setting("anomaly_history_days", DEFAULT_ANOMALY_HISTORY_DAYS, int)
        start = add_days(self.run_date, -(lookback - 1))
        history_start = add_days(self.run_date, -(history_days - 1))

        products = self.read_table(Tables.V_PRODUCT_CURRENT, columns=["sku_id", "product_name", "dept_cd",
                                                                      "category_cd", "category_name", "supplier_id"])
        stores = self.read_table(Tables.DIM_STORE, columns=["store_id", "store_name", "region_cd", "store_format"])
        sales_all = (self.read_table(Tables.FACT_SALES_LINE,
                                     self.partition_range_filter("sale_dt", min(start, history_start), self.run_date),
                                     columns=["txn_id", "store_id", "sku_id", "channel", "qty", "net_amt_usd",
                                              "is_return", "sale_dt"])
                         .join(products.select("sku_id", "category_cd"), "sku_id", "left"))
        returns_all = (self.read_table(Tables.FACT_RETURNS,
                                       self.partition_range_filter("return_dt", min(start, history_start),
                                                                   self.run_date))
                           .join(products.select("sku_id", "category_cd"), "sku_id", "left"))
        sales_all = self.persist(sales_all)
        returns_all = self.persist(returns_all)
        sales = sales_all.where(F.col("sale_dt") >= format_date(start))
        returns = returns_all.where(F.col("return_dt") >= format_date(start))
        if not returns.take(1) and not sales.take(1):
            return self.skip("no sales or returns between %s and %s" % (format_date(start), self.run_date_str))

        category = (return_rates(sales, returns, ["category_cd", "channel"])
                    .join(reason_mix(returns, ["category_cd", "channel"]), ["category_cd", "channel"], "left")
                    .join(products.select("category_cd", "category_name", "dept_cd").dropDuplicates(["category_cd"]),
                          "category_cd", "left")
                    .orderBy("category_cd", "channel"))
        store_risk = self.store_risk(sales, returns, stores)
        skus = self.high_return_skus(sales, returns, products, min_units, z_threshold)
        anomalies = self.daily_store_anomalies(sales_all, returns_all, start)

        exports = collections.OrderedDict([("category_return_rates", category), ("store_return_risk", store_risk),
                                           ("high_return_skus", skus), ("daily_store_anomalies", anomalies)])
        metrics = collections.OrderedDict([("window_start", format_date(start)), ("lookback_days", lookback)])
        for name, frame in exports.items():
            frame = self.persist(frame)
            metrics["rows.%s" % name] = frame.count()
            self.write_export(name, frame)
        summary = self.chain_summary(sales, returns, metrics)
        self.write_summary(summary)
        metrics["chain_return_rate_amt_pct"] = summary["chain_return_rate_amt_pct"]
        metrics["return_rate_status"] = summary["status"]
        return metrics

    def store_risk(self, sales, returns, stores):
        from pyspark.sql import functions as F

        rates = return_rates(sales, returns, ["store_id"])
        count = F.col("return_count")
        share = (lambda column: F.round(F.when(count > 0, F.col(column) / count * 100), 2))
        frame = (rates.withColumn("fraud_suspect_pct", share("fraud_suspect_count"))
                      .withColumn("no_receipt_pct", share("no_receipt_count"))
                      .withColumn("unmatched_pct", share("unmatched_count"))
                      .withColumn("restock_pct", share("restocked_count"))
                      .withColumn("_risk_share", F.round(F.when(count > 0, F.greatest(
                          F.col("fraud_suspect_count"), F.col("no_receipt_count")) / count * 100), 2)))
        return (frame.withColumn("risk_band", store_risk_band_col("_risk_share"))
                     .drop("_risk_share")
                     .join(stores, "store_id", "left")
                     .orderBy(F.col("return_rate_amt_pct").desc_nulls_last(), "store_id"))

    def high_return_skus(self, sales, returns, products, min_units, z_threshold):
        from pyspark.sql import Window
        from pyspark.sql import functions as F

        sku_rates = return_rates(sales, returns, ["category_cd", "sku_id"])
        category_rates = return_rates(sales, returns, ["category_cd"])
        flagged = flag_high_return_skus(sku_rates, category_rates, min_units, z_threshold)
        top_reason = (returns.groupBy("sku_id", "return_reason_cd").agg(F.sum(F.abs(F.col("return_qty"))).alias("u"))
                             .withColumn("_rn", F.row_number().over(
                                 Window.partitionBy("sku_id").orderBy(F.col("u").desc(), "return_reason_cd")))
                             .where(F.col("_rn") == 1)
                             .select("sku_id", F.col("return_reason_cd").alias("top_return_reason_cd")))
        return (flagged.where(F.col("is_high_return"))
                       .join(products.select("sku_id", "product_name", "supplier_id"), "sku_id", "left")
                       .join(top_reason, "sku_id", "left")
                       .orderBy(F.col("return_rate_zscore").desc(), "sku_id"))

    def daily_store_anomalies(self, sales_all, returns_all, window_start):
        """Days in the window where a store's amount return rate spiked against its history."""
        from pyspark.sql import functions as F
        from store_analytics.analytics.anomaly_detection import detect_anomalies

        daily_sales = (sales_all.where(~F.coalesce(F.col("is_return"), F.lit(False)))
                                .groupBy("store_id", F.col("sale_dt").alias("business_dt"))
                                .agg(F.sum(F.col("net_amt_usd").cast("double")).alias("net_sales_usd")))
        daily_returns = (returns_all.groupBy("store_id", F.col("return_dt").alias("business_dt"))
                                    .agg(F.sum(F.abs(F.col("refund_amt_usd").cast("double"))).alias("refund_usd")))
        daily = (daily_sales.join(daily_returns, ["store_id", "business_dt"], "full_outer")
                            .withColumn("refund_usd", F.coalesce(F.col("refund_usd"), F.lit(0.0)))
                            .withColumn("return_rate_amt_pct",
                                        F.when(F.col("net_sales_usd") > 0,
                                               F.col("refund_usd") / F.col("net_sales_usd") * 100)))
        flagged = detect_anomalies(daily, "return_rate_amt_pct", ["store_id"], "business_dt", method="zscore",
                                   threshold=3.0, window=28, direction="high")
        return (flagged.where(F.col("is_anomaly") & (F.col("business_dt") >= format_date(window_start)))
                       .select("store_id", "business_dt", "net_sales_usd", "refund_usd",
                               F.round("return_rate_amt_pct", 4).alias("return_rate_amt_pct"),
                               F.round("baseline_value", 4).alias("baseline_rate_pct"),
                               F.round("anomaly_score", 2).alias("anomaly_score"))
                       .orderBy("business_dt", "store_id"))

    def chain_summary(self, sales, returns, metrics):
        from pyspark.sql import functions as F

        s = (sales.where(~F.coalesce(F.col("is_return"), F.lit(False)) & (F.col("qty") > 0))
                  .agg(F.sum(F.col("net_amt_usd").cast("double")).alias("net"), F.sum("qty").alias("units"))
                  .collect()[0])
        r = returns.agg(F.sum(F.abs(F.col("refund_amt_usd").cast("double"))).alias("refund"),
                        F.sum(F.abs(F.col("return_qty"))).alias("units")).collect()[0]
        net, refund = float(s["net"] or 0.0), float(r["refund"] or 0.0)
        units_sold, units_returned = int(s["units"] or 0), int(r["units"] or 0)
        amt_rate = round(refund / net * 100.0, 4) if net > 0 else None
        units_rate = round(100.0 * units_returned / units_sold, 4) if units_sold else None
        target = self.config.get_float("business.kpi_targets.return_rate_pct", 6.5)
        return collections.OrderedDict([
            ("run_date", self.run_date_str), ("run_id", self.run_id),
            ("window_start", metrics.get("window_start")), ("lookback_days", metrics.get("lookback_days")),
            ("net_sales_usd", round(net, 2)), ("refund_usd", round(refund, 2)),
            ("units_sold", units_sold), ("units_returned", units_returned),
            ("chain_return_rate_amt_pct", amt_rate), ("chain_return_rate_units_pct", units_rate),
            ("target_return_rate_pct", target),
            ("status", business_rules.rag_status(amt_rate, target, higher_is_better=False)),
            ("row_counts", dict((k, v) for k, v in metrics.items() if k.startswith("rows."))),
        ])

    def export_dir(self):
        return self.paths.export_dir(self.EXPORT_NAME, self.run_date)

    def write_export(self, name, frame):
        target = "%s/%s" % (self.export_dir(), name)
        if self.dry_run:
            self.logger.info("[dry-run] export %s not written", target)
            return target
        frame.coalesce(1).write.mode("overwrite").option("header", "true").csv(self.paths.qualify(target))
        return target

    def write_summary(self, summary):
        from store_analytics.common.hdfs_utils import HdfsClient
        target = "%s/_SUMMARY.json" % self.export_dir()
        HdfsClient(self.config, dry_run=self.dry_run).write_text(target, json.dumps(summary, indent=2, default=str))
        return target
