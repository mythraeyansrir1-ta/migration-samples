"""
Weekly customer insights workbook for CRM marketing (``report_customer_insights``).

Profiles the latest ``synth_mart.customer_360`` snapshot: RFM segments, churn risk, lifetime
value deciles, loyalty tiers per region, preferred channels, next best actions, and the score
distribution of the models that fed the snapshot (``synth_mart.customer_model_scores``).

The pivots are built with pandas on the driver because marketing wants the cross tabs exactly
as the 2020 Excel version laid them out (segment x risk band with row shares, decile summary
with cumulative value share), and pandas.crosstab/qcut give that directly.  The job therefore
runs with the ``large`` Spark profile (12g driver, RDE-1622).

Only aggregates leave the job: no loyalty ids or customer references end up in the workbook.
"""
from collections import OrderedDict

from store_analytics.common.table_registry import Tables
from store_analytics.reporting.report_base import ReportJob
from store_analytics.reporting.report_formatter import table_from_records

RFM_ORDER = ("CHAMPIONS", "LOYAL", "POTENTIAL_LOYALIST", "NEW", "PROMISING", "NEED_ATTENTION", "AT_RISK",
             "HIBERNATING", "LOST")
RISK_ORDER = ("LOW", "MEDIUM", "HIGH", "CRITICAL")
TIER_ORDER = ("BASIC", "SILVER", "GOLD", "PLATINUM")
NUMERIC_COLUMNS = ("monetary_365d", "frequency_365d", "promo_purchase_ratio", "return_rate_365d",
                   "web_conversion_rate_90d", "cart_abandon_rate_30d", "points_balance", "predicted_ltv_36m",
                   "ltv_decile", "churn_score", "propensity_top_score", "tenure_days")


def _ordered(values, preferred):
    present = [v for v in preferred if v in values]
    return present + sorted(v for v in values if v not in preferred and v is not None)


def _round(value, digits=2):
    try:
        if value != value:  # NaN
            return None
        return round(float(value), digits)
    except (TypeError, ValueError):
        return None


class CustomerInsightsReportJob(ReportJob):
    """Customer segment, churn risk and lifetime value profile of the latest customer_360."""

    job_name = "report_customer_insights"
    pipeline = "customer_360"
    report_name = "customer_insights"
    input_tables = (Tables.MART_CUSTOMER_360, Tables.MART_CUSTOMER_MODEL_SCORES)
    output_tables = ()
    output_paths = ("hdfs:/data/synthmart/exports/customer_insights",)
    spark_profile = "large"

    # ------------------------------------------------------------------------------------
    def load_snapshot(self):
        """Latest customer_360 snapshot as a pandas frame (numeric columns as floats)."""
        import pandas as pd
        snapshot = self.param("snapshot_dt") or self.latest_partition_value(
            Tables.MART_CUSTOMER_360, "snapshot_dt", max_lag_days=int(self.option("max_snapshot_age_days", 8)))
        if snapshot is None:
            return None, None
        customers = self.read_table(Tables.MART_CUSTOMER_360, self.partition_filter("snapshot_dt", snapshot))
        pdf = customers.toPandas()
        for column in NUMERIC_COLUMNS:
            if column in pdf.columns:
                pdf[column] = pd.to_numeric(pdf[column], errors="coerce")
        for column in ("rfm_segment", "churn_risk_band", "loyalty_tier", "region_cd", "preferred_channel",
                       "next_best_action", "customer_segment", "top_category_cd"):
            if column in pdf.columns:
                pdf[column] = pdf[column].fillna("UNKNOWN")
        self.logger.info("Loaded %d customers of snapshot %s", len(pdf), snapshot)
        return pdf, snapshot

    # ------------------------------------------------------------------------------------
    def build_report(self):
        pdf, snapshot = self.load_snapshot()
        if pdf is None or pdf.empty:
            self.logger.warning("No customer_360 snapshot for %s", self.run_date_str)
            return None
        document = self.new_document(subtitle="customer_360 snapshot %s" % snapshot)
        document.metadata["snapshot_dt"] = snapshot
        total = len(pdf)
        high_risk = pdf["churn_risk_band"].isin(["HIGH", "CRITICAL"]).sum()
        high_risk_pct = high_risk * 100.0 / total
        target = float(self.config.get("business.kpi_targets.churn_high_risk_pct", 12.0))
        opted_in = int(pdf["marketing_opt_in"].apply(lambda v: v is True or v == 1).sum())
        document.add_kpi("Customers", total, "int")
        document.add_kpi("High/critical churn risk", high_risk_pct, "pct",
                         status="GREEN" if high_risk_pct <= target else "AMBER" if high_risk_pct <= target * 1.1
                         else "RED", detail="target %.1f%%" % target)
        document.add_kpi("Marketing opt-in", opted_in * 100.0 / total, "pct")
        document.add_kpi("Avg spend 365d", pdf["monetary_365d"].mean(), "money")
        document.add_kpi("Predicted LTV 36m", pdf["predicted_ltv_36m"].sum(), "money0")

        document.add_table(self.segment_profile(pdf))
        document.add_table(self.segment_risk_matrix(pdf))
        document.add_table(self.ltv_deciles(pdf))
        document.add_table(self.tier_by_region(pdf))
        document.add_table(self.channel_preference(pdf))
        document.add_table(self.next_best_actions(pdf))
        scores = self.model_score_distribution(snapshot)
        if scores is not None:
            document.add_table(scores)
        document.notes.append("Shares are of all current customers in the snapshot; consent is not applied "
                              "to the profile, only to the CRM extract (report_jdbc_publish).")
        return document

    def segment_profile(self, pdf):
        grouped = pdf.groupby("rfm_segment").agg(OrderedDict([
            ("customer_sk", "count"), ("monetary_365d", "mean"), ("frequency_365d", "mean"),
            ("churn_score", "mean"), ("predicted_ltv_36m", "mean"), ("promo_purchase_ratio", "mean"),
            ("return_rate_365d", "mean")]))
        total = float(len(pdf))
        records = []
        for segment in _ordered(set(grouped.index), RFM_ORDER):
            row = grouped.loc[segment]
            records.append(OrderedDict([
                ("rfm_segment", segment), ("customers", int(row["customer_sk"])),
                ("share_pct", _round(row["customer_sk"] * 100.0 / total, 1)),
                ("avg_spend_365d", _round(row["monetary_365d"])), ("avg_orders_365d", _round(row["frequency_365d"], 1)),
                ("avg_churn_score", _round(row["churn_score"], 3)), ("avg_ltv_36m", _round(row["predicted_ltv_36m"])),
                ("promo_ratio_pct", _round(row["promo_purchase_ratio"] * 100, 1)),
                ("return_rate_pct", _round(row["return_rate_365d"] * 100, 1)),
            ]))
        return table_from_records("segment_profile", "RFM segment profile", records,
                                  column_formats={"customers": "int", "share_pct": "pct", "avg_spend_365d": "money",
                                                  "avg_orders_365d": "decimal", "avg_churn_score": "decimal",
                                                  "avg_ltv_36m": "money", "promo_ratio_pct": "pct",
                                                  "return_rate_pct": "pct"})

    def segment_risk_matrix(self, pdf):
        import pandas as pd
        matrix = pd.crosstab(pdf["rfm_segment"], pdf["churn_risk_band"], normalize="index") * 100
        bands = _ordered(set(matrix.columns), RISK_ORDER)
        counts = pdf["rfm_segment"].value_counts()
        records = []
        for segment in _ordered(set(matrix.index), RFM_ORDER):
            record = OrderedDict([("rfm_segment", segment), ("customers", int(counts.get(segment, 0)))])
            for band in bands:
                record[band] = _round(matrix.loc[segment, band], 1)
            records.append(record)
        return table_from_records("segment_x_risk", "Churn risk band share within each segment (%)", records,
                                  columns=["rfm_segment", "customers"] + bands,
                                  column_formats=dict([("customers", "int")] + [(b, "pct") for b in bands]))

    def ltv_deciles(self, pdf):
        frame = pdf[pdf["ltv_decile"].notnull()]
        grouped = frame.groupby("ltv_decile").agg(OrderedDict([
            ("customer_sk", "count"), ("predicted_ltv_36m", "sum"), ("monetary_365d", "mean"), ("churn_score", "mean")]))
        total_value = float(grouped["predicted_ltv_36m"].sum()) or 1.0
        records, cumulative = [], 0.0
        for decile in sorted(grouped.index, reverse=True):
            row = grouped.loc[decile]
            cumulative += float(row["predicted_ltv_36m"])
            records.append(OrderedDict([
                ("ltv_decile", int(decile)), ("customers", int(row["customer_sk"])),
                ("predicted_ltv_36m", _round(row["predicted_ltv_36m"])),
                ("cumulative_value_pct", _round(cumulative * 100.0 / total_value, 1)),
                ("avg_spend_365d", _round(row["monetary_365d"])), ("avg_churn_score", _round(row["churn_score"], 3)),
            ]))
        return table_from_records("ltv_deciles", "Lifetime value deciles (10 = highest)", records,
                                  column_formats={"customers": "int", "predicted_ltv_36m": "money0",
                                                  "cumulative_value_pct": "pct", "avg_spend_365d": "money",
                                                  "avg_churn_score": "decimal"})

    def tier_by_region(self, pdf):
        import pandas as pd
        matrix = pd.crosstab(pdf["region_cd"], pdf["loyalty_tier"])
        tiers = _ordered(set(matrix.columns), TIER_ORDER)
        records = []
        for region in sorted(matrix.index):
            record = OrderedDict([("region_cd", region)])
            for tier in tiers:
                record[tier] = int(matrix.loc[region, tier])
            record["total"] = int(matrix.loc[region].sum())
            records.append(record)
        return table_from_records("tier_by_region", "Loyalty tiers by region", records,
                                  columns=["region_cd"] + tiers + ["total"],
                                  column_formats=dict((c, "int") for c in tiers + ["total"]))

    def channel_preference(self, pdf):
        grouped = pdf.groupby("preferred_channel").agg(OrderedDict([
            ("customer_sk", "count"), ("web_conversion_rate_90d", "mean"), ("cart_abandon_rate_30d", "mean"),
            ("monetary_365d", "mean")]))
        records = [OrderedDict([
            ("preferred_channel", channel), ("customers", int(row["customer_sk"])),
            ("web_conversion_pct", _round(row["web_conversion_rate_90d"] * 100, 1)),
            ("cart_abandon_pct", _round(row["cart_abandon_rate_30d"] * 100, 1)),
            ("avg_spend_365d", _round(row["monetary_365d"]))]) for channel, row in grouped.iterrows()]
        records.sort(key=lambda r: -r["customers"])
        return table_from_records("channel_preference", "Preferred channel", records,
                                  column_formats={"customers": "int", "web_conversion_pct": "pct",
                                                  "cart_abandon_pct": "pct", "avg_spend_365d": "money"})

    def next_best_actions(self, pdf):
        opted = pdf["marketing_opt_in"].apply(lambda v: v is True or v == 1)
        grouped = pdf.assign(opted_in=opted).groupby("next_best_action").agg(OrderedDict([
            ("customer_sk", "count"), ("opted_in", "sum"), ("predicted_ltv_36m", "mean")]))
        records = [OrderedDict([
            ("next_best_action", action), ("customers", int(row["customer_sk"])),
            ("contactable", int(row["opted_in"])), ("avg_ltv_36m", _round(row["predicted_ltv_36m"]))])
            for action, row in grouped.iterrows()]
        records.sort(key=lambda r: -r["customers"])
        return table_from_records("next_best_actions", "Next best actions", records,
                                  column_formats={"customers": "int", "contactable": "int", "avg_ltv_36m": "money"})

    def model_score_distribution(self, snapshot):
        """Score band counts per model of the scoring run that fed the snapshot (aggregated in Spark)."""
        from pyspark.sql import functions as F
        scores = self.read_table(Tables.MART_CUSTOMER_MODEL_SCORES, self.partition_filter("score_dt", snapshot))
        rows = (scores.groupBy("model_family", "model_name", "model_version", "is_champion", "score_band")
                .agg(F.count(F.lit(1)).alias("customers"), F.round(F.avg("score"), 4).alias("avg_score"))
                .orderBy("model_family", F.col("is_champion").desc(), "score_band")
                .collect())
        if not rows:
            self.logger.info("No model scores for score_dt %s", snapshot)
            return None
        records = [OrderedDict([(k, row[k]) for k in ("model_family", "model_name", "model_version", "is_champion",
                                                      "score_band", "customers", "avg_score")]) for row in rows]
        return table_from_records("model_scores", "Model score bands (score_dt %s)" % snapshot, records,
                                  column_formats={"customers": "int", "avg_score": "decimal"})

    def extra_metrics(self, document):
        return {"snapshot_dt": document.metadata.get("snapshot_dt"),
                "customers_profiled": sum(r["customers"] for r in document.table("segment_profile").rows)}


if __name__ == "__main__":
    import sys
    sys.exit(CustomerInsightsReportJob.main())
