"""
Weekly promotion effectiveness report for the merchandising team (``report_promo``).

Source: ``synth_mart.promo_effectiveness`` (one row per promo x category x region), written by
analytics/promo_effectiveness.py when a promotion ends and rebuilt by the history mode of
mart_promo_effectiveness.hql.  The report covers promotions whose end month is the run month or
one of the ``lookback_months`` before (default 1), because a promotion is only evaluated after
its post-promo dip window has passed.

Sections
--------
* one line per promotion: days, incremental units and sales, incremental margin, discount cost,
  supplier funding, ROI, halo and cannibalisation, post-promo dip, band;
* by promo type (PCT_OFF, AMT_OFF, BOGO, BUNDLE, LOYALTY_MULTIPLIER);
* effectiveness band distribution;
* best and worst promotions by ROI (worst = ROI below 1, the promotion lost money);
* category x region detail of the promotions on the worst list.

ROI is recomputed from the summed amounts (``(incremental margin + supplier funding) /
discount cost``) -- averaging the row level ROI over-weights small regions.
"""
from collections import OrderedDict

from store_analytics.common.date_utils import add_months, month_id
from store_analytics.common.table_registry import Tables
from store_analytics.reporting.report_base import ReportJob
from store_analytics.reporting.report_formatter import table_from_records

SUM_COLUMNS = ("baseline_units", "promo_units", "incremental_units", "baseline_net_amt", "promo_net_amt",
               "incremental_net_amt", "incremental_margin_amt", "discount_cost_amt", "supplier_funding_amt",
               "halo_net_amt", "cannibalization_net_amt")
PROMO_FORMATS = {
    "promo_days": "int", "baseline_units": "int", "promo_units": "int", "incremental_units": "int",
    "uplift_pct": "pct", "promo_net_amt": "money0", "incremental_net_amt": "money0",
    "incremental_margin_amt": "money0", "discount_cost_amt": "money0", "supplier_funding_amt": "money0",
    "halo_net_amt": "money0", "cannibalization_net_amt": "money0", "net_halo_amt": "money0", "roi": "decimal",
    "post_promo_dip_pct": "pct", "avg_elasticity": "decimal", "promos": "int", "rows": "int",
    "share_pct": "pct", "roi_status": "rag", "baseline_net_amt": "money0",
}
BAND_ORDER = ("HIGHLY_EFFECTIVE", "EFFECTIVE", "MARGINAL", "INEFFECTIVE", "INSUFFICIENT_DATA")


class PromoReportJob(ReportJob):
    """Effectiveness of recently ended promotions: uplift, ROI, halo and cannibalisation."""

    job_name = "report_promo"
    pipeline = "promo_pricing"
    report_name = "promo"
    input_tables = (Tables.MART_PROMO_EFFECTIVENESS,)
    output_tables = ()
    output_paths = ("hdfs:/data/synthmart/exports/promo",)

    def months(self):
        lookback = int(self.option("lookback_months", 1))
        return [month_id(add_months(self.run_date, -offset)) for offset in range(lookback, -1, -1)]

    def _with_ratios(self, frame):
        from pyspark.sql import functions as F
        roi_target = float(self.config.get("business.kpi_targets.promo_roi", 1.25))
        cost = F.col("discount_cost_amt")
        return (frame
                .withColumn("uplift_pct", F.round(F.when(F.col("baseline_units") > 0,
                                                         F.col("incremental_units") / F.col("baseline_units") * 100), 2))
                .withColumn("roi", F.round(F.when(cost > 0, (F.col("incremental_margin_amt")
                                                             + F.col("supplier_funding_amt")) / cost), 3))
                .withColumn("net_halo_amt", F.col("halo_net_amt") - F.col("cannibalization_net_amt"))
                .withColumn("roi_status", F.when(F.col("roi").isNull(), F.lit(None))
                            .when(F.col("roi") >= roi_target, "GREEN").when(F.col("roi") >= 1.0, "AMBER")
                            .otherwise("RED")))

    def _aggregate(self, frame, keys, extra=None):
        from pyspark.sql import functions as F
        aggregations = [F.sum(F.col(c).cast("double")).alias(c) for c in SUM_COLUMNS]
        aggregations += list(extra or [])
        return self._with_ratios(frame.groupBy(*keys).agg(*aggregations))

    # ------------------------------------------------------------------------------------
    def build_report(self):
        from pyspark.sql import functions as F
        months = self.months()
        frame = self.read_table(Tables.MART_PROMO_EFFECTIVENESS, {"promo_end_month": months})
        promo_types = self.param("promo_types", cast=list)
        if promo_types:
            frame = frame.where(F.col("promo_type").isin(promo_types))
        frame = self.persist(frame)
        if not frame.take(1):
            self.logger.warning("No evaluated promotions ending in %s", ", ".join(months))
            return None
        document = self.new_document(subtitle="Promotions ending %s to %s" % (months[0], months[-1]))
        document.metadata["promo_end_months"] = months

        per_promo = self.persist(self._aggregate(
            frame, ["promo_end_month", "promo_id", "promo_name", "promo_type"],
            extra=[F.max("promo_days").alias("promo_days"),
                   F.round(F.avg("post_promo_dip_pct"), 2).alias("post_promo_dip_pct"),
                   F.round(F.avg("avg_elasticity"), 3).alias("avg_elasticity"),
                   F.first("effectiveness_band", ignorenulls=True).alias("effectiveness_band")]))
        totals = per_promo.agg(*[F.sum(c).alias(c) for c in ("incremental_net_amt", "incremental_margin_amt",
                                                             "discount_cost_amt", "supplier_funding_amt")]
                               + [F.count(F.lit(1)).alias("promos")]).collect()[0]
        cost = float(totals["discount_cost_amt"] or 0)
        roi = (float(totals["incremental_margin_amt"] or 0) + float(totals["supplier_funding_amt"] or 0)) / cost \
            if cost else None
        roi_target = float(self.config.get("business.kpi_targets.promo_roi", 1.25))
        document.add_kpi("Promotions", totals["promos"], "int")
        document.add_kpi("Incremental sales", totals["incremental_net_amt"], "money0")
        document.add_kpi("Discount cost", cost, "money0")
        document.add_kpi("Blended ROI", roi, "decimal", status=None if roi is None else
                         "GREEN" if roi >= roi_target else "AMBER" if roi >= 1 else "RED",
                         detail="target %.2f" % roi_target)

        promo_columns = ("promo_end_month", "promo_id", "promo_name", "promo_type", "promo_days", "promo_units",
                         "incremental_units", "uplift_pct", "promo_net_amt", "incremental_net_amt",
                         "incremental_margin_amt", "discount_cost_amt", "supplier_funding_amt", "roi", "roi_status",
                         "net_halo_amt", "post_promo_dip_pct", "effectiveness_band")
        document.add_table(self.section("promotions", "Promotions", per_promo.select(*promo_columns)
                                        .orderBy(F.col("roi").desc_nulls_last()), column_formats=PROMO_FORMATS))
        by_type = self._aggregate(frame, ["promo_type"], extra=[F.countDistinct("promo_id").alias("promos")])
        document.add_table(self.section("by_promo_type", "By promotion type", by_type.select(
            "promo_type", "promos", "incremental_units", "uplift_pct", "incremental_net_amt",
            "incremental_margin_amt", "discount_cost_amt", "supplier_funding_amt", "roi", "roi_status",
            "net_halo_amt").orderBy(F.col("incremental_net_amt").desc()), column_formats=PROMO_FORMATS))
        document.add_table(self.band_distribution(per_promo))
        top_n = int(self.option("top_n", 10))
        best = per_promo.where(F.col("roi").isNotNull()).orderBy(F.col("roi").desc()).limit(top_n)
        worst = per_promo.where(F.col("roi") < 1.0).orderBy(F.col("roi").asc()).limit(top_n)
        compact = ("promo_id", "promo_name", "promo_type", "incremental_net_amt", "discount_cost_amt",
                   "supplier_funding_amt", "roi", "roi_status", "net_halo_amt", "effectiveness_band")
        document.add_table(self.section("best_roi", "Best %d by ROI" % top_n, best.select(*compact),
                                        column_formats=PROMO_FORMATS))
        document.add_table(self.section("worst_roi", "Promotions that lost money (ROI below 1)",
                                        worst.select(*compact), column_formats=PROMO_FORMATS))
        worst_ids = [r["promo_id"] for r in worst.select("promo_id").collect()]
        detail = self._aggregate(frame.where(F.col("promo_id").isin(worst_ids or ["-"])),
                                 ["promo_id", "category_cd", "region_cd"])
        document.add_table(self.section("worst_detail", "Category and region detail of the loss makers",
                                        detail.select("promo_id", "category_cd", "region_cd", "incremental_net_amt",
                                                      "incremental_margin_amt", "discount_cost_amt", "roi",
                                                      "halo_net_amt", "cannibalization_net_amt")
                                        .orderBy("promo_id", "roi"), column_formats=PROMO_FORMATS))
        document.notes.append("ROI = (incremental margin + supplier funding) / discount cost, from summed amounts.")
        document.notes.append("Net halo = halo sales in related categories minus cannibalised sales of substitutes.")
        return document

    def band_distribution(self, per_promo):
        from pyspark.sql import functions as F
        counts = dict((r["effectiveness_band"] or "INSUFFICIENT_DATA", (r["promos"], r["incremental_net_amt"]))
                      for r in per_promo.groupBy("effectiveness_band")
                      .agg(F.count(F.lit(1)).alias("promos"), F.sum("incremental_net_amt").alias("incremental_net_amt"))
                      .collect())
        total = sum(c for c, _ in counts.values()) or 1
        records = []
        for band in BAND_ORDER + tuple(sorted(set(counts) - set(BAND_ORDER))):
            promos, incremental = counts.get(band, (0, None))
            records.append(OrderedDict([("effectiveness_band", band), ("promos", promos),
                                        ("share_pct", round(promos * 100.0 / total, 1)),
                                        ("incremental_net_amt", incremental)]))
        return table_from_records("bands", "Effectiveness bands", records,
                                  column_formats={"promos": "int", "share_pct": "pct",
                                                  "incremental_net_amt": "money0"})

    def extra_metrics(self, document):
        return {"promotions": len(document.table("promotions")),
                "loss_making_promotions": len(document.table("worst_roi"))}


if __name__ == "__main__":
    import sys
    sys.exit(PromoReportJob.main())
