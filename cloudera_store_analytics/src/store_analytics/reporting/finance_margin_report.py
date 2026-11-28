"""
Period-end finance margin report (``report_finance_margin``).

Runs on the last day of each fiscal period after ``mart_margin_summary.hql`` has loaded the
period.  Finance (FP&A) receives the workbook by e-mail and on the ``fin-share`` SFTP drop.

Sections
--------
* region / department / channel summaries: gross sales, discounts, net sales, returns, COGS,
  gross margin, supplier promo funding, shrink proxy, net margin, margin vs last year (bps);
* margin bridge per region: gross margin -> + promo funding -> - shrink proxy -> net margin,
  with the change against the previous fiscal period;
* margin erosion list: categories whose net margin fell by more than
  ``reports.finance_margin.erosion_bps`` basis points against last year;
* drill-down: category detail for the analyst's selection.  FP&A reruns the report for a single
  region or a list of categories with ``--param region=R02`` / ``--param category=C1010,C1020``
  (see the runbook, "ad-hoc margin drill-down").

All amounts are USD (the mart converts with the daily FX rates).
"""
from collections import OrderedDict

from store_analytics.common.date_utils import (
    fiscal_period_id,
    fiscal_period_info,
    format_fiscal_period_id,
    previous_fiscal_period,
)
from store_analytics.common.table_registry import Tables
from store_analytics.reporting.report_base import ReportJob
from store_analytics.reporting.report_formatter import table_from_records

AMOUNT_COLUMNS = ("gross_sales_amt", "discount_amt", "net_sales_amt", "returns_amt", "cogs_amt", "gross_margin_amt",
                  "promo_funding_amt", "shrink_proxy_amt", "net_margin_amt")
SUMMARY_FORMATS = dict([(c, "money0") for c in AMOUNT_COLUMNS] + [
    ("gross_margin_pct", "pct"), ("net_margin_pct", "pct"), ("ly_net_margin_pct", "pct"), ("margin_bps_change", "int"),
    ("share_of_sales_pct", "pct"), ("margin_status", "rag")])
DEFAULT_EROSION_BPS = 50

MARGIN_DRILLDOWN_SQL = """
SELECT region_cd,
       dept_cd,
       category_cd,
       channel,
       SUM(net_sales_amt)                                        AS net_sales_amt,
       SUM(gross_margin_amt)                                     AS gross_margin_amt,
       SUM(promo_funding_amt)                                    AS promo_funding_amt,
       SUM(shrink_proxy_amt)                                     AS shrink_proxy_amt,
       SUM(net_margin_amt)                                       AS net_margin_amt,
       ROUND(SUM(net_margin_amt) / SUM(net_sales_amt) * 100, 2)  AS net_margin_pct,
       ROUND(AVG(ly_net_margin_pct), 2)                          AS ly_net_margin_pct,
       CAST(ROUND(AVG(margin_bps_change)) AS INT)                AS margin_bps_change
FROM {table}
WHERE {where}
GROUP BY region_cd, dept_cd, category_cd, channel
ORDER BY net_margin_amt DESC
"""


class FinanceMarginReportJob(ReportJob):
    """Fiscal period margin report for Finance with bridge, erosion list and drill-down."""

    job_name = "report_finance_margin"
    pipeline = "finance_margin"
    report_name = "finance_margin"
    input_tables = (Tables.MART_MARGIN_SUMMARY,)
    output_tables = ()
    output_paths = ("hdfs:/data/synthmart/exports/finance_margin",)

    @property
    def period_id(self):
        return self.param("fiscal_period_id") or fiscal_period_id(self.run_date)

    def previous_period_id(self):
        info = fiscal_period_info(self.run_date)
        year, period = previous_fiscal_period(info.fiscal_year, info.fiscal_period)
        return format_fiscal_period_id(year, period)

    # ------------------------------------------------------------------------------------
    def _summary(self, frame, keys):
        from pyspark.sql import Window
        from pyspark.sql import functions as F
        aggregated = frame.groupBy(*keys).agg(*[F.sum(F.col(c).cast("double")).alias(c) for c in AMOUNT_COLUMNS] + [
            F.sum(F.col("ly_net_margin_pct").cast("double") * F.col("net_sales_amt").cast("double"))
             .alias("_ly_weighted")])
        net = F.col("net_sales_amt")
        target = float(self.config.get("business.kpi_targets.gross_margin_pct", 31.0))
        result = (aggregated
                  .withColumn("gross_margin_pct", F.round(F.when(net != 0, F.col("gross_margin_amt") / net * 100), 2))
                  .withColumn("net_margin_pct", F.round(F.when(net != 0, F.col("net_margin_amt") / net * 100), 2))
                  .withColumn("ly_net_margin_pct", F.round(F.when(net != 0, F.col("_ly_weighted") / net), 2))
                  .withColumn("margin_bps_change",
                              F.round((F.col("net_margin_pct") - F.col("ly_net_margin_pct")) * 100).cast("int"))
                  .withColumn("share_of_sales_pct", F.round(net / F.sum(net).over(Window.partitionBy()) * 100, 2))
                  .withColumn("margin_status", F.when(F.col("gross_margin_pct") >= target, "GREEN")
                              .when(F.col("gross_margin_pct") >= target * 0.95, "AMBER").otherwise("RED"))
                  .drop("_ly_weighted"))
        return result.orderBy(F.col("net_sales_amt").desc())

    def build_report(self):
        from pyspark.sql import functions as F
        period = self.period_id
        frame = self.persist(self.read_table(Tables.MART_MARGIN_SUMMARY, self.partition_filter("fiscal_period_id",
                                                                                                 period)))
        totals = frame.agg(*[F.sum(F.col(c).cast("double")).alias(c) for c in AMOUNT_COLUMNS]).collect()[0]
        if totals["net_sales_amt"] is None:
            self.logger.warning("margin_summary has no rows for %s", period)
            return None
        document = self.new_document(subtitle="Fiscal period %s (USD)" % period)
        document.metadata["fiscal_period_id"] = period
        net = float(totals["net_sales_amt"])
        gross_pct = float(totals["gross_margin_amt"] or 0) / net * 100 if net else None
        target = float(self.config.get("business.kpi_targets.gross_margin_pct", 31.0))
        document.add_kpi("Net sales", net, "money0")
        document.add_kpi("Gross margin", gross_pct, "pct",
                         status=None if gross_pct is None else "GREEN" if gross_pct >= target else
                         "AMBER" if gross_pct >= target * 0.95 else "RED", detail="target %.1f%%" % target)
        if net:
            document.add_kpi("Net margin", float(totals["net_margin_amt"] or 0) / net * 100, "pct")
        document.add_kpi("Promo funding", totals["promo_funding_amt"], "money0")
        document.add_kpi("Shrink proxy", totals["shrink_proxy_amt"], "money0")

        document.add_table(self.section("by_region", "Margin by region", self._summary(frame, ["region_cd"]),
                                        column_formats=SUMMARY_FORMATS))
        document.add_table(self.section("by_department", "Margin by department", self._summary(frame, ["dept_cd"]),
                                        column_formats=SUMMARY_FORMATS))
        document.add_table(self.section("by_channel", "Margin by channel and store format",
                                        self._summary(frame, ["channel", "store_format"]),
                                        column_formats=SUMMARY_FORMATS))
        document.add_table(self.margin_bridge(frame))
        document.add_table(self.erosion_list(frame))
        document.add_table(self.drilldown(period))
        document.notes.append("Shrink proxy = inventory value written down between period-start and period-end "
                              "snapshots that is not explained by sales or receipts (mart_margin_summary.hql).")
        return document

    # ------------------------------------------------------------------------------------
    def margin_bridge(self, frame):
        """Gross -> net margin per region, with the net margin of the previous period."""
        from pyspark.sql import functions as F
        current = frame.groupBy("region_cd").agg(*[F.sum(F.col(c).cast("double")).alias(c) for c in (
            "net_sales_amt", "gross_margin_amt", "promo_funding_amt", "shrink_proxy_amt", "net_margin_amt")]).collect()
        previous_id = self.previous_period_id()
        previous = dict((r["region_cd"], (r["net_sales_amt"], r["net_margin_amt"])) for r in
                        self.read_table(Tables.MART_MARGIN_SUMMARY, self.partition_filter("fiscal_period_id", previous_id))
                        .groupBy("region_cd").agg(F.sum(F.col("net_sales_amt").cast("double")).alias("net_sales_amt"),
                                                  F.sum(F.col("net_margin_amt").cast("double")).alias("net_margin_amt"))
                        .collect())
        records = []
        for row in sorted(current, key=lambda r: r["region_cd"] or ""):
            gross, funding = float(row["gross_margin_amt"] or 0), float(row["promo_funding_amt"] or 0)
            shrink, net_margin = float(row["shrink_proxy_amt"] or 0), float(row["net_margin_amt"] or 0)
            unexplained = round(net_margin - (gross + funding - shrink), 2)
            prev_sales, prev_margin = previous.get(row["region_cd"], (None, None))
            prev_pct = float(prev_margin) / float(prev_sales) * 100 if prev_sales else None
            pct = net_margin / float(row["net_sales_amt"]) * 100 if row["net_sales_amt"] else None
            records.append(OrderedDict([
                ("region_cd", row["region_cd"]), ("gross_margin_amt", gross), ("promo_funding_amt", funding),
                ("shrink_proxy_amt", -shrink), ("other_amt", unexplained), ("net_margin_amt", net_margin),
                ("net_margin_pct", None if pct is None else round(pct, 2)),
                ("prev_period_net_margin_pct", None if prev_pct is None else round(prev_pct, 2)),
                ("bps_vs_prev_period", None if pct is None or prev_pct is None else int(round((pct - prev_pct) * 100))),
            ]))
        return table_from_records("margin_bridge", "Margin bridge by region (vs %s)" % previous_id, records,
                                  column_formats={"gross_margin_amt": "money0", "promo_funding_amt": "money0",
                                                  "shrink_proxy_amt": "money0", "other_amt": "money0",
                                                  "net_margin_amt": "money0", "net_margin_pct": "pct",
                                                  "prev_period_net_margin_pct": "pct", "bps_vs_prev_period": "int"})

    def erosion_list(self, frame):
        from pyspark.sql import functions as F
        threshold = int(self.option("erosion_bps", DEFAULT_EROSION_BPS))
        eroded = (self._summary(frame, ["dept_cd", "category_cd"])
                  .where(F.col("margin_bps_change") <= -threshold)
                  .select("dept_cd", "category_cd", "net_sales_amt", "net_margin_amt", "net_margin_pct",
                          "ly_net_margin_pct", "margin_bps_change")
                  .orderBy("margin_bps_change"))
        return self.section("margin_erosion", "Categories with net margin down %d bps or more vs LY" % threshold,
                            eroded, column_formats=SUMMARY_FORMATS)

    # ------------------------------------------------------------------------------------
    def drilldown_sql(self, period):
        """Category drill-down statement for the analyst's region / category selection."""
        where = ["fiscal_period_id = '%s'" % period]
        region = self.param("region")
        if region:
            where.append("region_cd = '%s'" % region)
        category = self.param("category")
        if category:
            where.append("category_cd IN (%s)" % ", ".join("'%s'" % c.strip() for c in str(category).split(",")))
        channel = self.param("channel")
        if channel:
            where.append("channel = '%s'" % channel)
        return MARGIN_DRILLDOWN_SQL.format(table=Tables.MART_MARGIN_SUMMARY, where=" AND ".join(where))

    def drilldown(self, period):
        sql = self.drilldown_sql(period)
        self.logger.info("Margin drill-down: %s", " ".join(sql.split())[:400])
        frame = self.spark.sql(sql)
        selection = ", ".join("%s=%s" % (k, self.param(k)) for k in ("region", "category", "channel") if self.param(k))
        return self.section("drilldown", "Category drill-down%s" % (" (%s)" % selection if selection else ""), frame,
                            column_formats=SUMMARY_FORMATS)

    def extra_metrics(self, document):
        return {"fiscal_period_id": document.metadata.get("fiscal_period_id"),
                "eroded_categories": len(document.table("margin_erosion"))}


if __name__ == "__main__":
    import sys
    sys.exit(FinanceMarginReportJob.main())
