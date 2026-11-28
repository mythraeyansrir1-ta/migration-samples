"""
Weekly category performance report (``report_weekly_category``).

Runs on the fiscal week end (Saturday) after ``mart_weekly_category_performance.hql`` loaded the
week.  The numbers come from analytics.category_performance.CategoryPerformanceAnalyzer -- the
same class the category managers' notebook uses -- so the report and the notebook agree.

Sections
--------
* department roll-up with week-over-week and year-over-year growth;
* every category with margin status (RAG against ``business.kpi_targets.gross_margin_pct``)
  and performance flag (GROWING / STABLE / DECLINING / ALERT / NEW);
* top movers (largest absolute week-over-week change in both directions);
* region heat map: year-over-year growth per department and region;
* watch list: categories flagged ALERT, RED margin, stock-out rate above the target or return
  rate above the target.
"""
from collections import OrderedDict

from store_analytics.common.constants import DEPARTMENTS, REGIONS
from store_analytics.common.date_utils import format_date, week_start
from store_analytics.common.table_registry import Tables
from store_analytics.reporting.report_base import ReportJob
from store_analytics.reporting.report_formatter import table_from_records

SUMMARY_COLUMNS = ("dept_cd", "category_cd", "category_name", "net_amt", "wow_growth_pct", "yoy_growth_pct",
                   "share_of_dept_pct", "net_amt_rank_in_dept", "margin_pct", "margin_bps_wow", "margin_status",
                   "promo_share_pct", "return_rate_pct", "stockout_rate", "performance_flag")
SUMMARY_FORMATS = {
    "net_amt": "money0", "wow_growth_pct": "pct", "yoy_growth_pct": "pct", "share_of_dept_pct": "pct",
    "net_amt_rank_in_dept": "int", "margin_pct": "pct", "margin_bps_wow": "int", "margin_status": "rag",
    "promo_share_pct": "pct", "return_rate_pct": "pct", "stockout_rate": "ratio",
}


class WeeklyCategoryReportJob(ReportJob):
    """Weekly category and department performance with movers and a watch list."""

    job_name = "report_weekly_category"
    pipeline = "daily_sales"
    report_name = "weekly_category"
    input_tables = (Tables.MART_WEEKLY_CATEGORY_PERFORMANCE,)
    output_tables = ()
    output_paths = ("hdfs:/data/synthmart/exports/weekly_category",)

    def __init__(self, spark, config, run_date, dry_run=False, params=None):
        super(WeeklyCategoryReportJob, self).__init__(spark, config, run_date, dry_run=dry_run, params=params)
        self._analyzer = None

    @property
    def analyzer(self):
        if self._analyzer is None:
            from store_analytics.analytics.category_performance import CategoryPerformanceAnalyzer
            self._analyzer = CategoryPerformanceAnalyzer(self.spark, self.config, read_table_fn=self.read_table)
        return self._analyzer

    @property
    def week_start_date(self):
        explicit = self.param("week_start_dt", cast="date")
        return explicit or week_start(self.run_date)

    def _filters(self):
        regions = self.param("regions", cast=list)
        channels = self.param("channels", cast=list)
        unknown = [r for r in regions or [] if r not in REGIONS]
        if unknown:
            raise ValueError("unknown region code(s): %s" % ", ".join(unknown))
        return regions or None, channels or None

    # ------------------------------------------------------------------------------------
    def build_report(self):
        from pyspark.sql import functions as F
        week = self.week_start_date
        regions, channels = self._filters()
        summary = self.persist(self.analyzer.summarize_week(week, regions=regions, channels=channels))
        if not summary.take(1):
            self.logger.warning("weekly_category_performance has no rows for week %s", week)
            return None
        document = self.new_document(subtitle="Week starting %s" % format_date(week))
        document.metadata["week_start_dt"] = format_date(week)

        totals = summary.agg(F.sum("net_amt").alias("net"), F.sum("prior_net_amt").alias("prior"),
                             F.sum("ly_net_amt").alias("ly"), F.sum("margin_amt").alias("margin")).collect()[0]
        net = float(totals["net"] or 0)
        document.add_kpi("Net sales", net, "money0")
        if totals["prior"]:
            document.add_kpi("vs last week", (net / float(totals["prior"]) - 1) * 100, "pct")
        if totals["ly"]:
            yoy = (net / float(totals["ly"]) - 1) * 100
            target = float(self.config.get("business.kpi_targets.net_sales_growth_pct", 3.5))
            document.add_kpi("vs LY", yoy, "pct", status="GREEN" if yoy >= target else "AMBER" if yoy >= 0 else "RED")
        if net:
            document.add_kpi("Margin", float(totals["margin"] or 0) / net * 100, "pct")

        document.add_table(self.section("departments", "Departments", self.analyzer.department_rollup(summary),
                                        column_formats={"net_amt": "money0", "margin_amt": "money0",
                                                        "prior_net_amt": "money0", "ly_net_amt": "money0",
                                                        "categories": "int", "margin_pct": "pct",
                                                        "wow_growth_pct": "pct", "yoy_growth_pct": "pct"}))
        document.add_table(self.section("categories", "Categories", summary.select(*SUMMARY_COLUMNS),
                                        column_formats=SUMMARY_FORMATS))
        movers = self.analyzer.top_movers(summary, n=int(self.option("top_movers", 10)))
        document.add_table(self.section("top_movers", "Top movers week over week", movers,
                                        column_formats={"net_amt": "money0", "wow_change_amt": "money0",
                                                        "wow_growth_pct": "pct", "yoy_growth_pct": "pct"}))
        document.add_table(self.region_heatmap(week, regions, channels))
        watch = self.watch_list(summary)
        document.add_table(watch)
        flags = OrderedDict((row["performance_flag"], row["n"]) for row in
                            summary.groupBy("performance_flag").agg(F.count(F.lit(1)).alias("n")).collect())
        document.metadata["performance_flags"] = dict(flags)
        alerts = flags.get("ALERT", 0)
        document.add_kpi("Categories on alert", alerts, "int", status="RED" if alerts else "GREEN")
        document.notes.append("Margin status against the gross margin target of %.1f%% (amber within 5%%)."
                              % self.analyzer.margin_target_pct)
        return document

    def extra_metrics(self, document):
        return {"week_start_dt": document.metadata.get("week_start_dt"),
                "watch_list": len(document.table("watch_list"))}

    # ------------------------------------------------------------------------------------
    def region_heatmap(self, week, regions, channels):
        """Year-over-year growth per department (rows) and region (columns)."""
        by_region = self.analyzer.summarize_week(week, by=["region_cd"], regions=regions, channels=channels)
        from pyspark.sql import functions as F
        cells = (by_region.groupBy("dept_cd", "region_cd")
                 .agg(F.sum("net_amt").alias("net_amt"), F.sum("ly_net_amt").alias("ly_net_amt"))
                 .collect())
        region_codes = sorted(set(r["region_cd"] for r in cells if r["region_cd"]))
        matrix = OrderedDict()
        for row in sorted(cells, key=lambda r: (r["dept_cd"] or "", r["region_cd"] or "")):
            record = matrix.setdefault(row["dept_cd"], OrderedDict(
                [("dept_cd", row["dept_cd"]), ("dept_name", DEPARTMENTS.get(row["dept_cd"], row["dept_cd"]))]))
            ly = float(row["ly_net_amt"] or 0)
            record[row["region_cd"]] = round((float(row["net_amt"] or 0) / ly - 1) * 100, 1) if ly > 0 else None
        columns = ["dept_cd", "dept_name"] + region_codes
        return table_from_records("region_heatmap", "Year over year growth by department and region (%)",
                                  matrix.values(), columns=columns,
                                  column_formats=dict((r, "pct") for r in region_codes),
                                  column_labels=dict((r, "%s %s" % (r, REGIONS.get(r, ""))) for r in region_codes))

    def watch_list(self, summary):
        stockout_target = float(self.config.get("business.kpi_targets.stockout_rate_pct", 4.0)) / 100.0
        return_target = float(self.config.get("business.kpi_targets.return_rate_pct", 6.5))
        records = []
        for row in summary.select(*SUMMARY_COLUMNS).collect():
            reasons = []
            if row["performance_flag"] == "ALERT":
                reasons.append("sales down %.1f%% week over week" % (row["wow_growth_pct"] or 0))
            if row["margin_status"] == "RED":
                reasons.append("margin %.1f%% below target" % (row["margin_pct"] or 0))
            if row["stockout_rate"] is not None and float(row["stockout_rate"]) > stockout_target:
                reasons.append("stock-outs %.1f%%" % (float(row["stockout_rate"]) * 100))
            if row["return_rate_pct"] is not None and float(row["return_rate_pct"]) > return_target:
                reasons.append("returns %.1f%%" % float(row["return_rate_pct"]))
            if reasons:
                records.append(OrderedDict([
                    ("dept_cd", row["dept_cd"]), ("category_cd", row["category_cd"]),
                    ("category_name", row["category_name"]), ("net_amt", row["net_amt"]),
                    ("status", "RED" if len(reasons) > 1 or row["performance_flag"] == "ALERT"
                     or row["margin_status"] == "RED" else "AMBER"),
                    ("reasons", "; ".join(reasons)),
                ]))
        records.sort(key=lambda r: (r["status"] != "RED", r["dept_cd"] or "", r["category_cd"] or ""))
        return table_from_records("watch_list", "Watch list", records,
                                  columns=("dept_cd", "category_cd", "category_name", "net_amt", "status", "reasons"),
                                  column_formats={"net_amt": "money0", "status": "rag"})


if __name__ == "__main__":
    import sys
    sys.exit(WeeklyCategoryReportJob.main())
