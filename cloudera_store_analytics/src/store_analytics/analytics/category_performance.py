"""
Category performance analysis over synth_mart.weekly_category_performance.

``CategoryPerformanceAnalyzer`` is the library behind the Monday category review
(notebook ``analytics/category_performance_review``), the weekly category report and the
category panel of the exec dashboard.  It works on the weekly mart (written by
sql/marts/mart_weekly_category_performance.hql) and only drills into
synth_core.v_sales_enriched for the daily trend used by the anomaly scan.

Conventions: amounts in USD (the mart is built from ``net_amt_usd``), percentages in
percent units with two decimals, weeks start on Sunday (4-5-4 calendar), last year is the
same fiscal week 364 days earlier.  Week-over-week and year-over-year growth are NULL when
the comparison week has no sales for the category.

``read_table_fn(table_name, partition_filter)`` lets a SparkJob pass its stubbable
``read_table``; notebooks just pass ``(spark, cfg)``.
"""
import collections
import datetime
import logging

from store_analytics.common.date_utils import add_days, format_date, parse_date, same_day_last_year, week_start
from store_analytics.common.table_registry import Tables

LOG = logging.getLogger(__name__)

CATEGORY_KEYS = ("dept_cd", "dept_name", "category_cd", "category_name")
MOVER_COLUMNS = ("category_cd", "category_name", "net_amt", "wow_change_amt", "wow_growth_pct", "yoy_growth_pct")
#: growth thresholds (percent) of the performance flag; reports.yaml can override per report
DEFAULT_FLAG_THRESHOLDS = {"growing_yoy_pct": 3.0, "declining_yoy_pct": -3.0, "alert_wow_pct": -15.0}
DEFAULT_TREND_WEEKS = 13


class CategoryPerformanceAnalyzer(object):
    """Week summaries, movers and trends per category (see module docstring)."""

    def __init__(self, spark, config, read_table_fn=None):
        self.spark = spark
        self.config = config
        self._read_table_fn = read_table_fn
        target = None
        if config is not None:
            target = config.get("business.kpi_targets.gross_margin_pct", None)
        self.margin_target_pct = float(target) if target is not None else 31.0
        thresholds = dict(DEFAULT_FLAG_THRESHOLDS)
        configured = config.get("analytics.category_performance.flag_thresholds", None) if config is not None else None
        thresholds.update(configured or {})
        self.thresholds = thresholds

    # -- I/O ---------------------------------------------------------------------------------
    def _read(self, table_name, partition_filter=None):
        if self._read_table_fn is not None:
            return self._read_table_fn(table_name, partition_filter)
        frame = self.spark.table(table_name)
        if partition_filter is not None:
            frame = frame.where(partition_filter)
        return frame

    @staticmethod
    def normalize_week(value):
        """Sunday of the week containing ``value`` (accepts dates and strings)."""
        return week_start(parse_date(value))

    def weeks_for(self, week):
        current = self.normalize_week(week)
        return collections.OrderedDict([
            ("current", current),
            ("prior", add_days(current, -7)),
            ("ly", same_day_last_year(current)),
        ])

    def weekly_frame(self, weeks, regions=None, channels=None):
        """Mart rows of the given weeks, optionally restricted to regions / channels."""
        from pyspark.sql import functions as F

        values = ", ".join("'%s'" % format_date(w) for w in weeks)
        frame = self._read(Tables.MART_WEEKLY_CATEGORY_PERFORMANCE, "week_start_dt IN (%s)" % values)
        if regions:
            frame = frame.where(F.col("region_cd").isin(list(regions)))
        if channels:
            frame = frame.where(F.col("channel").isin(list(channels)))
        return frame

    # -- summaries ---------------------------------------------------------------------------
    def _aggregate(self, frame, keys):
        from pyspark.sql import functions as F

        net = F.col("net_amt").cast("double")
        return frame.groupBy(*(list(keys) + ["week_start_dt"])).agg(
            F.sum(net).alias("net_amt"),
            F.sum(F.col("units")).alias("units"),
            F.sum(F.col("margin_amt").cast("double")).alias("margin_amt"),
            F.sum(F.col("promo_net_amt").cast("double")).alias("promo_net_amt"),
            F.sum(F.col("return_amt").cast("double")).alias("return_amt"),
            # stock-out rate is a share of SKU-days; weight the regional rates by sales
            (F.sum(F.col("stockout_rate").cast("double") * net) / F.sum(net)).alias("stockout_rate"),
        )

    def summarize_week(self, week_start, by=None, regions=None, channels=None):
        """One row per category (plus ``by`` columns, e.g. ``["region_cd"]``) for the week.

        Columns: week_start_dt, dept/category keys, [by], net_amt, units, margin_amt,
        margin_pct, margin_bps_wow, promo_share_pct, return_rate_pct, stockout_rate,
        prior_net_amt, ly_net_amt, wow_change_amt, wow_growth_pct, yoy_change_amt,
        yoy_growth_pct, share_of_dept_pct, net_amt_rank_in_dept, margin_status,
        performance_flag.
        """
        from pyspark.sql import Window
        from pyspark.sql import functions as F

        weeks = self.weeks_for(week_start)
        keys = list(CATEGORY_KEYS) + list(by or [])
        join_keys = ["category_cd"] + list(by or [])
        aggregated = self._aggregate(self.weekly_frame(weeks.values(), regions, channels), keys)
        current = aggregated.where(F.col("week_start_dt") == format_date(weeks["current"]))

        def comparison(label, week):
            return (aggregated.where(F.col("week_start_dt") == format_date(week))
                    .select(*(join_keys + [F.col("net_amt").alias(label + "_net_amt"),
                                           F.col("margin_amt").alias(label + "_margin_amt")])))

        summary = (current.join(comparison("prior", weeks["prior"]), join_keys, "left")
                          .join(comparison("ly", weeks["ly"]).drop("ly_margin_amt"), join_keys, "left"))
        net = F.col("net_amt")
        margin_pct = F.when(net != 0, F.col("margin_amt") / net * 100)
        prior_margin_pct = F.when(F.col("prior_net_amt") != 0, F.col("prior_margin_amt") / F.col("prior_net_amt") * 100)
        dept_window = Window.partitionBy(*(["dept_cd"] + list(by or [])))
        summary = (summary
                   .withColumn("margin_pct", F.round(margin_pct, 2))
                   .withColumn("margin_bps_wow", F.round((margin_pct - prior_margin_pct) * 100, 0).cast("int"))
                   .withColumn("promo_share_pct", F.round(F.when(net != 0, F.col("promo_net_amt") / net * 100), 2))
                   .withColumn("return_rate_pct", F.round(F.when(net != 0, F.col("return_amt") / net * 100), 2))
                   .withColumn("stockout_rate", F.round(F.col("stockout_rate"), 4))
                   .withColumn("wow_change_amt", F.round(net - F.col("prior_net_amt"), 2))
                   .withColumn("wow_growth_pct", F.round(F.when(F.col("prior_net_amt") > 0,
                                                                (net / F.col("prior_net_amt") - 1) * 100), 2))
                   .withColumn("yoy_change_amt", F.round(net - F.col("ly_net_amt"), 2))
                   .withColumn("yoy_growth_pct", F.round(F.when(F.col("ly_net_amt") > 0,
                                                                (net / F.col("ly_net_amt") - 1) * 100), 2))
                   .withColumn("share_of_dept_pct", F.round(net / F.sum(net).over(dept_window) * 100, 2))
                   .withColumn("net_amt_rank_in_dept",
                               F.row_number().over(dept_window.orderBy(net.desc(), F.col("category_cd"))))
                   .withColumn("net_amt", F.round(net, 2))
                   .withColumn("margin_amt", F.round(F.col("margin_amt"), 2)))
        summary = summary.withColumn("margin_status", self._margin_status(F.col("margin_pct")))
        summary = summary.withColumn("performance_flag", self._performance_flag())
        return summary.drop("prior_margin_amt", "promo_net_amt", "return_amt").orderBy("dept_cd", "category_cd")

    def _margin_status(self, margin_pct):
        """RAG against ``business.kpi_targets.gross_margin_pct`` (same rule as BR-17, 5 % tolerance)."""
        from pyspark.sql import functions as F

        target = self.margin_target_pct
        return (F.when(margin_pct.isNull(), F.lit(None))
                 .when(margin_pct >= F.lit(target), F.lit("GREEN"))
                 .when(margin_pct >= F.lit(target - abs(target) * 0.05), F.lit("AMBER"))
                 .otherwise(F.lit("RED")))

    def _performance_flag(self):
        from pyspark.sql import functions as F

        yoy = F.col("yoy_growth_pct")
        wow = F.col("wow_growth_pct")
        t = self.thresholds
        return (F.when(F.col("ly_net_amt").isNull(), F.lit("NEW"))
                 .when(wow <= F.lit(float(t["alert_wow_pct"])), F.lit("ALERT"))
                 .when(yoy >= F.lit(float(t["growing_yoy_pct"])), F.lit("GROWING"))
                 .when(yoy <= F.lit(float(t["declining_yoy_pct"])), F.lit("DECLINING"))
                 .otherwise(F.lit("STABLE")))

    def top_movers(self, df, n=10, metric="wow_change_amt"):
        """The ``n`` categories with the largest absolute ``metric`` (both directions)."""
        from pyspark.sql import functions as F

        if metric not in df.columns:
            raise ValueError("metric %s not in the summary frame" % metric)
        columns = [c for c in MOVER_COLUMNS if c in df.columns]
        if metric not in columns:
            columns.append(metric)
        return (df.where(F.col(metric).isNotNull())
                  .orderBy(F.abs(F.col(metric)).desc(), F.col("category_cd"))
                  .select(*columns)
                  .limit(int(n)))

    def department_rollup(self, summary):
        """Department totals of a :meth:`summarize_week` frame with growth rates."""
        from pyspark.sql import functions as F

        rolled = summary.groupBy("dept_cd", "dept_name").agg(
            F.sum("net_amt").alias("net_amt"), F.sum("margin_amt").alias("margin_amt"),
            F.sum("prior_net_amt").alias("prior_net_amt"), F.sum("ly_net_amt").alias("ly_net_amt"),
            F.count(F.lit(1)).alias("categories"))
        return (rolled
                .withColumn("margin_pct", F.round(F.col("margin_amt") / F.col("net_amt") * 100, 2))
                .withColumn("wow_growth_pct", F.round(F.when(F.col("prior_net_amt") > 0,
                                                             (F.col("net_amt") / F.col("prior_net_amt") - 1) * 100), 2))
                .withColumn("yoy_growth_pct", F.round(F.when(F.col("ly_net_amt") > 0,
                                                             (F.col("net_amt") / F.col("ly_net_amt") - 1) * 100), 2))
                .orderBy(F.col("net_amt").desc()))

    def underperformers(self, summary, min_net_amt=0.0):
        """Categories flagged ALERT or DECLINING, or below the margin target (RED)."""
        from pyspark.sql import functions as F

        return (summary.where((F.col("net_amt") >= F.lit(float(min_net_amt)))
                              & (F.col("performance_flag").isin("ALERT", "DECLINING")
                                 | (F.col("margin_status") == "RED")))
                       .orderBy(F.col("wow_change_amt").asc_nulls_last()))

    # -- trends --------------------------------------------------------------------------------
    def weekly_trend(self, week_start, weeks=DEFAULT_TREND_WEEKS, categories=None):
        """Weekly net sales / margin per category for the ``weeks`` weeks ending at ``week_start``."""
        from pyspark.sql import functions as F

        last = self.normalize_week(week_start)
        week_list = [add_days(last, -7 * i) for i in range(int(weeks) - 1, -1, -1)]
        frame = self.weekly_frame(week_list)
        if categories:
            frame = frame.where(F.col("category_cd").isin(list(categories)))
        trend = self._aggregate(frame, ["category_cd", "category_name"])
        return (trend.withColumn("margin_pct", F.round(F.col("margin_amt") / F.col("net_amt") * 100, 2))
                     .select("category_cd", "category_name", "week_start_dt", F.round("net_amt", 2).alias("net_amt"),
                             "units", "margin_pct")
                     .orderBy("category_cd", "week_start_dt"))

    def trend_slopes(self, trend_df):
        """Least-squares slope of weekly net sales per category (USD per week, collected: <= ~25 rows)."""
        from store_analytics.analytics.statistical_utils import linear_trend

        series = collections.defaultdict(list)
        for row in trend_df.select("category_cd", "week_start_dt", "net_amt").orderBy("category_cd",
                                                                                      "week_start_dt").collect():
            series[row["category_cd"]].append(float(row["net_amt"]) if row["net_amt"] is not None else None)
        slopes = collections.OrderedDict()
        for category, values in sorted(series.items()):
            fit = linear_trend(values)
            slopes[category] = round(fit.slope, 2) if fit is not None else None
        return slopes

    def daily_series(self, start, end, metric="net_amt", channel="STORE"):
        """Daily category x region series from v_sales_enriched for the anomaly scan.

        ``metric`` is ``net_amt`` (USD) or ``margin_rate`` (margin / net as a fraction).
        """
        from pyspark.sql import functions as F

        start_d, end_d = parse_date(start), parse_date(end)
        if end_d < start_d:
            raise ValueError("end %s before start %s" % (end_d, start_d))
        frame = self._read(Tables.V_SALES_ENRICHED, "sale_dt BETWEEN '%s' AND '%s'" % (format_date(start_d),
                                                                                       format_date(end_d)))
        if channel:
            frame = frame.where(F.col("channel") == channel)
        daily = frame.groupBy("category_cd", "region_cd", "sale_dt").agg(
            F.sum(F.col("net_amt_usd").cast("double")).alias("net_amt"),
            F.sum(F.col("margin_amt").cast("double")).alias("margin_amt"),
            F.sum(F.col("net_amt").cast("double")).alias("_net_local"))
        daily = daily.withColumn("margin_rate", F.when(F.col("_net_local") != 0,
                                                       F.col("margin_amt") / F.col("_net_local"))).drop("_net_local")
        if metric not in ("net_amt", "margin_rate"):
            raise ValueError("metric must be net_amt or margin_rate, got %r" % metric)
        return daily

    def anomaly_scan(self, week_start, metric="margin_rate", history_days=91, threshold=3.0, window=28):
        """Anomalous days of the week (category x region) against the preceding history."""
        from pyspark.sql import functions as F
        from store_analytics.analytics.anomaly_detection import detect_anomalies

        first = self.normalize_week(week_start)
        daily = self.daily_series(first - datetime.timedelta(days=int(history_days)), add_days(first, 6), metric)
        flagged = detect_anomalies(daily, metric, ["category_cd", "region_cd"], "sale_dt", method="zscore",
                                   threshold=threshold, window=window)
        return (flagged.where(F.col("is_anomaly") & (F.col("sale_dt") >= format_date(first)))
                       .orderBy("category_cd", "region_cd", "sale_dt"))
