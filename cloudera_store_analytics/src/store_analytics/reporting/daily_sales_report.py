"""
Daily flash sales report (``report_daily_sales``).

Store operations get this at 06:30 local time: yesterday's net sales per store against the same
day last year, week to date and period to date, region subtotals, the channel mix, exception
flags for the store operations desk, last week's week-over-week table and stores whose sales
dropped unusually (anomaly detection over the trailing 28 days).

Two engines produce the flash section (``reports.daily_sales.engine``):

* ``impala`` (prod default since RDE-610) renders ``sql/marts/impala_daily_flash_sales.sql``
  and runs it on the reporting pool -- nine seconds instead of a Spark job start-up;
* ``spark`` computes the same numbers from ``synth_mart.daily_store_sales`` with the DataFrame
  API.  Used in dev (no reporting pool) and as the automatic fallback when impala-shell fails.

The weekly section reads the Impala view ``synth_mart.v_store_sales_wow`` (its text is Impala
SQL, Spark cannot expand it); without Impala it is recomputed from the daily mart.

Amounts are in store currency, exactly like the legacy flash report (R04 mixes CAD) -- Finance
uses margin_summary for USD figures.
"""
import datetime
from collections import OrderedDict

from store_analytics.common.date_utils import add_days, fiscal_period_info, format_date, week_start
from store_analytics.common.exceptions import ExternalCommandError
from store_analytics.common.table_registry import Tables
from store_analytics.reporting.report_base import ReportJob
from store_analytics.reporting.report_formatter import table_from_records

FLASH_SQL = "marts/impala_daily_flash_sales.sql"
HISTORY_DAYS = 35
FLASH_NUMERIC_COLUMNS = ("day_net_amt", "day_ly_net_amt", "day_yoy_pct", "day_txn_count", "day_avg_ticket",
                         "day_margin_pct", "wtd_net_amt", "wtd_yoy_pct", "ptd_net_amt", "ptd_yoy_pct",
                         "rank_in_region")
FLASH_COLUMNS = ("row_type", "region_cd", "store_id", "store_name", "store_format") + FLASH_NUMERIC_COLUMNS + (
    "exception_flag",)
FLASH_FORMATS = {
    "day_net_amt": "money", "day_ly_net_amt": "money", "day_yoy_pct": "pct", "day_txn_count": "int",
    "day_avg_ticket": "money", "day_margin_pct": "pct", "wtd_net_amt": "money", "wtd_yoy_pct": "pct",
    "ptd_net_amt": "money", "ptd_yoy_pct": "pct", "rank_in_region": "int",
}
WOW_COLUMNS = ("week_start_dt", "store_id", "store_name", "region_cd", "channel", "days_in_week", "net_amt",
               "prev_week_net_amt", "wow_growth_pct", "yoy_growth_pct", "txn_count", "avg_ticket", "margin_pct")
# thresholds of the exception flags; identical to the CASE in impala_daily_flash_sales.sql
DROP_VS_LY_FACTOR = 0.8
DROP_VS_4WK_FACTOR = 0.7
MARGIN_LOW, MARGIN_HIGH = 0.10, 0.60
HIGH_RETURNS_RATIO = 0.25


def _to_number(value):
    if value in (None, "", "NULL"):
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return value
    return int(number) if number.is_integer() and abs(number) < 1e15 and "." not in str(value) else number


def _pct(numerator, denominator):
    if numerator is None or not denominator:
        return None
    return round((float(numerator) - float(denominator)) / float(denominator) * 100.0, 2)


class DailySalesReportJob(ReportJob):
    """Daily flash sales report per store, region and channel."""

    job_name = "report_daily_sales"
    pipeline = "daily_sales"
    report_name = "daily_sales"
    input_tables = (Tables.MART_DAILY_STORE_SALES, Tables.V_STORE_SALES_WOW, Tables.DIM_STORE)
    output_tables = ()
    output_paths = ("hdfs:/data/synthmart/exports/daily_sales",)

    # ------------------------------------------------------------------------------------
    def build_report(self):
        flash_rows, engine_used = self.flash_rows()
        if not any(r["row_type"] == "STORE" for r in flash_rows):
            self.logger.warning("daily_store_sales has no rows for %s", self.run_date_str)
            return None
        document = self.new_document(subtitle="engine %s" % engine_used)
        document.metadata["flash_engine"] = engine_used
        chain = next((r for r in flash_rows if r["row_type"] == "CHAIN"), None)
        stores = [r for r in flash_rows if r["row_type"] == "STORE"]
        regions = [r for r in flash_rows if r["row_type"] == "REGION"]
        exceptions = [r for r in stores if r.get("exception_flag")]
        if chain:
            target = float(self.config.get("business.kpi_targets.net_sales_growth_pct", 3.5))
            yoy = chain.get("day_yoy_pct")
            document.add_kpi("Net sales", chain.get("day_net_amt"), "money0")
            document.add_kpi("vs LY", yoy, "pct", status=None if yoy is None else (
                "GREEN" if yoy >= target else "AMBER" if yoy >= 0 else "RED"))
            document.add_kpi("Transactions", chain.get("day_txn_count"), "int")
            document.add_kpi("Avg ticket", chain.get("day_avg_ticket"), "money")
            document.add_kpi("WTD vs LY", chain.get("wtd_yoy_pct"), "pct")
            document.add_kpi("PTD vs LY", chain.get("ptd_yoy_pct"), "pct")
        document.add_kpi("Store exceptions", len(exceptions), "int", status="RED" if exceptions else "GREEN")

        document.add_table(table_from_records("region_summary", "Regions and chain",
                                              ([chain] if chain else []) + regions,
                                              columns=FLASH_COLUMNS, column_formats=FLASH_FORMATS))
        document.add_table(table_from_records("store_flash", "Stores", stores, columns=FLASH_COLUMNS,
                                              column_formats=FLASH_FORMATS))
        document.add_table(table_from_records("store_exceptions", "Store exceptions", exceptions,
                                              columns=("region_cd", "store_id", "store_name", "exception_flag",
                                                       "day_net_amt", "day_ly_net_amt", "day_txn_count"),
                                              column_formats=FLASH_FORMATS,
                                              note="Flags: NO_TRANSACTIONS, DOWN_20PCT_VS_LY, DOWN_30PCT_VS_4WK, "
                                                   "MARGIN_OUTLIER, HIGH_RETURNS"))
        document.add_table(self.channel_mix_section())
        weekly = self.weekly_section()
        if weekly is not None:
            document.add_table(weekly)
        anomalies = self.anomaly_section()
        if anomalies is not None:
            document.add_table(anomalies)
        document.notes.append("Amounts in store currency; region R04 and the chain total mix CAD and USD.")
        document.notes.append("Same day last year = business date minus 364 days.")
        return document

    def extra_metrics(self, document):
        return {"flash_engine": document.metadata.get("flash_engine"),
                "store_exceptions": len(document.table("store_exceptions"))}

    # ------------------------------------------------------------------------------------
    # flash
    # ------------------------------------------------------------------------------------
    def flash_rows(self):
        """Flash rows (STORE / REGION / CHAIN) and the engine that produced them."""
        if self.engine == "impala":
            try:
                rows = self.query_impala_file(FLASH_SQL, {"run_dt": self.run_date_str})
                return [self._typed_flash_row(r) for r in rows], "impala"
            except (ExternalCommandError, OSError) as exc:
                if not self.option("fallback_to_spark", True):
                    raise
                self.logger.warning("Impala flash query failed (%s); falling back to Spark", exc)
                self.increment_metric("impala_fallbacks")
        return self.flash_rows_spark(), "spark"

    @staticmethod
    def _typed_flash_row(row):
        typed = OrderedDict()
        for column in FLASH_COLUMNS:
            value = row.get(column)
            typed[column] = _to_number(value) if column in FLASH_NUMERIC_COLUMNS else (value or None)
        return typed

    def _history_frame(self):
        info = fiscal_period_info(self.run_date)
        start = min(add_days(self.run_date, -HISTORY_DAYS), info.period_start, week_start(self.run_date))
        return self.read_table(Tables.MART_DAILY_STORE_SALES,
                               self.partition_range_filter("sale_dt", start, self.run_date_str))

    def flash_rows_spark(self):
        from pyspark.sql import functions as F
        info = fiscal_period_info(self.run_date)
        run_dt, wk_start = self.run_date_str, format_date(week_start(self.run_date))
        period_start = format_date(info.period_start)
        daily = (self._history_frame()
                 .groupBy("store_id", "store_name", "region_cd", "store_format", "sale_dt")
                 .agg(F.sum("net_amt").alias("net_amt"), F.sum("ly_net_amt").alias("ly_net_amt"),
                      F.sum("txn_count").alias("txn_count"), F.sum("margin_amt").alias("margin_amt"),
                      F.sum("return_amt").alias("return_amt")))
        day = F.col("sale_dt") == run_dt
        same_weekday = (F.col("sale_dt") != run_dt) & \
            (F.datediff(F.lit(run_dt).cast("date"), F.col("sale_dt").cast("date")) % 7 == 0)

        def when_sum(condition, column):
            return F.sum(F.when(condition, F.col(column)))

        stores = daily.groupBy("store_id", "store_name", "region_cd", "store_format").agg(
            when_sum(day, "net_amt").alias("day_net_amt"),
            when_sum(day, "ly_net_amt").alias("day_ly_net_amt"),
            when_sum(day, "txn_count").alias("day_txn_count"),
            when_sum(day, "margin_amt").alias("day_margin_amt"),
            when_sum(day, "return_amt").alias("day_return_amt"),
            when_sum(F.col("sale_dt") >= wk_start, "net_amt").alias("wtd_net_amt"),
            when_sum(F.col("sale_dt") >= wk_start, "ly_net_amt").alias("wtd_ly_net_amt"),
            when_sum(F.col("sale_dt") >= period_start, "net_amt").alias("ptd_net_amt"),
            when_sum(F.col("sale_dt") >= period_start, "ly_net_amt").alias("ptd_ly_net_amt"),
            F.avg(F.when(same_weekday, F.col("net_amt"))).alias("same_weekday_avg_net_amt"))
        records = [row.asDict() for row in stores.collect()]
        return self.assemble_flash(records)

    @staticmethod
    def exception_flag(record):
        net = float(record.get("day_net_amt") or 0)
        ly = record.get("day_ly_net_amt")
        txn = record.get("day_txn_count") or 0
        avg4 = record.get("same_weekday_avg_net_amt")
        margin = record.get("day_margin_amt")
        returns = record.get("day_return_amt")
        if txn == 0 and record.get("store_format") != "ONLINE_DC":
            return "NO_TRANSACTIONS"
        if ly is not None and float(ly) > 0 and net < float(ly) * DROP_VS_LY_FACTOR:
            return "DOWN_20PCT_VS_LY"
        if ly is None and avg4 is not None and float(avg4) > 0 and net < float(avg4) * DROP_VS_4WK_FACTOR:
            return "DOWN_30PCT_VS_4WK"
        if net > 0 and margin is not None and not MARGIN_LOW <= float(margin) / net <= MARGIN_HIGH:
            return "MARGIN_OUTLIER"
        if net > 0 and returns is not None and float(returns) / net > HIGH_RETURNS_RATIO:
            return "HIGH_RETURNS"
        return None

    def assemble_flash(self, records):
        """Store rows with ranks/flags plus REGION and CHAIN rows, in report order."""
        def finish(rec, row_type):
            net, txn = rec.get("day_net_amt"), rec.get("day_txn_count")
            margin = rec.get("day_margin_amt")
            return OrderedDict([
                ("row_type", row_type), ("region_cd", rec.get("region_cd")), ("store_id", rec.get("store_id")),
                ("store_name", rec.get("store_name")), ("store_format", rec.get("store_format")),
                ("day_net_amt", round(float(net or 0), 2)),
                ("day_ly_net_amt", None if rec.get("day_ly_net_amt") is None else round(float(rec["day_ly_net_amt"]), 2)),
                ("day_yoy_pct", _pct(net, rec.get("day_ly_net_amt"))),
                ("day_txn_count", int(txn or 0)),
                ("day_avg_ticket", round(float(net) / txn, 2) if net is not None and txn else None),
                ("day_margin_pct", round(float(margin) / float(net) * 100, 2) if margin is not None and net else None),
                ("wtd_net_amt", round(float(rec.get("wtd_net_amt") or 0), 2)),
                ("wtd_yoy_pct", _pct(rec.get("wtd_net_amt"), rec.get("wtd_ly_net_amt"))),
                ("ptd_net_amt", round(float(rec.get("ptd_net_amt") or 0), 2)),
                ("ptd_yoy_pct", _pct(rec.get("ptd_net_amt"), rec.get("ptd_ly_net_amt"))),
                ("rank_in_region", rec.get("rank_in_region")),
                ("exception_flag", rec.get("exception_flag")),
            ])

        sums = ("day_net_amt", "day_ly_net_amt", "day_txn_count", "day_margin_amt", "day_return_amt",
                "wtd_net_amt", "wtd_ly_net_amt", "ptd_net_amt", "ptd_ly_net_amt")

        def rollup(group, **fixed):
            total = dict(fixed)
            for column in sums:
                values = [float(r[column]) for r in group if r.get(column) is not None]
                total[column] = sum(values) if values else None
            return total

        for rec in records:
            rec["exception_flag"] = self.exception_flag(rec)
        by_region = OrderedDict()
        for rec in sorted(records, key=lambda r: (r.get("region_cd") or "", -float(r.get("day_net_amt") or 0))):
            by_region.setdefault(rec.get("region_cd"), []).append(rec)
        ordered, region_totals = [], []
        for region_cd, group in by_region.items():
            rank, previous = 0, None
            for position, rec in enumerate(group, start=1):
                value = float(rec.get("day_net_amt") or 0)
                if value != previous:
                    rank, previous = position, value
                rec["rank_in_region"] = rank
            flags = sorted(set(r["exception_flag"] for r in group if r["exception_flag"]))
            flagged = sum(1 for r in group if r["exception_flag"])
            region = rollup(group, region_cd=region_cd, store_name="Region %s total" % region_cd,
                            exception_flag="%d store exception(s): %s" % (flagged, ",".join(flags)) if flagged else None)
            region_totals.append(region)
            ordered.append(finish(region, "REGION"))
            ordered.extend(finish(rec, "STORE") for rec in group)
        chain = rollup(region_totals, region_cd="ALL", store_name="Chain total")
        return [finish(chain, "CHAIN")] + ordered

    # ------------------------------------------------------------------------------------
    # other sections
    # ------------------------------------------------------------------------------------
    def channel_mix_section(self):
        from pyspark.sql import Window
        from pyspark.sql import functions as F
        day = self.read_table(Tables.MART_DAILY_STORE_SALES, self.partition_filter("sale_dt"))
        mix = (day.groupBy("channel")
                  .agg(F.sum("net_amt").alias("net_amt"), F.sum("ly_net_amt").alias("ly_net_amt"),
                       F.sum("txn_count").alias("txn_count"), F.sum("margin_amt").alias("margin_amt"),
                       F.sum(F.col("net_amt") * F.col("loyalty_txn_pct")).alias("_loyalty_weighted"))
                  .withColumn("share_pct", F.round(F.col("net_amt") / F.sum("net_amt").over(Window.partitionBy())
                                                   * 100, 2))
                  .withColumn("yoy_pct", F.round(F.when(F.col("ly_net_amt") > 0,
                                                        (F.col("net_amt") / F.col("ly_net_amt") - 1) * 100), 2))
                  .withColumn("margin_pct", F.round(F.when(F.col("net_amt") != 0,
                                                           F.col("margin_amt") / F.col("net_amt") * 100), 2))
                  .withColumn("loyalty_txn_pct", F.round(F.when(F.col("net_amt") != 0,
                                                                F.col("_loyalty_weighted") / F.col("net_amt")), 2))
                  .select("channel", "net_amt", "share_pct", "yoy_pct", "txn_count", "margin_pct", "loyalty_txn_pct")
                  .orderBy(F.col("net_amt").desc()))
        return self.section("channel_mix", "Channel mix", mix,
                            column_formats={"net_amt": "money", "share_pct": "pct", "yoy_pct": "pct",
                                            "txn_count": "int", "margin_pct": "pct", "loyalty_txn_pct": "pct"})

    def last_complete_week(self):
        """Sunday of the last complete retail week on or before the run date."""
        start = week_start(self.run_date)
        if self.run_date.weekday() == 5:  # Saturday closes the week
            return start
        return start - datetime.timedelta(days=7)

    def weekly_section(self):
        week = format_date(self.last_complete_week())
        if self.engine == "impala" and self.option("weekly_from_view", True):
            try:
                rows = self.query_impala(Tables.V_STORE_SALES_WOW, WOW_COLUMNS,
                                         filters=[("week_start_dt", "=", week)],
                                         order_by=["region_cd", "store_id", "channel"], limit=self.spec.max_rows)
                typed = [dict((k, _to_number(v) if k not in ("week_start_dt", "store_id", "store_name", "region_cd",
                                                             "channel") else v) for k, v in r.items()) for r in rows]
                return self._weekly_table(typed, week)
            except (ExternalCommandError, OSError) as exc:
                self.logger.warning("v_store_sales_wow not available through Impala (%s); using Spark", exc)
        return self._weekly_table(self.weekly_rows_spark(week), week)

    def _weekly_table(self, rows, week):
        return table_from_records("week_over_week", "Week starting %s vs previous week" % week, rows,
                                  columns=WOW_COLUMNS,
                                  column_formats={"net_amt": "money", "prev_week_net_amt": "money",
                                                  "wow_growth_pct": "pct", "yoy_growth_pct": "pct",
                                                  "txn_count": "int", "avg_ticket": "money", "margin_pct": "pct",
                                                  "days_in_week": "int"})

    def weekly_rows_spark(self, week):
        from pyspark.sql import functions as F
        start = datetime.datetime.strptime(week, "%Y-%m-%d").date()
        prev = start - datetime.timedelta(days=7)
        frame = self.read_table(Tables.MART_DAILY_STORE_SALES,
                                self.partition_range_filter("sale_dt", prev, start + datetime.timedelta(days=6)))
        frame = frame.withColumn("week_start_dt", F.when(F.col("sale_dt") >= week, F.lit(week))
                                 .otherwise(F.lit(format_date(prev))))
        keys = ["store_id", "store_name", "region_cd", "channel"]
        weekly = frame.groupBy(*(keys + ["week_start_dt"])).agg(
            F.countDistinct("sale_dt").alias("days_in_week"), F.sum("net_amt").alias("net_amt"),
            F.sum("ly_net_amt").alias("ly_net_amt"), F.sum("txn_count").alias("txn_count"),
            F.sum("margin_amt").alias("margin_amt"))
        current = weekly.where(F.col("week_start_dt") == week)
        previous = weekly.where(F.col("week_start_dt") != week).select(
            *(keys + [F.col("net_amt").alias("prev_week_net_amt")]))
        result = (current.join(previous, keys, "left")
                  .withColumn("wow_growth_pct", F.round(F.when(F.col("prev_week_net_amt") > 0,
                                                               (F.col("net_amt") / F.col("prev_week_net_amt") - 1)
                                                               * 100), 2))
                  .withColumn("yoy_growth_pct", F.round(F.when(F.col("ly_net_amt") > 0,
                                                               (F.col("net_amt") / F.col("ly_net_amt") - 1) * 100), 2))
                  .withColumn("avg_ticket", F.round(F.when(F.col("txn_count") > 0,
                                                           F.col("net_amt") / F.col("txn_count")), 2))
                  .withColumn("margin_pct", F.round(F.when(F.col("net_amt") != 0,
                                                           F.col("margin_amt") / F.col("net_amt") * 100), 2))
                  .select(*WOW_COLUMNS).orderBy("region_cd", "store_id", "channel"))
        rows = [r.asDict() for r in result.limit(self.spec.max_rows).collect()]
        for row in rows:
            for column in ("net_amt", "prev_week_net_amt"):
                if row.get(column) is not None:
                    row[column] = float(row[column])
        return rows

    def anomaly_section(self):
        """Stores whose net sales of the run date are unusually low against the trailing window."""
        try:
            from store_analytics.analytics.anomaly_detection import detect_anomalies
        except ImportError:
            self.logger.warning("analytics.anomaly_detection not deployed; anomaly section skipped")
            return None
        from pyspark.sql import functions as F
        daily = (self._history_frame().groupBy("store_id", "store_name", "region_cd", "sale_dt")
                 .agg(F.sum("net_amt").cast("double").alias("net_amt")))
        flagged = detect_anomalies(daily, "net_amt", ["store_id"], "sale_dt",
                                   method=str(self.option("anomaly_method", "zscore")),
                                   threshold=float(self.option("anomaly_threshold", 3.0)),
                                   window=int(self.option("anomaly_window", 28)), direction="low")
        today = (flagged.where((F.col("sale_dt") == self.run_date_str) & F.col("is_anomaly"))
                 .select("region_cd", "store_id", "store_name", "net_amt", "baseline_value",
                         F.round("anomaly_score", 2).alias("anomaly_score"))
                 .orderBy("anomaly_score"))
        return self.section("sales_anomalies", "Unusual sales drops", today,
                            column_formats={"net_amt": "money", "baseline_value": "money",
                                            "anomaly_score": "decimal"},
                            note="Net sales of the business date against the trailing 28 days of the same store.")


if __name__ == "__main__":
    import sys
    sys.exit(DailySalesReportJob.main())
