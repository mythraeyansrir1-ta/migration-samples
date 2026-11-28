"""
Multi-touch attribution of online orders to traffic sources -- daily export for e-commerce
marketing.

For the WEB / APP orders of the run date (synth_stage.stg_ecom_orders, cancelled orders
excluded) the converting session is found in synth_core.fact_web_sessions (purchase_flag with
the order id); the touchpoints are all non-bot sessions of the same user key (loyalty_id when
logged in, else anonymous_id) that started in the ``lookback_days`` before the converting
session, the converting session included.  Each touchpoint's ``traffic_source`` receives a
share of the order under five models:

* ``last_touch`` / ``first_touch``: everything to the last / first session;
* ``linear``: 1/n per session;
* ``time_decay``: 2^(-days before conversion / half life), normalised per order;
* ``position_40_20_40``: 1 touch -> 1; 2 -> 0.5 each; else 0.4 first, 0.4 last, 0.2 split
  over the middle sessions (default model since RDE-2129).

Exports under ``/data/synthmart/exports/attribution/<yyyymmdd>/``: ``by_source/`` (model x
channel x traffic_source: attributed orders and revenue, share), ``paths/`` (top conversion
paths) and ``summary.json`` (coverage, path lengths, credit check).

Cross-device stitching only exists for logged-in users, anonymous paths are single-device
and therefore shorter (first-touch numbers are biased towards the last device).
"""
import collections
import datetime
import json
import logging

from pyspark.sql import functions as F
from pyspark.sql import Window

from store_analytics.common.date_utils import format_date
from store_analytics.common.exceptions import ConfigError, DataQualityError
from store_analytics.common.job_base import SparkJob
from store_analytics.common.table_registry import Tables

LOGGER = logging.getLogger(__name__)

EXPORT_NAME = "attribution"
MODELS = ("last_touch", "first_touch", "linear", "time_decay", "position_40_20_40")
DEFAULT_MODEL = "position_40_20_40"
DEFAULT_LOOKBACK_DAYS = 30
DEFAULT_HALF_LIFE_DAYS = 7.0
DEFAULT_TOP_PATHS = 50
ONLINE_CHANNELS = ("WEB", "APP")
UNKNOWN_SOURCE = "UNKNOWN"
#: every model must hand out exactly one order's worth of credit
CREDIT_TOLERANCE = 1e-6


def online_orders(orders_df):
    """Non-cancelled WEB / APP orders with their value as double."""
    return (orders_df
            .where(F.col("channel").isin(*ONLINE_CHANNELS))
            .where(F.upper(F.coalesce(F.col("order_status"), F.lit(""))) != "CANCELLED")
            .select("order_id", "order_ts", "channel", "loyalty_id",
                    F.col("payment_amt").cast("double").alias("order_value")))


def prepare_sessions(sessions_df):
    """Non-bot sessions with ``user_key`` = loyalty_id, else anonymous_id."""
    return (sessions_df
            .where(~F.coalesce(F.col("is_bot"), F.lit(False)))
            .withColumn("user_key", F.coalesce(F.col("loyalty_id"), F.col("anonymous_id")))
            .where(F.col("user_key").isNotNull())
            .select("session_id", "user_key", "session_start_ts", "device_type", "purchase_flag", "order_id",
                    F.coalesce(F.upper(F.col("traffic_source")), F.lit(UNKNOWN_SOURCE)).alias("traffic_source")))


def converting_sessions(sessions, orders):
    """One converting session per order (the earliest one carrying the order id)."""
    candidates = (sessions.where(F.coalesce(F.col("purchase_flag"), F.lit(False)) & F.col("order_id").isNotNull())
                  .join(orders.drop("loyalty_id"), "order_id"))
    first = Window.partitionBy("order_id").orderBy("session_start_ts", "session_id")
    return (candidates
            .withColumn("_rn", F.row_number().over(first))
            .where(F.col("_rn") == 1)
            .select("order_id", "channel", "order_value", "user_key", F.col("session_start_ts").alias("conv_ts")))


def build_paths(converting, sessions, lookback_days=DEFAULT_LOOKBACK_DAYS):
    """Touchpoints of each order with position ``pos`` (1 = first), length ``n`` and ``days_before``."""
    touches = (converting.alias("c")
               .join(sessions.alias("s"),
                     (F.col("s.user_key") == F.col("c.user_key"))
                     & (F.col("s.session_start_ts") <= F.col("c.conv_ts"))
                     & (F.col("s.session_start_ts") >= F.expr("c.conv_ts - INTERVAL %d DAYS" % int(lookback_days))))
               .select("c.order_id", "c.channel", "c.order_value", "c.conv_ts", "s.session_id",
                       "s.session_start_ts", "s.traffic_source", "s.device_type"))
    ordered = Window.partitionBy("order_id").orderBy("session_start_ts", "session_id")
    whole = Window.partitionBy("order_id")
    seconds = F.unix_timestamp("conv_ts") - F.unix_timestamp("session_start_ts")
    return (touches
            .withColumn("pos", F.row_number().over(ordered))
            .withColumn("n", F.count(F.lit(1)).over(whole))
            .withColumn("days_before", seconds / 86400.0))


def assign_credit(paths, half_life_days=DEFAULT_HALF_LIFE_DAYS):
    """Add one credit column per model to the touchpoint rows (credits sum to 1 per order)."""
    if float(half_life_days) <= 0:
        raise ValueError("half_life_days must be positive")
    whole = Window.partitionBy("order_id")
    decay = F.pow(F.lit(2.0), -F.col("days_before") / F.lit(float(half_life_days)))
    return (paths
            .withColumn("last_touch", (F.col("pos") == F.col("n")).cast("double"))
            .withColumn("first_touch", (F.col("pos") == 1).cast("double"))
            .withColumn("linear", F.lit(1.0) / F.col("n"))
            .withColumn("_decay_raw", decay)
            .withColumn("time_decay", F.col("_decay_raw") / F.sum("_decay_raw").over(whole))
            .withColumn("position_40_20_40",
                        F.when(F.col("n") == 1, F.lit(1.0))
                         .when(F.col("n") == 2, F.lit(0.5))
                         .when((F.col("pos") == 1) | (F.col("pos") == F.col("n")), F.lit(0.4))
                         .otherwise(F.lit(0.2) / (F.col("n") - 2)))
            .drop("_decay_raw"))


def credit_check(credited):
    """Largest deviation from 1.0 of the per-order credit sum, per model."""
    per_order = credited.groupBy("order_id").agg(*[F.sum(m).alias(m) for m in MODELS])
    row = per_order.agg(*[F.max(F.abs(F.col(m) - 1.0)).alias(m) for m in MODELS]).collect()[0]
    return dict((m, float(row[m] or 0.0)) for m in MODELS)


def attribution_by_source(credited):
    """Long format: model x channel x traffic_source with attributed orders, revenue and share."""
    stacked = None
    for model in MODELS:
        frame = (credited.groupBy("channel", "traffic_source")
                 .agg(F.sum(F.col(model)).alias("attributed_orders"),
                      F.sum(F.col(model) * F.col("order_value")).alias("attributed_revenue"))
                 .withColumn("model", F.lit(model)))
        stacked = frame if stacked is None else stacked.unionByName(frame)
    by_model_channel = Window.partitionBy("model", "channel")
    return (stacked
            .withColumn("revenue_share_pct",
                        F.round(F.col("attributed_revenue") / F.sum("attributed_revenue").over(by_model_channel)
                                * 100.0, 4))
            .withColumn("attributed_orders", F.round(F.col("attributed_orders"), 4))
            .withColumn("attributed_revenue", F.round(F.col("attributed_revenue"), 2))
            .withColumn("is_default_model", F.col("model") == DEFAULT_MODEL)
            .select("model", "channel", "traffic_source", "attributed_orders", "attributed_revenue",
                    "revenue_share_pct", "is_default_model"))


def model_comparison(by_source, baseline_model="last_touch"):
    """Revenue share per source of every model next to the baseline model (credit each model moves).

    ``revenue_vs_baseline_pct`` is the notebook's "position_vs_last_pct": how much more (or less)
    revenue a source gets than under last touch.
    """
    base = (by_source.where(F.col("model") == baseline_model)
            .select("channel", "traffic_source", F.col("revenue_share_pct").alias("baseline_share_pct"),
                    F.col("attributed_revenue").alias("baseline_revenue")))
    others = by_source.where(F.col("model") != baseline_model)
    return (others.join(base, ["channel", "traffic_source"], "left")
            .withColumn("share_delta_pp",
                        F.round(F.col("revenue_share_pct") - F.coalesce(F.col("baseline_share_pct"), F.lit(0.0)), 4))
            .withColumn("revenue_vs_baseline_pct",
                        F.when(F.col("baseline_revenue") > 0,
                               F.round((F.col("attributed_revenue") / F.col("baseline_revenue") - 1.0) * 100.0, 2)))
            .select("model", "channel", "traffic_source", "revenue_share_pct", "baseline_share_pct", "share_delta_pp",
                    "revenue_vs_baseline_pct")
            .orderBy("model", "channel", "traffic_source"))


def device_mix(paths):
    """Share of attributed orders whose path spans more than one device type."""
    per_order = paths.groupBy("order_id").agg(F.countDistinct("device_type").alias("devices"))
    row = per_order.agg(F.count(F.lit(1)).alias("orders"),
                        F.sum(F.when(F.col("devices") > 1, 1).otherwise(0)).alias("multi")).collect()[0]
    orders = int(row["orders"] or 0)
    return {"orders": orders, "multi_device_orders": int(row["multi"] or 0),
            "multi_device_pct": round(100.0 * int(row["multi"] or 0) / orders, 2) if orders else 0.0}


def top_paths(paths, limit=DEFAULT_TOP_PATHS):
    """Most frequent source sequences (``EMAIL > SEARCH > DIRECT``), with orders and revenue."""
    ordered = Window.partitionBy("order_id").orderBy("pos")
    sequences = (paths
                 .withColumn("_seq", F.collect_list("traffic_source").over(
                     ordered.rowsBetween(Window.unboundedPreceding, Window.unboundedFollowing)))
                 .where(F.col("pos") == 1)
                 .select("order_id", "order_value", "n", F.concat_ws(" > ", F.col("_seq")).alias("path")))
    return (sequences.groupBy("path")
            .agg(F.count(F.lit(1)).alias("orders"), F.round(F.sum("order_value"), 2).alias("revenue"),
                 F.max("n").alias("touches"))
            .orderBy(F.col("orders").desc(), F.col("path"))
            .limit(int(limit)))


def path_length_band(n_col="n"):
    n = F.col(n_col)
    return (F.when(n >= 11, F.lit("11+")).when(n >= 6, F.lit("6-10")).when(n >= 4, F.lit("4-5"))
             .otherwise(n.cast("string")))


class AttributionModelJob(SparkJob):
    """Attribute yesterday's online orders to traffic sources under five attribution models."""

    job_name = "analysis_attribution"
    pipeline = "web_analytics"
    input_tables = (Tables.FACT_WEB_SESSIONS, Tables.STG_ECOM_ORDERS)
    output_tables = ()
    output_paths = ("hdfs:/data/synthmart/exports/attribution",)
    spark_profile = "medium"

    def settings(self):
        lookback = int(self.param("lookback_days", self.config.get("attribution.lookback_days",
                                                                    DEFAULT_LOOKBACK_DAYS)))
        half_life = float(self.param("half_life_days", self.config.get("attribution.half_life_days",
                                                                        DEFAULT_HALF_LIFE_DAYS)))
        if not 1 <= lookback <= 90:
            raise ConfigError("lookback_days must be within 1..90, got %d" % lookback, key="lookback_days")
        if half_life <= 0:
            raise ConfigError("half_life_days must be positive", key="half_life_days")
        return {"lookback_days": lookback, "half_life_days": half_life,
                "top_paths": int(self.param("top_paths", DEFAULT_TOP_PATHS)),
                "min_coverage_pct": float(self.param("min_coverage_pct", 90.0))}

    def load_inputs(self, settings):
        orders = online_orders(self.read_table(Tables.STG_ECOM_ORDERS, self.partition_filter("order_dt")))
        # sessions of the lookback window plus the run date; carry-over sessions that started
        # before midnight and converted after it are in the previous session_dt
        start = self.run_date - datetime.timedelta(days=settings["lookback_days"])
        sessions = prepare_sessions(self.read_table(
            Tables.FACT_WEB_SESSIONS, self.partition_range_filter("session_dt", start, self.run_date),
            columns=["session_id", "anonymous_id", "loyalty_id", "session_start_ts", "traffic_source", "device_type",
                     "purchase_flag", "order_id", "is_bot", "session_dt"]))
        return orders, sessions

    def execute(self):
        settings = self.settings()
        orders, sessions = self.load_inputs(settings)
        orders = self.persist(orders)
        order_stats = orders.agg(F.count(F.lit(1)).alias("orders"),
                                 F.sum("order_value").alias("revenue")).collect()[0]
        if not order_stats["orders"]:
            return self.skip("no online orders on %s" % self.run_date_str, orders=0)

        sessions = self.persist(sessions)
        converting = converting_sessions(sessions, orders)
        credited = self.persist(assign_credit(build_paths(converting, sessions, settings["lookback_days"]),
                                              settings["half_life_days"]))
        attributed = credited.agg(F.countDistinct("order_id").alias("orders"),
                                  F.avg(F.when(F.col("pos") == 1, F.col("n"))).alias("mean_path_len")).collect()[0]
        coverage_pct = round(100.0 * int(attributed["orders"] or 0) / int(order_stats["orders"]), 2)
        deviations = credit_check(credited)
        bad = dict((m, d) for m, d in deviations.items() if d > CREDIT_TOLERANCE)
        if bad:
            raise DataQualityError("attribution credit does not sum to 1 per order: %s" % bad,
                                   rule_id="ATTRIBUTION_CREDIT")
        if coverage_pct < settings["min_coverage_pct"]:
            self.logger.warning("Only %.2f%% of online orders have a converting session (in-app 'buy again' "
                                "orders do not start a session; a lower share points at a sessionization gap)",
                                coverage_pct)

        bands = dict((row["band"], row["count"]) for row in
                     credited.where(F.col("pos") == 1).groupBy(path_length_band().alias("band")).count().collect())
        by_source = self.persist(attribution_by_source(credited))
        devices = device_mix(credited)
        self.write_export(by_source, "by_source")
        self.write_export(model_comparison(by_source), "model_comparison")
        self.write_export(top_paths(credited, settings["top_paths"]), "paths")
        summary = collections.OrderedDict([
            ("order_dt", format_date(self.run_date)),
            ("orders", int(order_stats["orders"])),
            ("revenue", round(float(order_stats["revenue"] or 0.0), 2)),
            ("orders_attributed", int(attributed["orders"] or 0)),
            ("coverage_pct", coverage_pct),
            ("mean_path_len", round(float(attributed["mean_path_len"] or 0.0), 3)),
            ("path_length_bands", bands),
            ("multi_device_pct", devices["multi_device_pct"]),
            ("lookback_days", settings["lookback_days"]),
            ("half_life_days", settings["half_life_days"]),
            ("default_model", DEFAULT_MODEL),
            ("max_credit_deviation", max(deviations.values()) if deviations else 0.0),
        ])
        self.write_summary(summary)
        metrics = collections.OrderedDict((k, v) for k, v in summary.items() if not isinstance(v, dict))
        return metrics

    # ---------------------------------------------------------------------------------- exports
    def export_dir(self):
        return self.paths.export_dir(EXPORT_NAME, self.run_date)

    def write_export(self, df, name):
        path = "%s/%s" % (self.export_dir(), name)
        if self.dry_run:
            self.logger.info("[dry-run] not writing %s", path)
            return path
        df.coalesce(1).write.mode("overwrite").option("header", "true").csv(self.paths.qualify(path))
        return path

    def write_summary(self, summary):
        from store_analytics.common.hdfs_utils import HdfsClient
        path = "%s/summary.json" % self.export_dir()
        HdfsClient(self.config, dry_run=self.dry_run).write_text(path, json.dumps(summary, indent=2, sort_keys=True))
        return path


if __name__ == "__main__":
    import sys
    sys.exit(AttributionModelJob.main())
