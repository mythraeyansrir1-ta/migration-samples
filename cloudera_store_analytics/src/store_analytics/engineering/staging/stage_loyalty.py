"""
Stage SynthRewards loyalty events: synth_raw.loyalty_events_raw -> synth_stage.stg_loyalty_events.

The loyalty platform publishes Avro (LOYALTY_EVENTS_yyyymmdd.avro, schema
/apps/synthmart/schemas/loyalty_event.avsc).  Events are partitioned by the day they
happened (``event_dt``); expiry batches run just after midnight and store events can be
buffered, so a delivery touches more than one day and the partitions are merged.

Points sign convention in stage (and in fact_loyalty_ledger): EARN > 0, REDEEM < 0,
EXPIRE < 0, ADJUST either way, TIER_CHANGE = 0.  Producers on Avro schema v1 (store kiosks,
retired 2023 but still replayed for corrections) send REDEEM / EXPIRE as positive numbers;
they are negated here and counted (``sign_corrected_events``).
"""
from pyspark.sql import functions as F

from store_analytics.common.constants import CHANNELS, LOYALTY_EVENT_TYPES, LOYALTY_TIERS, ONLINE_DC_STORE_ID
from store_analytics.common.table_registry import Tables
from store_analytics.engineering.dedup_engine import LatestRecordStrategy
from store_analytics.engineering.staging.stage_base import (
    StageJob,
    clean_string,
    map_codes,
    parse_timestamp,
    reject_rule,
)
from store_analytics.engineering.staging.stage_customer_cdc import TIER_MAP
from store_analytics.engineering.staging.stage_pos_transactions import normalize_loyalty_id

DEFAULT_MAX_ABS_POINTS = 100000
EVENT_TYPE_MAP = {"EARNED": "EARN", "ACCRUAL": "EARN", "REDEEMED": "REDEEM", "REDEMPTION": "REDEEM",
                  "EXPIRED": "EXPIRE", "EXPIRY": "EXPIRE", "ADJUSTMENT": "ADJUST", "TIER": "TIER_CHANGE",
                  "TIER_UPGRADE": "TIER_CHANGE", "TIER_DOWNGRADE": "TIER_CHANGE"}
NEGATIVE_EVENT_TYPES = ("REDEEM", "EXPIRE")
CHANNEL_MAP = {"POS": "STORE", "KIOSK": "STORE", "ONLINE": "WEB", "ECOM": "WEB", "MOBILE": "APP"}


def _tiers_sql():
    return ", ".join("'%s'" % t for t in LOYALTY_TIERS)


def cleanse_loyalty_events(df):
    """Trim / map codes, parse the event timestamp, default the channel."""
    store = clean_string("store_id", upper=True)
    channel = map_codes("channel", CHANNEL_MAP)
    default_channel = F.when(store.isNotNull() & (store != ONLINE_DC_STORE_ID), F.lit("STORE")).otherwise(F.lit("WEB"))
    event_ts = parse_timestamp("event_ts")
    return df.select(
        F.lower(clean_string("event_id")).alias("event_id"),
        normalize_loyalty_id("loyalty_id").alias("loyalty_id"),
        map_codes("event_type", EVENT_TYPE_MAP).alias("event_type"),
        F.col("points").cast("bigint").alias("points"),
        event_ts.alias("event_ts"),
        clean_string("txn_id", upper=True).alias("txn_id"),
        store.alias("store_id"),
        F.coalesce(channel, default_channel).alias("channel"),
        clean_string("reason_cd", upper=True).alias("reason_cd"),
        map_codes("tier_before", TIER_MAP).alias("tier_before"),
        map_codes("tier_after", TIER_MAP).alias("tier_after"),
        F.col("ingest_dt"),
        F.date_format(event_ts, "yyyy-MM-dd").alias("event_dt"),
    )


def normalize_points_sign(df):
    """Negate positive REDEEM / EXPIRE points (Avro v1 producers); adds ``sign_corrected``."""
    wrong_sign = F.col("event_type").isin(*NEGATIVE_EVENT_TYPES) & (F.col("points") > 0)
    return (df.withColumn("sign_corrected", F.coalesce(wrong_sign, F.lit(False)))
              .withColumn("points", F.when(wrong_sign, -F.col("points")).otherwise(F.col("points"))))


def loyalty_reject_rules(max_abs_points=DEFAULT_MAX_ABS_POINTS):
    return (
        reject_rule("BAD_EVENT_ID", "event_id IS NULL OR NOT event_id RLIKE '^[0-9a-f]{32}$'"),
        reject_rule("BAD_LOYALTY_ID", "loyalty_id IS NULL OR NOT loyalty_id RLIKE '^L[0-9]{9}$'"),
        reject_rule("BAD_EVENT_TYPE", "event_type IS NULL OR event_type NOT IN (%s)"
                    % ", ".join("'%s'" % t for t in LOYALTY_EVENT_TYPES)),
        reject_rule("BAD_EVENT_TS", "event_ts IS NULL"),
        reject_rule("MISSING_POINTS", "points IS NULL"),
        reject_rule("BAD_POINTS_SIGN", "event_type = 'EARN' AND points < 0"),
        reject_rule("ZERO_POINTS", "event_type <> 'TIER_CHANGE' AND points = 0"),
        reject_rule("BAD_TIER_CHANGE", "event_type = 'TIER_CHANGE' AND (points <> 0 OR tier_before IS NULL "
                                       "OR tier_after IS NULL OR tier_before = tier_after OR tier_before NOT IN "
                                       "({t}) OR tier_after NOT IN ({t}))".format(t=_tiers_sql())),
        reject_rule("POINTS_OUT_OF_RANGE", "abs(points) > %d" % int(max_abs_points),
                    "larger than any legitimate single event; usually a currency/points mix-up"),
        reject_rule("BAD_CHANNEL", "channel NOT IN (%s)" % ", ".join("'%s'" % c for c in CHANNELS)),
    )


class StageLoyaltyEventsJob(StageJob):
    """Stage loyalty points events into synth_stage.stg_loyalty_events."""

    job_name = "stage_loyalty_events"
    pipeline = "customer_360"
    input_tables = (Tables.RAW_LOYALTY_EVENTS, Tables.STG_LOYALTY_EVENTS)
    output_tables = (Tables.STG_LOYALTY_EVENTS,)
    output_paths = ("hdfs:/data/synthmart/reject/loyalty_events",)
    spark_profile = "small"

    feed = "loyalty_events"
    source_table = Tables.RAW_LOYALTY_EVENTS
    target_table = Tables.STG_LOYALTY_EVENTS
    target_partition_col = "event_dt"
    merge_key_cols = ("event_id",)
    check_late_arrivals = True

    @property
    def reject_rules(self):
        return loyalty_reject_rules(int(self.feed_setting("max_abs_points", DEFAULT_MAX_ABS_POINTS)))

    def transform(self, df):
        return normalize_points_sign(cleanse_loyalty_events(df))

    def dedup_strategy(self):
        return LatestRecordStrategy(["event_id"], ["ingest_dt", "event_ts"])

    def profile_cleansed(self, cleansed, metrics):
        corrected = cleansed.filter(F.col("sign_corrected")).count()
        metrics["sign_corrected_events"] = corrected
        if corrected:
            self.logger.warning("%d REDEEM/EXPIRE event(s) arrived with positive points and were negated", corrected)
        return metrics

    def post_validate(self, final_df, metrics):
        by_type = final_df.groupBy("event_type").agg(F.count(F.lit(1)).alias("events"),
                                                      F.sum("points").alias("points")).collect()
        for row in by_type:
            metrics["events.%s" % row["event_type"]] = int(row["events"])
            metrics["points.%s" % row["event_type"]] = int(row["points"] or 0)
        metrics["members_with_events"] = final_df.select("loyalty_id").distinct().count()
        earned = metrics.get("points.EARN", 0)
        redeemed = -metrics.get("points.REDEEM", 0)
        metrics["redeem_to_earn_ratio"] = round(float(redeemed) / earned, 4) if earned else 0.0
        return metrics


if __name__ == "__main__":  # pragma: no cover
    import sys
    sys.exit(StageLoyaltyEventsJob.main())
