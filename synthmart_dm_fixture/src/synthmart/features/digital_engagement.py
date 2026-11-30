import os
import time

from pyspark.sql import DataFrame as DF, SparkSession
import pyspark.sql.functions as F
from pyspark.sql.types import IntegerType

from sparkprofile.create_spark_instance import generate_spark_instance
from lakeio.io import write_table_from_schema, invalidate_impala
from synthmart.features import feature_config as cfg
from synthmart.data_engineering.utils import period_from_date


# Creating variables
TABLE_NM = "SYNTH_FEATURES.ftr_digital_engagement"
TABLE_LOCATION = "/warehouse/tablespace/external/hive/synth_features.db/ftr_digital_engagement"
LOGIN_EVENTS = ("login", "app_open", "web_login")
STAGE = "SYNTH_STAGE"


def month_range(period):
    y, m = int(period[:4]), int(period[4:])
    start = "%04d-%02d-01" % (y, m)
    ny, nm = (y + 1, 1) if m == 12 else (y, m + 1)
    return start, "%04d-%02d-01" % (ny, nm)


def login_events(spark: SparkSession, period: str) -> DF:
    start, nxt = month_range(period)
    ev = (
        spark.table("SYNTH_STAGE.stg_channel_events")
        .where((F.col("event_date") >= start) & (F.col("event_date") < nxt))
        .where(F.col("event_type").isin(*LOGIN_EVENTS))
        .where(F.col("channel_cd").isin(*cfg.DIGITAL_CHANNELS))
        .select("cust_id", "channel_cd", "event_ts", F.to_date("event_ts").alias("evt_dt"))
    )
    return ev


def engagement(ev: DF) -> DF:
    agg = ev.groupBy("cust_id").agg(
        F.countDistinct("evt_dt").cast(IntegerType()).alias("login_days"),
        F.count("*").alias("login_cnt"),
        F.sum(F.when(F.col("channel_cd") == "MOB", 1).otherwise(0)).alias("mob_cnt"),
        F.max("evt_dt").alias("last_login_dt"),
    )
    agg = agg.withColumn("mobile_share", (F.col("mob_cnt") / F.col("login_cnt")).cast("float"))
    return agg


def band_expr():
    # bands come from feature_config so marketing can tweak them without a code change
    expr = None
    for lo, hi, name in cfg.ENGAGEMENT_BANDS:
        cond = (F.col("login_days") >= lo) & (F.col("login_days") <= hi)
        expr = F.when(cond, F.lit(name)) if expr is None else expr.when(cond, F.lit(name))
    return expr.otherwise(F.lit("UNK"))


def all_customers(spark: SparkSession) -> DF:
    # customers with no logins still get a NONE row
    return spark.table("SYNTH_CORE.core_customer_dim").where("is_active = 1").select("cust_id")


def band_counts(final: DF) -> dict:
    rows = final.groupBy("engagement_band").count().collect()
    out = {r["engagement_band"]: r["count"] for r in rows}
    print("engagement bands", out)
    return out


def session_depth(spark: SparkSession, period: str) -> DF:
    # events per session for digital channels, not written yet (product asked for it in Q3)
    start, nxt = month_range(period)
    return spark.sql(f"""
        SELECT cust_id, channel_cd,
               count(DISTINCT session_key) AS sessions,
               count(*) / count(DISTINCT session_key) AS events_per_session
        FROM (
            SELECT cust_id, channel_cd,
                   concat(cust_id, '_', date_format(event_ts, 'yyyyMMddHH')) AS session_key
            FROM {STAGE}.stg_channel_events
            WHERE event_date >= '{start}' AND event_date < '{nxt}'
              AND channel_cd IN ('MOB', 'WEB')
        ) s
        GROUP BY cust_id, channel_cd
    """)


def device_mix(ev_all: DF) -> DF:
    # share of events by device type, for the app team
    w_tot = ev_all.groupBy("cust_id").agg(F.count("*").alias("tot"))
    return (
        ev_all.groupBy("cust_id", "device_type").agg(F.count("*").alias("n"))
        .join(w_tot, "cust_id")
        .withColumn("share", F.col("n") / F.col("tot"))
        .groupBy("device_type")
        .agg(F.avg("share").alias("avg_share"), F.countDistinct("cust_id").alias("cust_cnt"))
    )


def days_since_login(final: DF, period: str) -> DF:
    _, nxt = month_range(period)
    return final.withColumn(
        "days_since_login",
        F.when(F.col("last_login_dt").isNull(), F.lit(999))
        .otherwise(F.datediff(F.to_date(F.lit(nxt)), F.col("last_login_dt"))),
    )


def band_shift(spark: SparkSession, final: DF, period: str) -> None:
    # how many customers moved band since last month
    y, m = int(period[:4]), int(period[4:])
    prev = "%04d%02d" % ((y - 1, 12) if m == 1 else (y, m - 1))
    old = spark.table(TABLE_NM).where(F.col("period") == prev).select(
        "cust_id", F.col("engagement_band").alias("prev_band"))
    moves = final.join(old, "cust_id", "left").groupBy("prev_band", "engagement_band").count()
    moves.orderBy("prev_band", "engagement_band").show(30, False)


# def old_band(days):
#     if days == 0: return "NONE"
#     if days < 5: return "LOW"
#     return "HIGH"


def main(spark: SparkSession, run_date: str = None, period: str = None):
    run_date = run_date or cfg.run_date
    period = period or period_from_date(run_date)
    t0 = time.time()

    ev = login_events(spark, period)
    ev.cache()
    print("login events", ev.count(), "partitions", ev.rdd.getNumPartitions())

    eng = engagement(ev)
    final = (
        all_customers(spark)
        .join(eng, "cust_id", "left")
        .withColumn("login_days", F.coalesce(F.col("login_days"), F.lit(0)))
        .withColumn("mobile_share", F.coalesce(F.col("mobile_share"), F.lit(0.0)))
        .withColumn("engagement_band", band_expr())
        .withColumn("period", F.lit(period))
        .select("cust_id", "login_days", "mobile_share", "last_login_dt", "engagement_band", "period")
    )

    band_counts(final)
    if final.where(F.col("engagement_band") == "UNK").count() > 0:
        print("WARNING: login_days outside the configured bands")
    if cfg.DEBUG:
        days_since_login(final, period).describe("days_since_login").show()
        session_depth(spark, period).groupBy("channel_cd").avg("events_per_session").show()
        band_shift(spark, final, period)

    # write straight into the table location then repair, the insertInto path was too slow for this one
    write_table_from_schema(final, TABLE_LOCATION, TABLE_NM, mode="append")
    spark.sql("MSCK REPAIR TABLE " + TABLE_NM)
    invalidate_impala(TABLE_NM)

    ev.unpersist()
    print("digital engagement done in %.1fs" % (time.time() - t0))


def mobile_first(final: DF, share: float = 0.8) -> DF:
    # customers that log in almost only through the app
    return final.where((F.col("login_days") > 0) & (F.col("mobile_share") >= share)).select("cust_id")


def summary_line(final: DF, period: str) -> str:
    s = final.agg(F.avg("login_days").alias("d"), F.avg("mobile_share").alias("m")).first()
    txt = "digital %s avg login days %.2f mobile share %.3f" % (period, s["d"] or 0, s["m"] or 0)
    print(txt)
    return txt


if __name__ == "__main__":
    spark = generate_spark_instance(total_memory=40, total_vcpu=2, app_name="ftr_digital_engagement")
    main(spark)
    spark.stop()
