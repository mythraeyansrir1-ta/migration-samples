import os, sys, time
import datetime

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import Window
import pyspark.sql.functions as F
from pyspark.sql.types import IntegerType

from sparkprofile import generate_spark_instance
from lakeio.io import write_hive_table_from_schema, write_table_from_schema, invalidate_impala
from synthmart.channel_model_consumer import config
from synthmart.channel_model_consumer.constants import *
from synthmart.channel_model_consumer.lookups import SESSION_EVENTS
from synthmart.channel_model_consumer.channel_mapping import event_channel_col, txn_channel_col
from synthmart.channel_model_consumer.utils import parquet_path, zero_fill, next_period
from synthmart.channel_model_consumer import data_checks


# consumer channel features: sessions by digital channel from the event stream,
# atm / branch txn counts from the monthly channel usage, totals from core_txn_monthly

COUNT_COLS = ["mobile_sessions", "web_sessions", "atm_txn_cnt", "branch_txn_cnt", "call_cnt"]
OUT_COLS = ["cust_id"] + COUNT_COLS + ["pref_channel", "period"]

# source tables
EVENTS_TBL = "SYNTH_STAGE.stg_channel_events"
USAGE_TBL = "SYNTH_CORE.core_channel_usage_monthly"
TXN_TBL = "SYNTH_CORE.core_txn_monthly"
CUST_TBL = "SYNTH_CORE.core_customer_dim"

# event dates in the stage table are strings (yyyy-mm-dd), compare as strings
# EVENT_DATE_FMT = "yyyyMMdd"   # before the 2024 stage reload


def month_window(period):
    y, m = int(period[:4]), int(period[4:])
    start = datetime.date(y, m, 1)
    nxt = datetime.date(y + (m == 12), 1 if m == 12 else m + 1, 1)
    return start.isoformat(), nxt.isoformat()


def consumer_customers(spark, period):
    cust = spark.table(CUST_TBL)
    return (
        cust.where(F.col("segment_cd").isin(*CONS_SEGMENTS) & (F.col("is_active") == 1))
        .select("cust_id", "age_yrs")
    )


def event_sessions(spark, period):
    start, nxt = month_window(period)
    ev = (
        spark.table(EVENTS_TBL)
        .where((F.col("event_date") >= start) & (F.col("event_date") < nxt))
        .withColumn("ch", event_channel_col())
        .where(F.col("ch").isin(MOB, WEB, CALL))
    )
    sess = ev.where(F.col("event_type").isin(*SESSION_EVENTS))
    out = (
        sess.groupBy("cust_id")
        .agg(
            F.sum(F.when(F.col("ch") == MOB, 1).otherwise(0)).alias("mobile_sessions"),
            F.sum(F.when(F.col("ch") == WEB, 1).otherwise(0)).alias("web_sessions"),
            F.sum(F.when(F.col("ch") == CALL, 1).otherwise(0)).alias("call_cnt"),
        )
    )
    days = ev.groupBy("cust_id").agg(F.countDistinct("event_date").alias("event_days"))
    return out.join(days, "cust_id", "full_outer")


def txn_channels(spark, period):
    usage = (
        spark.table(USAGE_TBL)
        .where(F.col("period") == period)
        .withColumn("ch", txn_channel_col())
    )
    return (
        usage.groupBy("cust_id")
        .agg(
            F.sum(F.when(F.col("ch") == ATM, F.col("txn_cnt")).otherwise(0)).cast("int").alias("atm_txn_cnt"),
            F.sum(F.when(F.col("ch") == BR, F.col("txn_cnt")).otherwise(0)).cast("int").alias("branch_txn_cnt"),
        )
    )


def pick_pref(df):
    # observed preferred channel = channel with the most activity, ties broken by the CHANNELS order
    arr = F.array(*[
        F.struct(F.col(SESSION_COL[ch]).alias("v"), F.lit(-i).alias("o"), F.lit(ch).alias("ch"))
        for i, ch in enumerate(CHANNELS)
    ])
    top = F.array_max(arr)
    total = sum(F.col(c) for c in COUNT_COLS)
    return df.withColumn("pref_channel", F.when(total < MIN_EVENTS, F.lit(UNK)).otherwise(top["ch"]))


def build(spark, period):
    cust = consumer_customers(spark, period)
    ev = event_sessions(spark, period)
    tx = txn_channels(spark, period)

    df = cust.join(ev, "cust_id", "left").join(tx, "cust_id", "left")
    df = zero_fill(df, COUNT_COLS + ["event_days"])
    for c in COUNT_COLS:
        df = df.withColumn(c, F.col(c).cast(IntegerType()))
    df = pick_pref(df).withColumn("period", F.lit(period))
    return df


def model_frame(spark, period):
    """Feature table + monthly txn totals + shares: what train and score feed the models."""
    ftr = spark.table(config.ftr_table).where(F.col("period") == period)
    txm = (
        spark.table(TXN_TBL)
        .where(F.col("period") == period)
        .groupBy("cust_id")
        .agg(
            F.sum("txn_cnt").alias("txn_cnt"),
            F.sum("txn_amt").cast("double").alias("txn_amt"),
            F.sum("debit_cnt").alias("debit_cnt"),
            F.sum("credit_cnt").alias("credit_cnt"),
            F.countDistinct("channel_cd").alias("active_channels"),
        )
    )
    ev_days = event_sessions(spark, period).select("cust_id", "event_days")
    df = ftr.join(txm, "cust_id", "left").join(ev_days, "cust_id", "left")
    df = zero_fill(df, ["txn_cnt", "txn_amt", "debit_cnt", "credit_cnt", "active_channels", "event_days"])
    total = sum(F.col(c) for c in COUNT_COLS)
    for ch, c in SESSION_COL.items():
        df = df.withColumn(SHARE_COL[ch], F.when(total > 0, F.col(c) / total).otherwise(F.lit(0.0)))
    return df


def pref_shift(spark, final, period):
    # compare this month's observed preference with last month's, via SQL on a temp view
    final.createOrReplaceTempView("v_cons_ftr_now")
    y, m = int(period[:4]), int(period[4:])
    prev = "%04d%02d" % ((y - 1, 12) if m == 1 else (y, m - 1))
    return spark.sql(f"""
        SELECT p.pref_channel AS prev_pref, n.pref_channel AS cur_pref, count(*) AS cust_cnt
        FROM v_cons_ftr_now n
        JOIN SYNTH_FEATURES.ftr_channel_consumer p
          ON n.cust_id = p.cust_id AND p.period = '{prev}'
        GROUP BY p.pref_channel, n.pref_channel
        ORDER BY cust_cnt DESC
    """)


def age_profile(final):
    band = (
        F.when(F.col("age_yrs") < 30, "LT30")
        .when(F.col("age_yrs") < 45, "30_44")
        .when(F.col("age_yrs") < 65, "45_64")
        .otherwise("65_PLUS")
    )
    w = Window.partitionBy("age_band")
    return (
        final.withColumn("age_band", band)
        .groupBy("age_band", "pref_channel").count()
        .withColumn("share", F.round(F.col("count") / F.sum("count").over(w), 3))
        .orderBy("age_band", F.desc("share"))
    )


def hour_profile(spark, period):
    # share of digital sessions by part of day, for the marketing send-time test
    start, nxt = month_window(period)
    ev = (
        spark.table(EVENTS_TBL)
        .where((F.col("event_date") >= start) & (F.col("event_date") < nxt))
        .where(F.col("event_type").isin(*SESSION_EVENTS))
    )
    part = (
        F.when(F.hour("event_ts") < 6, "NIGHT")
        .when(F.hour("event_ts") < 12, "MORNING")
        .when(F.hour("event_ts") < 18, "AFTERNOON")
        .otherwise("EVENING")
    )
    return ev.groupBy(part.alias("day_part"), event_channel_col().alias("ch")).count().orderBy("day_part", "ch")


def device_profile(spark, period):
    start, nxt = month_window(period)
    ev = (
        spark.table(EVENTS_TBL)
        .where((F.col("event_date") >= start) & (F.col("event_date") < nxt))
        .withColumn("ch", event_channel_col())
    )
    return ev.groupBy("ch", F.lower("device_type").alias("device")).agg(F.countDistinct("cust_id").alias("custs"))


def reconcile_usage(spark, final, period):
    """Feature totals vs the core usage rollup, so a broken mapping shows up before the model does."""
    core = (
        spark.table(USAGE_TBL)
        .where(F.col("period") == period)
        .agg(F.sum("txn_cnt").alias("core_txn"), F.sum("session_cnt").alias("core_sess"))
        .first()
    )
    mine = final.agg(
        (F.sum("atm_txn_cnt") + F.sum("branch_txn_cnt")).alias("ftr_txn"),
        (F.sum("mobile_sessions") + F.sum("web_sessions") + F.sum("call_cnt")).alias("ftr_sess"),
    ).first()
    res = {
        "core_txn": core["core_txn"], "ftr_txn": mine["ftr_txn"],
        "core_sess": core["core_sess"], "ftr_sess": mine["ftr_sess"],
    }
    print("usage reconcile", res)
    if core["core_txn"] and mine["ftr_txn"] and mine["ftr_txn"] > core["core_txn"]:
        print("WARNING: features count more atm/branch txns than the core rollup")
    return res


def inactive_share(final):
    total = sum(F.col(c) for c in COUNT_COLS)
    row = final.agg(F.avg((total == 0).cast("double")).alias("zero"),
                    F.avg((total < MIN_EVENTS).cast("double")).alias("thin")).first()
    print("no activity %.3f, thin (< %s events) %.3f" % (row["zero"], MIN_EVENTS, row["thin"]))
    return row


def debug_extras(spark, final, period):
    small = final.sample(False, 0.05, seed=7).persist()
    print("debug sample", small.count())
    age_profile(small).show(40, False)
    pref_shift(spark, final, period).show(30, False)
    hour_profile(spark, period).show(40, False)
    device_profile(spark, period).show(40, False)
    small.unpersist()


def write(spark, final, run_date, period):
    out = final.select(*OUT_COLS)
    write_hive_table_from_schema(spark, out, config.ftr_table, mode="overwrite")
    path = parquet_path(run_date, period)
    write_table_from_schema(out, path, config.ftr_table, mode="overwrite")
    invalidate_impala(config.ftr_table)
    return path


# for p in ["202503", "202504", "202505"]:
#     main(spark, period=p)


def main(spark, run_date=None, period=None):
    run_date = run_date or config.run_date
    period = period or config.period
    t0 = time.time()

    final = build(spark, period).cache()
    n = final.count()
    print("consumer features", period, n)

    data_checks.run_checks(final, spark, period)
    final.groupBy("pref_channel").count().orderBy(F.desc("count")).show()
    reconcile_usage(spark, final, period)
    inactive_share(final)
    if config.debug:
        debug_extras(spark, final, period)

    path = write(spark, final, run_date, period)
    final.unpersist()
    print("wrote", path, "in %.1fs" % (time.time() - t0))
    return path


if __name__ == "__main__":
    spark = generate_spark_instance(total_memory=config.memory, total_vcpu=config.vcpu, app_name="channel_cons_features")
    main(spark, *sys.argv[1:3])
    spark.stop()
