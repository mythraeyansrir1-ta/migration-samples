import os
import time

from pyspark.sql import DataFrame as DF, SparkSession
import pyspark.sql.functions as F

from sparkprofile.create_spark_instance import generate_spark_instance
from synthmart.data_engineering.utils import write_data_to_db_env, execute_stored_proc_env
from synthmart.iq_pipelines.schema_constants import (
    MART_CHANNEL_PREF_CONSUMER,
    IQ_CHANNEL_CONS_COLS,
    IQ_TABLE_MAP,
    HOME_PATH,
)


# Consumer channel preference -> IQ_ChannelPrefConsumer
# The consumer model has no RM column; IQ shows it on the customer card only.
# Low-confidence predictions are replaced by the customer's most used channel last month.

CONFIDENCE_FLOOR = 0.35
CHANNEL_NAMES = {"MOB": "MOBILE", "WEB": "ONLINE", "ATM": "ATM", "BR": "BRANCH", "CALL": "CONTACT CENTER"}


def fallback_channel(spark: SparkSession, period: str) -> DF:
    # most used channel by session count from the core usage rollup
    usage = spark.sql("""
        SELECT cust_id, channel_cd,
               row_number() OVER (PARTITION BY cust_id ORDER BY session_cnt DESC, txn_cnt DESC) AS rn
        FROM SYNTH_CORE.core_channel_usage_monthly
        WHERE period = '%s'
    """ % period)
    return usage.where("rn = 1").select("cust_id", F.col("channel_cd").alias("fallback_channel"))


def null_and_range_checks(df: DF) -> None:
    n = df.count()
    assert n > 0, "consumer channel pref is empty"
    no_pref = df.where(F.col("pref_channel").isNull()).count()
    bad_prob = df.where((F.col("pref_prob") < 0) | (F.col("pref_prob") > 1)).count()
    print("rows", n, "null pref", no_pref, "bad prob", bad_prob)
    assert bad_prob == 0
    assert no_pref / float(n) < 0.02, "too many customers without a preferred channel"


def pref_vs_usage(df: DF) -> float:
    # how often the model agrees with last month's most used channel
    both = df.where(F.col("fallback_channel").isNotNull())
    total = both.count() or 1
    agree = both.where(F.col("pref_channel") == F.col("fallback_channel")).count()
    rate = agree / float(total)
    print("model agrees with usage for %.1f%% of customers" % (rate * 100))
    return rate


# old mapping before the contact centre was split from branch
# CHANNEL_NAMES = {"MOB": "MOBILE", "WEB": "ONLINE", "ATM": "ATM", "BR": "BRANCH", "CALL": "BRANCH"}


def main(spark: SparkSession, period: str = None):
    environment = os.getenv("SQL_ENVIRONMENT", "dev")
    iq_table, proc = IQ_TABLE_MAP[MART_CHANNEL_PREF_CONSUMER]

    prefs = spark.table(MART_CHANNEL_PREF_CONSUMER)
    period = period or prefs.agg(F.max("period")).first()[0]

    prefs = prefs.where(F.col("period") == period)
    fb = fallback_channel(spark, period)

    df = (
        prefs.join(fb, "cust_id", "left")
        .withColumn("low_conf", F.col("pref_prob") < CONFIDENCE_FLOOR)
        .withColumn("pref_channel", F.when(F.col("low_conf") & F.col("fallback_channel").isNotNull(),
                                           F.col("fallback_channel")).otherwise(F.col("pref_channel")))
        .withColumn("second_channel", F.when(F.col("second_channel") == F.col("pref_channel"), F.lit(None))
                    .otherwise(F.col("second_channel")))
    )
    print("low confidence replaced:", df.where("low_conf").count())
    pref_vs_usage(df)

    # map to the display names the app expects
    mapping = F.create_map(*[x for k, v in CHANNEL_NAMES.items() for x in (F.lit(k), F.lit(v))])
    df = df.withColumn("pref_channel", F.coalesce(mapping[F.col("pref_channel")], F.col("pref_channel")))
    df = df.withColumn("second_channel", F.coalesce(mapping[F.col("second_channel")], F.col("second_channel")))

    null_and_range_checks(df)

    t0 = time.time()
    write_data_to_db_env(df.select(*IQ_CHANNEL_CONS_COLS), iq_table, environment, HOME_PATH)
    execute_stored_proc_env(proc, environment, HOME_PATH, params=[period])
    print("done %.1fs" % (time.time() - t0))


if __name__ == "__main__":
    spark = generate_spark_instance(total_memory=80, total_vcpu=2)
    main(spark)
    spark.stop()
