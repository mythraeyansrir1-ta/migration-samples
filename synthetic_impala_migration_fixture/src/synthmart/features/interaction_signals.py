"""Behavioural signals from customer interactions (contacts, complaints, sentiment)."""

from pyspark.sql import Window
from pyspark.sql import functions as F

from synthmart.common import table_names as tn
from synthmart.common.date_utils import lookback
from synthmart.common.hive_utils import insert_overwrite
from synthmart.common.job_base import run_job

JOB_NAME = "feat_interaction_signals"
INPUTS = [tn.CORE_FACT_INTERACTION]
OUTPUTS = [tn.FEAT_INTERACTION_SIGNALS]

MAX_TAGS = 10


def top_channel(events):
    """Most frequent channel per customer; ties broken alphabetically."""
    counts = events.groupBy("customer_sk", "channel").count()
    w = Window.partitionBy("customer_sk").orderBy(F.col("count").desc(), F.col("channel"))
    return (counts.withColumn("rn", F.row_number().over(w))
            .filter("rn = 1").select("customer_sk", F.col("channel").alias("top_channel")))


def transform(events, run_date):
    d30, d90 = lookback(run_date, 29), lookback(run_date, 89)
    window = events.filter(F.col("event_date").between(d90, run_date))
    in30 = F.col("event_date") >= d30
    agg = window.groupBy("customer_sk").agg(
        F.sum(F.when(in30, 1).otherwise(0)).cast("int").alias("interactions_30d"),
        F.sum(F.when(F.col("interaction_type") == "COMPLAINT", 1).otherwise(0)).cast("int")
        .alias("complaints_90d"),
        F.avg(F.when(in30, F.col("sentiment_score"))).alias("avg_sentiment_30d"),
    )
    tags = (window.filter(in30)
            .select("customer_sk", F.explode_outer("tags").alias("tag"))
            .groupBy("customer_sk")
            .agg(F.slice(F.sort_array(F.collect_set("tag")), 1, MAX_TAGS).alias("recent_tags")))
    return (agg.join(top_channel(window.filter(in30)), "customer_sk", "left")
               .join(tags, "customer_sk", "left")
               .withColumn("feature_date", F.lit(run_date)))


def run(spark, run_date, dry_run=False):
    events = spark.table(tn.CORE_FACT_INTERACTION).filter(
        F.col("event_date").between(lookback(run_date, 89), run_date))
    insert_overwrite(spark, transform(events, run_date), tn.FEAT_INTERACTION_SIGNALS, dry_run=dry_run)


if __name__ == "__main__":
    run_job(JOB_NAME, run, __doc__)
