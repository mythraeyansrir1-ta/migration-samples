"""Rolling transaction velocity features per customer.

Reads synth_core.fact_transaction for a 30-day window ending on the run date
and writes one row per customer into synth_features.feat_txn_velocity.
"""

from pyspark.sql import Window
from pyspark.sql import functions as F

from synthmart.common import table_names as tn
from synthmart.common.date_utils import lookback
from synthmart.common.hive_utils import insert_overwrite
from synthmart.common.job_base import run_job

JOB_NAME = "feat_txn_velocity"
INPUTS = [tn.CORE_FACT_TRANSACTION]
OUTPUTS = [tn.FEAT_TXN_VELOCITY]

WINDOWS = (1, 7, 30)


def window_start(run_date, days):
    """First txn_date (inclusive) of an N-day window ending on run_date."""
    return lookback(run_date, days - 1)


def daily_rollups(txns):
    """Per customer/day totals with rangeBetween rolling sums (used for backfills)."""
    daily = (txns.groupBy("customer_sk", "txn_date")
             .agg(F.count("*").alias("cnt"), F.sum("amount_base").alias("amt")))
    daily = daily.withColumn("day_idx", F.datediff(F.to_date("txn_date"), F.lit("1970-01-01")))
    w7 = Window.partitionBy("customer_sk").orderBy("day_idx").rangeBetween(-6, 0)
    w30 = Window.partitionBy("customer_sk").orderBy("day_idx").rangeBetween(-29, 0)
    return (daily.withColumn("cnt_7d", F.sum("cnt").over(w7))
                 .withColumn("cnt_30d", F.sum("cnt").over(w30))
                 .withColumn("amt_30d", F.sum("amt").over(w30)))


def transform(txns, run_date):
    d1, d7, d30 = [window_start(run_date, n) for n in WINDOWS]
    recent = (txns.filter((F.col("txn_date") >= d30) & (F.col("txn_date") <= run_date))
              .filter(F.col("status") == "POSTED")
              .filter(~F.col("is_reversal")))
    in7 = F.col("txn_date") >= d7
    agg = recent.groupBy("customer_sk").agg(
        F.sum(F.when(F.col("txn_date") >= d1, 1).otherwise(0)).cast("int").alias("txn_count_1d"),
        F.sum(F.when(in7, 1).otherwise(0)).cast("int").alias("txn_count_7d"),
        F.count("*").cast("int").alias("txn_count_30d"),
        F.sum(F.when(in7, F.col("amount_base")).otherwise(0)).cast("decimal(18,2)").alias("amount_sum_7d"),
        F.sum("amount_base").cast("decimal(18,2)").alias("amount_sum_30d"),
        F.countDistinct("merchant_sk").cast("int").alias("distinct_merchants_30d"),
        F.max("amount_base").cast("decimal(18,2)").alias("max_txn_amount_30d"),
    )
    return agg.withColumn("feature_date", F.lit(run_date))


def run(spark, run_date, dry_run=False):
    txns = spark.table(tn.CORE_FACT_TRANSACTION).filter(
        F.col("txn_date").between(window_start(run_date, 30), run_date))
    out = transform(txns, run_date).cache()
    insert_overwrite(spark, out, tn.FEAT_TXN_VELOCITY, dry_run=dry_run)
    rows = out.count()
    out.unpersist()
    return rows


if __name__ == "__main__":
    run_job(JOB_NAME, run, __doc__)
