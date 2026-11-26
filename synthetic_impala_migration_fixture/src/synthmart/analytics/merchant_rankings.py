"""Rank merchants within their category group for the month of the run date."""

from pyspark.sql import Window
from pyspark.sql import functions as F

from synthmart.common import table_names as tn
from synthmart.common.date_utils import first_day_of_month, last_day_of_month, month_key
from synthmart.common.hive_utils import insert_overwrite
from synthmart.common.job_base import run_job

JOB_NAME = "merchant_rankings"
INPUTS = [tn.CORE_FACT_TRANSACTION, tn.CORE_DIM_MERCHANT]
OUTPUTS = [tn.MART_MERCHANT_RANKINGS]

TOP_N = 100


def transform(fact, dim_merchant, run_date, top_n=TOP_N):
    month_txns = fact.filter(F.col("txn_date").between(first_day_of_month(run_date), last_day_of_month(run_date)))
    totals = (month_txns.filter(F.col("txn_type") == "PURCHASE")
              .groupBy("merchant_sk")
              .agg(F.count(F.lit(1)).alias("txn_count"),
                   F.sum("amount_base").cast("decimal(22,2)").alias("amount_base_sum")))
    merchants = dim_merchant.select("merchant_sk", "merchant_name", "category_group")
    w = Window.partitionBy("category_group").orderBy(F.col("amount_base_sum").desc(), F.col("merchant_sk"))
    ranked = (totals.join(merchants, "merchant_sk")
              .withColumn("rank_in_category", F.rank().over(w))
              .filter(F.col("rank_in_category") <= top_n))
    return ranked.withColumn("month_key", F.lit(month_key(run_date)))


def run(spark, run_date, dry_run=False):
    result = transform(spark.table(tn.CORE_FACT_TRANSACTION), spark.table(tn.CORE_DIM_MERCHANT), run_date)
    written = insert_overwrite(spark, result.coalesce(1), tn.MART_MERCHANT_RANKINGS, dry_run=dry_run)
    return None if dry_run else written.count()


if __name__ == "__main__":
    run_job(JOB_NAME, run, __doc__)
