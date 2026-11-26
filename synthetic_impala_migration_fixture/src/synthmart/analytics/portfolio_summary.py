"""Portfolio exposure by product family and risk score band (daily)."""

from pyspark.sql import Window
from pyspark.sql import functions as F

from synthmart.common import table_names as tn
from synthmart.common.hive_utils import insert_overwrite
from synthmart.common.job_base import run_job

JOB_NAME = "portfolio_summary"
INPUTS = [tn.CORE_SNAP_ACCOUNT_DAILY, tn.CORE_DIM_PRODUCT, tn.FEAT_MODEL_SCORES]
OUTPUTS = [tn.MART_RISK_PORTFOLIO_SUMMARY]

UNSCORED_BAND = "U"


def latest_band(scores, run_date, model_name="risk_pd"):
    w = Window.partitionBy("customer_sk").orderBy(F.col("score_date").desc())
    return (scores.filter((F.col("model_name") == model_name) & (F.col("score_date") <= run_date))
            .withColumn("_rn", F.row_number().over(w)).filter("_rn = 1")
            .select("customer_sk", "score_band"))


def transform(snapshot, dim_product, scores, run_date):
    snap = snapshot.filter((F.col("snapshot_date") == run_date) & (F.col("status") != "CLOSED"))
    joined = (snap.join(F.broadcast(dim_product.select("product_sk", "product_family")), "product_sk", "left")
              .join(latest_band(scores, run_date), "customer_sk", "left")
              .fillna({"score_band": UNSCORED_BAND, "product_family": "UNKNOWN"}))
    return (joined.groupBy("product_family", "score_band")
            .agg(F.count(F.lit(1)).alias("account_count"),
                 F.sum("balance").cast("decimal(22,2)").alias("exposure"),
                 F.avg("utilization").alias("avg_utilization"),
                 F.sum(F.when(F.col("days_past_due") >= 30, 1).otherwise(0)).cast("bigint").alias("dpd30_plus_count"))
            .withColumn("snapshot_date", F.lit(run_date)))


def run(spark, run_date, dry_run=False):
    result = transform(spark.table(tn.CORE_SNAP_ACCOUNT_DAILY), spark.table(tn.CORE_DIM_PRODUCT),
                       spark.table(tn.FEAT_MODEL_SCORES), run_date)
    written = insert_overwrite(spark, result.coalesce(1), tn.MART_RISK_PORTFOLIO_SUMMARY, dry_run=dry_run)
    return None if dry_run else written.count()


if __name__ == "__main__":
    run_job(JOB_NAME, run, __doc__)
