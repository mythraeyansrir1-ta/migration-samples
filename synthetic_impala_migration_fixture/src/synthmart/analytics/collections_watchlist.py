"""Daily collections watchlist of delinquent accounts with a priority label."""

from pyspark.sql import functions as F
from pyspark.sql.types import StringType

from synthmart.common import table_names as tn
from synthmart.common.hive_utils import insert_overwrite
from synthmart.common.job_base import run_job

JOB_NAME = "collections_watchlist"
INPUTS = [tn.CORE_SNAP_ACCOUNT_DAILY, tn.FEAT_MODEL_SCORES]
OUTPUTS = [tn.MART_COLLECTIONS_WATCHLIST]

HIGH_BALANCE = 5000.0


def priority_for(days_past_due, risk_score, balance):
    """HIGH / MEDIUM / LOW collections priority."""
    dpd = days_past_due or 0
    score = risk_score if risk_score is not None else 0.5
    bal = float(balance or 0)
    if dpd >= 60 or (dpd >= 30 and score >= 0.45):
        return "HIGH"
    if dpd >= 30 or (score >= 0.25 and bal >= HIGH_BALANCE):
        return "MEDIUM"
    return "LOW"


priority_udf = F.udf(priority_for, StringType())


def transform(snapshot, scores, run_date):
    delinquent = (snapshot.filter((F.col("snapshot_date") == run_date) & (F.col("days_past_due") > 0))
                  .select("account_sk", "customer_sk", "days_past_due", "balance"))
    todays_scores = (scores.filter((F.col("score_date") == run_date) & (F.col("model_name") == "risk_pd"))
                     .select("customer_sk", F.col("score").alias("risk_score")))
    return (delinquent.join(todays_scores, "customer_sk", "left")
            .withColumn("priority", priority_udf("days_past_due", "risk_score", "balance"))
            .withColumn("snapshot_date", F.lit(run_date)))


def run(spark, run_date, dry_run=False):
    result = transform(spark.table(tn.CORE_SNAP_ACCOUNT_DAILY), spark.table(tn.FEAT_MODEL_SCORES), run_date)
    written = insert_overwrite(spark, result, tn.MART_COLLECTIONS_WATCHLIST, dry_run=dry_run)
    return None if dry_run else written.count()


if __name__ == "__main__":
    run_job(JOB_NAME, run, __doc__)
