"""Publish the day's champion scores to the reporting database over JDBC."""

from pyspark.sql import functions as F

from synthmart.common import table_names as tn
from synthmart.common.jdbc_utils import write_jdbc
from synthmart.common.job_base import run_job

JOB_NAME = "publish_model_scores"
INPUTS = [tn.FEAT_MODEL_SCORES]
OUTPUTS = ["jdbc:reporting/dbo.customer_risk_scores"]

TARGET_TABLE = "dbo.customer_risk_scores"
PUBLISHED_MODELS = ("risk_pd", "churn")


def publish_filter(run_date, models=PUBLISHED_MODELS):
    return "score_date = '%s' AND model_name IN (%s) AND assignment_group = 'CHAMPION'" % (
        run_date, ", ".join("'%s'" % m for m in models))


def transform(scores, run_date):
    return (scores.filter(publish_filter(run_date))
            .select("customer_sk", "model_name", "model_version", "score", "score_band",
                    F.to_date(F.col("score_date")).alias("score_date")))


def run(spark, run_date, dry_run=False):
    out = transform(spark.table(tn.FEAT_MODEL_SCORES), run_date).coalesce(8)
    if not dry_run:
        write_jdbc(out, "reporting", TARGET_TABLE, mode="append")
    return None


if __name__ == "__main__":
    run_job(JOB_NAME, run, __doc__)
