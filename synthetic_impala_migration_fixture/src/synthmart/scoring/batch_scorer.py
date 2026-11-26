"""Nightly batch scoring of the latest feature snapshot with the champion model."""

from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType

from synthmart.common import table_names as tn
from synthmart.common.job_base import run_job
from synthmart.features.vector_assembly import fill_numeric, model_input_columns
from synthmart.scoring.champion_challenger import assign_groups
from synthmart.scoring.model_loader import load_model
from synthmart.scoring.score_writer import prepare_scores, write_scores

JOB_NAME = "batch_score_risk_pd"
MODEL_NAME = "risk_pd"
INPUTS = [tn.FEAT_VW_LATEST_FEATURES]
OUTPUTS = [tn.FEAT_MODEL_SCORES]


def positive_probability(vector):
    """Probability of class 1 from an ML probability vector (or plain list)."""
    if vector is None:
        return None
    return float(vector[1])


positive_probability_udf = F.udf(positive_probability, DoubleType())


def score_frame(model, features):
    scored = model.transform(fill_numeric(features, model_input_columns()))
    return scored.withColumn("score", positive_probability_udf(F.col("probability")))


def run(spark, run_date, dry_run=False, model_version=None):
    features = spark.table(tn.FEAT_VW_LATEST_FEATURES).repartition(200, "customer_sk")
    version, model = load_model(MODEL_NAME, model_version)
    scored = assign_groups(score_frame(model, features).select("customer_sk", "score"))
    out = prepare_scores(scored, MODEL_NAME, version, run_date).persist()
    write_scores(spark, out, dry_run=dry_run)
    rows = out.count()
    out.unpersist()
    return rows


if __name__ == "__main__":
    run_job(JOB_NAME, run, __doc__)
