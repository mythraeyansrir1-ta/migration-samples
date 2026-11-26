"""Lightweight fallback scorer: broadcast coefficients and score with mapPartitions.

Used when the PipelineModel cannot be loaded (e.g. after a Spark upgrade broke
model deserialization); writes scores under model_name 'risk_pd_lite'.
"""

import json
import math

from synthmart.common import table_names as tn
from synthmart.common.job_base import run_job
from synthmart.features.feature_registry import MODEL_FEATURES
from synthmart.scoring.score_writer import prepare_scores, write_scores

JOB_NAME = "broadcast_score_risk_pd_lite"
MODEL_NAME = "risk_pd_lite"
INPUTS = [tn.FEAT_STORE_WIDE]
OUTPUTS = [tn.FEAT_MODEL_SCORES]

COEFFICIENTS_FILE = "/user/analytics/models/risk_pd_lite/coefficients.json"


def logistic(z):
    return 1.0 / (1.0 + math.exp(-max(min(z, 50.0), -50.0)))


def score_row(values, coefficients, intercept):
    z = intercept + sum(coefficients.get(f, 0.0) * float(values.get(f) or 0.0) for f in MODEL_FEATURES)
    return logistic(z)


def score_partition(rows, coef_bc):
    model = coef_bc.value
    for row in rows:
        values = row.asDict()
        yield (values["customer_sk"], score_row(values, model["coefficients"], model["intercept"]))


def load_coefficients(spark, path=COEFFICIENTS_FILE):
    return json.loads("".join(spark.sparkContext.textFile(path).collect()))


def run(spark, run_date, dry_run=False):
    sc = spark.sparkContext
    coef_bc = sc.broadcast(load_coefficients(spark))
    features = spark.table(tn.FEAT_STORE_WIDE).filter("feature_date = '%s'" % run_date)
    scored = features.rdd.mapPartitions(lambda rows: score_partition(rows, coef_bc))
    df = spark.createDataFrame(scored, ["customer_sk", "score"])
    out = prepare_scores(df, MODEL_NAME, coef_bc.value.get("version", "lite"), run_date)
    write_scores(spark, out, dry_run=dry_run)
    coef_bc.unpersist()
    return None


if __name__ == "__main__":
    run_job(JOB_NAME, run, __doc__)
