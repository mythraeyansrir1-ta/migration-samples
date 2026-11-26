"""Global and per-customer explanations for the logistic risk model.

Contributions are coefficient * (value - population mean) per feature, ranked
to produce the top reason codes used in the collections watchlist pack.
"""

import json

from synthmart.common import table_names as tn
from synthmart.common.job_base import run_job
from synthmart.features.feature_registry import MODEL_FEATURES

JOB_NAME = "risk_explanations"
INPUTS = [tn.FEAT_STORE_WIDE]
OUTPUTS = ["/user/analytics/models/risk_pd/explanations"]

EXPLANATION_ROOT = "/user/analytics/models/risk_pd/explanations"
TOP_N = 3


def feature_means(rows, features=MODEL_FEATURES):
    means = {}
    for f in features:
        vals = [float(r[f]) for r in rows if r[f] is not None]
        means[f] = sum(vals) / len(vals) if vals else 0.0
    return means


def contributions(coefficients, values, means):
    return dict((f, coefficients[f] * ((values.get(f) or 0.0) - means[f])) for f in coefficients)


def reason_codes(contribs, top_n=TOP_N):
    ranked = sorted(contribs.items(), key=lambda kv: kv[1], reverse=True)
    return [name for name, value in ranked[:top_n] if value > 0]


def load_coefficients(spark, path):
    from pyspark.ml import PipelineModel
    lr = PipelineModel.load(path).stages[-1]
    return dict(zip(MODEL_FEATURES, lr.coefficients.toArray().tolist()))


def run(spark, run_date, dry_run=False, model_dir="/user/analytics/models/risk_pd/current"):
    rows = spark.table(tn.FEAT_STORE_WIDE).collect()
    rows = [r.asDict() for r in rows if r["feature_date"] == run_date]
    coefs = load_coefficients(spark, model_dir)
    means = feature_means(rows)
    explained = [(r["customer_sk"], reason_codes(contributions(coefs, r, means))) for r in rows]
    if not dry_run:
        payload = spark.sparkContext.parallelize(
            [json.dumps({"customer_sk": sk, "reasons": codes}) for sk, codes in explained], 16)
        payload.saveAsTextFile("%s/feature_date=%s" % (EXPLANATION_ROOT, run_date))
    return len(explained)


if __name__ == "__main__":
    run_job(JOB_NAME, run, __doc__)
