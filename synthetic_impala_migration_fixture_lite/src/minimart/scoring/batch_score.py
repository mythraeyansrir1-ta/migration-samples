"""Score every customer with the logistic PD model and write synth_features.score_output.

Coefficients are a small JSON document trained offline; they are broadcast to executors and
applied per partition on the RDD. A pandas_udf variant is kept for the A/B arm.
"""

import hashlib
import json
import math

from pyspark.sql import Row
from pyspark.sql import functions as F

from minimart.common import tables as tn
from minimart.common.spark_utils import get_spark
from minimart.common.sql_io import insert_overwrite, job_args, run_job

JOB_NAME = "batch_score"
INPUTS = [tn.FT_V_LATEST_PROFILE, tn.FT_TXN_WINDOWS, tn.FT_ACCOUNT_HEALTH,
          "/user/analytics/models/pd_logit/coefficients.json"]
OUTPUTS = [tn.FT_SCORE_OUTPUT]

MODEL_ID = "pd_logit"
MODEL_VER = "2024.06"
COEF_PATH = "/user/analytics/models/pd_logit/coefficients.json"
BANDS = ((0.03, "A"), (0.08, "B"), (0.15, "C"), (0.30, "D"), (1.01, "E"))
FEATURES = ("vendor_score", "tenure_mths", "txn_cnt_30d", "avg_util_30d", "max_dpd_90d")


def logistic(z):
    return 1.0 / (1.0 + math.exp(-z))


def score_row(values, coefs):
    z = coefs.get("intercept", 0.0)
    for name in FEATURES:
        z += coefs.get(name, 0.0) * float(values.get(name) or 0.0)
    return logistic(z)


def band_for(pd_score):
    for upper, band in BANDS:
        if pd_score < upper:
            return band
    return "E"


def arm_for(cust_key, challenger_share=10):
    """Stable champion/challenger split from a hash of the key."""
    bucket = int(hashlib.md5(str(cust_key).encode("utf-8")).hexdigest(), 16) % 100
    return "challenger" if bucket < challenger_share else "champion"


def load_coefficients(sc, path=COEF_PATH):
    return json.loads("".join(sc.textFile(path).collect()))


def feature_frame(spark):
    prof = spark.table(tn.FT_V_LATEST_PROFILE).select("cust_key", "vendor_score", "tenure_mths", "asof_dt")
    win = spark.table(tn.FT_TXN_WINDOWS).select("cust_key", "txn_cnt_30d", "asof_dt")
    health = spark.table(tn.FT_ACCOUNT_HEALTH).select("cust_key", "avg_util_30d", "max_dpd_90d", "asof_dt")
    return prof.join(win, ["cust_key", "asof_dt"], "left").join(health, ["cust_key", "asof_dt"], "left")


def score_partitions(rows, coefs_bc):
    coefs = coefs_bc.value
    for r in rows:
        pd_score = score_row(r.asDict(), coefs)
        yield Row(cust_key=r.cust_key, pd_score=pd_score, band=band_for(pd_score), arm=arm_for(r.cust_key))


def vectorised_scorer(coefs):
    """Spark 2.4 pandas_udf (SCALAR) variant used for the challenger arm."""
    from pyspark.sql.functions import pandas_udf, PandasUDFType

    @pandas_udf("double", PandasUDFType.SCALAR)
    def _score(vendor_score, tenure_mths):
        z = coefs.get("intercept", 0.0) + coefs.get("vendor_score", 0.0) * vendor_score.fillna(0) \
            + coefs.get("tenure_mths", 0.0) * tenure_mths.fillna(0)
        return 1.0 / (1.0 + (-z).apply(math.exp))
    return _score


def explain_top_drivers(spark, coefs, top_n=20):
    """Average absolute contribution per feature, computed on the driver."""
    rows = feature_frame(spark).collect()
    totals = dict((f, 0.0) for f in FEATURES)
    for r in rows:
        for f in FEATURES:
            totals[f] += abs(coefs.get(f, 0.0) * float(r[f] or 0.0))
    n = max(len(rows), 1)
    return sorted(((f, v / n) for f, v in totals.items()), key=lambda x: -x[1])[:top_n]


def run(spark, run_dt, dry_run=False):
    sc = spark.sparkContext
    coefs_bc = sc.broadcast(load_coefficients(sc))
    scored = spark.createDataFrame(feature_frame(spark).rdd.mapPartitions(lambda it: score_partitions(it, coefs_bc)))
    out = (scored.withColumn("model_ver", F.lit(MODEL_VER))
                 .withColumn("scored_at", F.current_timestamp())
                 .withColumn("score_dt", F.lit(run_dt))
                 .withColumn("model_id", F.lit(MODEL_ID)))
    insert_overwrite(spark, out, tn.FT_SCORE_OUTPUT, dry_run)
    print("top drivers: %s" % explain_top_drivers(spark, coefs_bc.value, 5))
    return None if dry_run else out.count()


def main(argv=None):
    args = job_args(argv, __doc__)
    run_job(get_spark(JOB_NAME), JOB_NAME, args.run_dt, run, args.dry_run)


if __name__ == "__main__":
    main()
