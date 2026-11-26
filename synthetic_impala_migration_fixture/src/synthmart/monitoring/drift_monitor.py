"""Feature and score drift (PSI) between a baseline date and the run date."""

from pyspark.sql import functions as F

from synthmart.common import table_names as tn
from synthmart.common.date_utils import lookback
from synthmart.common.hive_utils import insert_overwrite
from synthmart.common.job_base import run_job
from synthmart.monitoring.psi import psi_from_samples

JOB_NAME = "drift_monitor"
INPUTS = [tn.FEAT_STORE_WIDE, tn.FEAT_MODEL_SCORES]
OUTPUTS = [tn.AUDIT_MODEL_MONITORING_METRICS]

MONITORED_FEATURES = ["txn_count_30d", "avg_utilization_30d", "max_dpd_90d", "bureau_score"]
BASELINE_DAYS = 30
SAMPLE_FRACTION = 0.02
SAMPLE_SEED = 7


def sample_values(df, column, fraction=SAMPLE_FRACTION):
    """A seeded sample keeps the driver-side PSI calculation small and repeatable."""
    rows = df.select(F.col(column).cast("double").alias("v")).sample(False, fraction, SAMPLE_SEED).collect()
    return [r.v for r in rows]


def metric_rows(model_name, model_version, metrics, run_date, segment="ALL"):
    return [(model_name, model_version, name, float(value), segment, run_date) for name, value in metrics]


def compute_metrics(features, scores, run_date, model_name="risk_pd"):
    baseline_date = lookback(run_date, BASELINE_DAYS)
    base = features.filter(F.col("feature_date") == baseline_date)
    cur = features.filter(F.col("feature_date") == run_date)
    metrics = [("psi_%s" % c, psi_from_samples(sample_values(base, c), sample_values(cur, c)))
               for c in MONITORED_FEATURES]
    model_scores = scores.filter(F.col("model_name") == model_name)
    score_psi = psi_from_samples(sample_values(model_scores.filter(F.col("score_date") == baseline_date), "score"),
                                 sample_values(model_scores.filter(F.col("score_date") == run_date), "score"))
    metrics.append(("psi_score", score_psi))
    mean_row = model_scores.filter(F.col("score_date") == run_date).agg(F.avg("score").alias("m")).first()
    metrics.append(("mean_score", mean_row.m or 0.0))
    return metrics


def run(spark, run_date, dry_run=False):
    scores = spark.table(tn.FEAT_MODEL_SCORES)
    version_row = (scores.filter(F.col("score_date") == run_date).select("model_version").limit(1).collect())
    version = version_row[0].model_version if version_row else "unknown"
    metrics = compute_metrics(spark.table(tn.FEAT_STORE_WIDE), scores, run_date)
    df = spark.createDataFrame(metric_rows("risk_pd", version, metrics, run_date),
                               ["model_name", "model_version", "metric_name", "metric_value", "segment",
                                "metric_date"])
    insert_overwrite(spark, df, tn.AUDIT_MODEL_MONITORING_METRICS, dry_run=dry_run)
    return len(metrics)


if __name__ == "__main__":
    run_job(JOB_NAME, run, __doc__)
