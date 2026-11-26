"""Train the probability-of-default (risk_pd) logistic regression.

Label: any account of the customer reaches 30+ days past due within the
90 days after the feature date.
"""

import datetime as dt

from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.sql import functions as F

from synthmart.common import table_names as tn
from synthmart.common.date_utils import lookback
from synthmart.common.job_base import run_job
from synthmart.common.paths import model_path
from synthmart.features.vector_assembly import build_assembler, fill_numeric, model_input_columns
from synthmart.scoring.model_registry import ModelRegistry

JOB_NAME = "train_risk_pd"
MODEL_NAME = "risk_pd"
INPUTS = [tn.FEAT_STORE_WIDE, tn.CORE_SNAP_ACCOUNT_DAILY]
OUTPUTS = ["/user/analytics/models/risk_pd"]

HORIZON_DAYS = 90
DPD_THRESHOLD = 30


def training_feature_date(run_date, horizon=HORIZON_DAYS):
    """Latest feature date whose label window is fully observed."""
    return lookback(run_date, horizon)


def model_version(run_date):
    return "v" + run_date.replace("-", "")


def build_labels(snap, feature_date, run_date):
    return (snap.filter((F.col("snapshot_date") > feature_date) & (F.col("snapshot_date") <= run_date))
            .groupBy("customer_sk")
            .agg(F.max(F.when(F.col("days_past_due") >= DPD_THRESHOLD, 1).otherwise(0)).cast("double")
                 .alias("label")))


def build_pipeline(reg_param=0.01):
    lr = LogisticRegression(featuresCol="features", labelCol="label", maxIter=50,
                            regParam=reg_param, elasticNetParam=0.0)
    return Pipeline(stages=[build_assembler(), lr])


def run(spark, run_date, dry_run=False):
    feature_date = training_feature_date(run_date)
    features = spark.table(tn.FEAT_STORE_WIDE).filter(F.col("feature_date") == feature_date)
    labels = build_labels(spark.table(tn.CORE_SNAP_ACCOUNT_DAILY), feature_date, run_date)
    data = fill_numeric(features.join(labels, "customer_sk"), model_input_columns()).cache()
    train, test = data.randomSplit([0.8, 0.2], seed=20240331)
    model = build_pipeline().fit(train)
    auc = BinaryClassificationEvaluator(labelCol="label").evaluate(model.transform(test))
    version = model_version(run_date)
    if not dry_run:
        model.write().overwrite().save(model_path(MODEL_NAME, version))
        registry = ModelRegistry().load()
        registry.register(MODEL_NAME, version, model_path(MODEL_NAME, version),
                          {"auc": auc, "trained_at": dt.datetime.now().isoformat()})
        registry.persist()
    data.unpersist()
    return None


if __name__ == "__main__":
    run_job(JOB_NAME, run, __doc__)
