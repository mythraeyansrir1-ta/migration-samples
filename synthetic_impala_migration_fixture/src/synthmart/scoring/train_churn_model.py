"""Train the churn model (gradient-boosted trees).

Label: no posted transactions in the 60 days after the feature date.
"""

from pyspark.ml import Pipeline
from pyspark.ml.classification import GBTClassifier
from pyspark.sql import functions as F

from synthmart.common import table_names as tn
from synthmart.common.date_utils import lookback
from synthmart.common.job_base import run_job
from synthmart.common.paths import model_path
from synthmart.features.vector_assembly import build_assembler, fill_numeric, model_input_columns
from synthmart.scoring.model_registry import ModelRegistry

JOB_NAME = "train_churn"
MODEL_NAME = "churn"
INPUTS = [tn.FEAT_STORE_WIDE, tn.CORE_FACT_TRANSACTION]
OUTPUTS = ["/user/analytics/models/churn"]

HORIZON_DAYS = 60


def build_labels(customers, txns, feature_date, run_date):
    active = (txns.filter((F.col("txn_date") > feature_date) & (F.col("txn_date") <= run_date))
              .select("customer_sk").distinct().withColumn("active", F.lit(1)))
    return (customers.join(active, "customer_sk", "left")
            .withColumn("label", F.when(F.col("active").isNull(), 1.0).otherwise(0.0))
            .drop("active"))


def build_pipeline():
    gbt = GBTClassifier(featuresCol="features", labelCol="label", maxDepth=5, maxIter=40,
                        subsamplingRate=0.8, seed=7)
    return Pipeline(stages=[build_assembler(), gbt])


def run(spark, run_date, dry_run=False):
    feature_date = lookback(run_date, HORIZON_DAYS)
    features = spark.table(tn.FEAT_STORE_WIDE).filter(F.col("feature_date") == feature_date)
    txns = spark.table(tn.CORE_FACT_TRANSACTION).filter(F.col("status") == "POSTED")
    data = fill_numeric(build_labels(features, txns, feature_date, run_date), model_input_columns())
    model = build_pipeline().fit(data)
    version = "v" + run_date.replace("-", "")
    if not dry_run:
        model.write().overwrite().save(model_path(MODEL_NAME, version))
        registry = ModelRegistry().load()
        registry.register(MODEL_NAME, version, model_path(MODEL_NAME, version))
        registry.persist()
    return None


if __name__ == "__main__":
    run_job(JOB_NAME, run, __doc__)
