"""Behavioural customer segmentation with KMeans over the wide feature table."""

from pyspark.ml import Pipeline
from pyspark.ml.clustering import KMeans
from pyspark.ml.feature import StandardScaler, VectorAssembler
from pyspark.sql import functions as F

from synthmart.common import table_names as tn
from synthmart.common.job_base import run_job

JOB_NAME = "segmentation"
INPUTS = [tn.FEAT_STORE_WIDE]
OUTPUTS = ["/user/analytics/segments"]

FEATURES = ["txn_count_30d", "amount_sum_30d", "avg_utilization_30d", "interactions_30d", "tenure_months"]
SEGMENT_NAMES = {0: "DORMANT", 1: "EVERYDAY", 2: "REVOLVER", 3: "HIGH_VALUE", 4: "NEW_TO_BANK"}
K = 5
SEED = 20240331


def segment_label(cluster_id):
    return SEGMENT_NAMES.get(cluster_id, "SEGMENT_%s" % cluster_id)


def build_pipeline(k=K, seed=SEED):
    assembler = VectorAssembler(inputCols=FEATURES, outputCol="raw_features")
    scaler = StandardScaler(inputCol="raw_features", outputCol="features", withMean=True, withStd=True)
    kmeans = KMeans(k=k, seed=seed, featuresCol="features", predictionCol="cluster_id")
    return Pipeline(stages=[assembler, scaler, kmeans])


def prepare(features, run_date):
    df = features.filter(F.col("feature_date") == run_date).select("customer_sk", *FEATURES)
    return df.fillna(0, subset=FEATURES).withColumn("amount_sum_30d", F.col("amount_sum_30d").cast("double"))


def run(spark, run_date, dry_run=False):
    data = prepare(spark.table(tn.FEAT_STORE_WIDE), run_date).cache()
    model = build_pipeline().fit(data)
    labels = F.udf(segment_label)
    segments = (model.transform(data)
                .select("customer_sk", "cluster_id", labels("cluster_id").alias("segment_name"))
                .withColumn("feature_date", F.lit(run_date)))
    if not dry_run:
        segments.write.mode("overwrite").parquet("/user/analytics/segments/feature_date=%s" % run_date)
    count = segments.count()
    data.unpersist()
    return count


if __name__ == "__main__":
    run_job(JOB_NAME, run, __doc__)
