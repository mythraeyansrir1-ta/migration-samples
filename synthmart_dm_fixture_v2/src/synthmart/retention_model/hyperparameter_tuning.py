import os
import sys
import time

from pyspark.sql import SparkSession
import pyspark.sql.functions as F
from pyspark.ml import Pipeline
from pyspark.ml.classification import GBTClassifier, RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.tuning import CrossValidator, ParamGridBuilder

from sparkprofile.create_spark_instance import generate_spark_instance
from synthmart.retention_model.spark_model_config import spark_model_config
from synthmart.retention_model.model_training import model


# Grid search for the retention model. Takes a long time on the full grid (rfc is 125 combinations x 5 folds),
# run it on the big queue only.
class HPT:

  def __init__(self):
    self.spark = generate_spark_instance(total_memory=100, total_vcpu=5)
    self.instance = spark_model_config()
    self.data_mart_name = self.instance.data_mart_name
    self.columns = self.instance.columns
    self.ccols = self.instance.ccols
    self.ncols = self.instance.ncols
    self.model_func = model()

  def hyperparamtuning(self, date, model_name):

    t0 = time.time()
    base = "/tables/" + self.data_mart_name + "/RETAIN/FD_RET_IMPUTED_model_dataset_" + str(date)
    train = self.spark.read.parquet(base + "/train.parquet")
    test = self.spark.read.parquet(base + "/test.parquet")

    train_v = self.model_func.model_PP(train.select(self.columns), self.ccols, self.ncols)
    test_v = self.model_func.model_PP(test.select(self.columns), self.ccols, self.ncols)

    evaluator = BinaryClassificationEvaluator(labelCol="label", rawPredictionCol="rawPrediction")

    if model_name == "gbt":
      gbt = GBTClassifier(labelCol="label", featuresCol="features")
      pipeline = Pipeline(stages=[gbt])
      paramGrid = (ParamGridBuilder()
                   .addGrid(gbt.maxDepth, [4, 6, 8, 10])
                   .addGrid(gbt.maxBins, [24, 48, 56, 64, 80])
                   .addGrid(gbt.maxIter, [80, 100, 120, 200])
                   .build())
    else:
      rfc = RandomForestClassifier(labelCol="label", featuresCol="features")
      pipeline = Pipeline(stages=[rfc])
      paramGrid = (ParamGridBuilder()
                   .addGrid(rfc.maxDepth, [4, 8, 10, 12, 16])
                   .addGrid(rfc.maxBins, [32, 64, 80, 96, 108])
                   .addGrid(rfc.numTrees, [180, 200, 360, 540, 720])
                   .build())

    print("grid size:", len(paramGrid))

    cv = CrossValidator(estimator=pipeline,
                        estimatorParamMaps=paramGrid,
                        evaluator=evaluator,
                        numFolds=5)

    cvModel = cv.fit(train_v)

    print(cvModel.avgMetrics)
    bestModel = cvModel.bestModel
    print(bestModel.stages[-1].summary)
    print(bestModel.stages[-1].extractParamMap())

    predictions = cvModel.transform(test_v)
    print("test areaUnderROC:", evaluator.evaluate(predictions, {evaluator.metricName: "areaUnderROC"}))
    print("test areaUnderPR:", evaluator.evaluate(predictions, {evaluator.metricName: "areaUnderPR"}))

    # bestModel.write().overwrite().save("/tables/" + self.data_mart_name + "/RETAIN/ModelObj/cv_" + model_name + str(date))
    # cvModel.write().overwrite().save("/tables/" + self.data_mart_name + "/RETAIN/ModelObj/cvmodel_" + model_name + str(date))

    print("tuning took %.1f min" % ((time.time() - t0) / 60))
    return cvModel

  def best_params(self, cvModel):
    # pairs every grid point with its mean AUC, best first
    res = []
    for params, metric in zip(cvModel.getEstimatorParamMaps(), cvModel.avgMetrics):
      res.append(({p.name: v for p, v in params.items()}, metric))
    res = sorted(res, key=lambda x: x[1], reverse=True)
    for r in res[:10]:
      print(r)
    return res


if __name__ == "__main__":
  h = HPT()
  date = "2025-08-01"
  cvModel = h.hyperparamtuning(date, "rfc")
  h.best_params(cvModel)
  # cvModel = h.hyperparamtuning(date, "gbt")
