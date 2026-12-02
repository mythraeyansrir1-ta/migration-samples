"""Retention (attrition) model: preprocessing, training, evaluation and the SHAP side model.

The scoring pipeline (model_scoring_rfc_shap.score_pipeline) only uses model_PP; modeling and
shap_modeling are run by hand after hyperparameter_tuning.HPT has picked the grid values.
"""
import os
import sys
import time
from typing import List

import numpy as np
import pandas as pd

from pyspark.sql import DataFrame, SparkSession
import pyspark.sql.functions as F
from pyspark.sql.types import IntegerType, FloatType, DoubleType
from pyspark.ml import Pipeline
from pyspark.ml.feature import StringIndexer, VectorAssembler
from pyspark.ml.classification import GBTClassifier, RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator

try:
    from sklearn.metrics import classification_report, confusion_matrix, accuracy_score
    from sklearn.metrics import precision_score, recall_score, f1_score, mean_squared_error
    from sklearn.metrics import roc_curve, auc, precision_recall_curve
except ImportError:  # sklearn is only on the workbench image
    classification_report = confusion_matrix = accuracy_score = None
    precision_score = recall_score = f1_score = mean_squared_error = None
    roc_curve = auc = precision_recall_curve = None

try:
    import matplotlib
    import matplotlib.pyplot as plt
except ImportError:  # headless edge nodes
    matplotlib = None
    plt = None

from sparkprofile.create_spark_instance import generate_spark_instance
from synthmart.retention_model.spark_model_config import spark_model_config
from synthmart.retention_model.Utils.Spark_session import launch_spark
from synthmart.retention_model.Utils import Plot


class model:

    def __init__(self):
        self.instance = spark_model_config()
        self.spark = generate_spark_instance(total_memory=100, total_vcpu=5)
        self.data_mart_name = self.instance.data_mart_name
        self.columns = self.instance.columns
        self.ccols = self.instance.ccols
        self.ncols = self.instance.ncols

    def model_PP(self, df: DataFrame, ccols: List[str], ncols: List[str]) -> DataFrame:
        """Indexes the categorical columns and assembles the feature vector.

        Args:
            df (DataFrame): model input (cust_key, the 5 categorical columns, the 25 numeric columns
                and, for training data, label).
            ccols (list): categorical column names, each gets a StringIndexer -> <col>Index.
            ncols (list): numeric column names, passed straight to the VectorAssembler.

        Returns:
            DataFrame: "features" vector column followed by the original columns of df.
        """
        stages = []
        for categoricalCol in ccols:
            stringIndexer = StringIndexer(inputCol=categoricalCol, outputCol=categoricalCol + "Index",
                                          handleInvalid="keep")
            stages += [stringIndexer]

        # NOTE: the indexer is fit on whatever df is passed in (the scoring data at score time)
        pipeline = Pipeline(stages=stages)
        pipelineModel = pipeline.fit(df)
        df1 = pipelineModel.transform(df)

        for c in df1.columns:
            if c.endswith("Index"):
                df1 = df1.withColumn(c, F.col(c).cast(IntegerType()))
            else:
                df1 = df1.withColumn(c, F.col(c))

        assemblerInputs = [c + "Index" for c in ccols] + ncols
        assembler = VectorAssembler(inputCols=assemblerInputs, outputCol="features", handleInvalid="keep")
        pipeline2 = Pipeline(stages=[assembler])
        pipelineModel2 = pipeline2.fit(df1)
        df2 = pipelineModel2.transform(df1)
        df2.printSchema()

        selectedCols = ["features"] + df.columns
        df2 = df2.select(selectedCols)
        return df2

    def model_evaluations(self, predictions: DataFrame, model_name: str = "rfc") -> dict:
        """Prints the evaluation metrics and draws ROC / PR curves for a scored test set.

        Args:
            predictions (DataFrame): output of the fitted model with label, prediction, prob_1.
            model_name (str): "rfc" or "gbt", only used in the plot titles.

        Returns:
            dict: the headline metrics.
        """
        evaluator = BinaryClassificationEvaluator(labelCol="label", rawPredictionCol="rawPrediction")
        areaUnderROC = evaluator.evaluate(predictions, {evaluator.metricName: "areaUnderROC"})
        areaUnderPR = evaluator.evaluate(predictions, {evaluator.metricName: "areaUnderPR"})
        print("areaUnderROC: ", areaUnderROC)
        print("areaUnderPR: ", areaUnderPR)

        # pull everything back to the driver for sklearn (test set is ~20% of the sampled model set)
        y_true = predictions.select("label").rdd.flatMap(lambda x: x).collect()
        y_pred = predictions.select("prediction").rdd.flatMap(lambda x: x).collect()
        y_score = [float(r["prob_1"]) for r in predictions.select("prob_1").collect()]

        if classification_report is None:
            print("sklearn not installed, skipping the detailed metrics")
            return {"areaUnderROC": areaUnderROC, "areaUnderPR": areaUnderPR}

        print(classification_report(y_true, y_pred))
        cm = confusion_matrix(y_true, y_pred)
        print(cm)
        Plot.plot_confusion_matrix(cm)

        accuracy = accuracy_score(y_true, y_pred)
        precision = precision_score(y_true, y_pred)
        recall = recall_score(y_true, y_pred)
        f1 = f1_score(y_true, y_pred)
        print("accuracy: ", accuracy)
        print("precision: ", precision)
        print("recall: ", recall)
        print("f1: ", f1)

        # confusion matrix block
        TP = cm[0][0]
        FN = cm[0][1]
        FP = cm[1][0]
        TN = cm[1][1]

        # Sensitivity, hit rate, recall, or true positive rate
        TPR = TP / (TP + FN)
        # Specificity or true negative rate
        TNR = TN / (TN + FP)
        # Precision or positive predictive value
        PPV = TP / (TP + FP)
        # Negative predictive value
        NPV = TN / (TN + FN)
        # Fall out or false positive rate
        FPR = FP / (FP + TN)
        # False negative rate
        FNR = FN / (TP + FN)
        # False discovery rate
        FDR = FP / (TP + FP)

        print("TPR: ", TPR)
        print("TNR: ", TNR)
        print("PPV: ", PPV)
        print("NPV: ", NPV)
        print("FPR: ", FPR)
        print("FNR: ", FNR)
        print("FDR: ", FDR)
        print("mean_squared_error: ", mean_squared_error(y_true, y_pred))

        fpr, tpr, _ = roc_curve(y_true, y_score)
        roc_auc = auc(fpr, tpr)
        prec, rec, _ = precision_recall_curve(y_true, y_score)

        if plt is not None:
            plt.figure(figsize=(8, 6))
            plt.plot(fpr, tpr, label="ROC curve (area = %0.3f)" % roc_auc)
            plt.plot([0, 1], [0, 1], "k--")
            plt.xlim([0.0, 1.0])
            plt.ylim([0.0, 1.05])
            plt.xlabel("False Positive Rate")
            plt.ylabel("True Positive Rate")
            plt.title("ROC - " + model_name)
            plt.legend(loc="lower right")
            plt.show()

            plt.figure(figsize=(8, 6))
            plt.plot(rec, prec, label="PR curve")
            plt.xlabel("Recall")
            plt.ylabel("Precision")
            plt.title("Precision/Recall - " + model_name)
            plt.legend(loc="lower left")
            plt.show()

        return {"areaUnderROC": areaUnderROC, "areaUnderPR": areaUnderPR, "accuracy": accuracy,
                "precision": precision, "recall": recall, "f1": f1, "TPR": TPR, "FPR": FPR}

    def modeling(self, data_mart_name: str, data_date: str, model_date: str, model_name: str):
        """Trains the retention model on train.parquet, evaluates on test.parquet and saves it.

        Args:
            data_mart_name (str): "SYNTH_MART".
            data_date (str): date of the training_dataset run (folder suffix).
            model_date (str): date appended to the saved model folder.
            model_name (str): "gbt" or "rfc".

        Returns:
            the fitted classification model.
        """
        t0 = time.time()
        base = "/tables/" + data_mart_name + "/RETAIN/FD_RET_IMPUTED_model_dataset_" + str(data_date)
        train = self.spark.read.parquet(base + "/train.parquet")
        test = self.spark.read.parquet(base + "/test.parquet")

        train_v = self.model_PP(train.select(self.columns), self.ccols, self.ncols)
        test_v = self.model_PP(test.select(self.columns), self.ccols, self.ncols)
        print(train_v.count(), test_v.count())

        if model_name == "gbt":
            clf = GBTClassifier(labelCol="label", featuresCol="features", maxIter=100, maxBins=64, maxDepth=8)
        else:
            clf = RandomForestClassifier(labelCol="label", featuresCol="features", numTrees=200, maxBins=96,
                                         maxDepth=12)

        Model = clf.fit(train_v)
        predictions = Model.transform(test_v)

        threshold = 0.5
        extract_prob = F.udf(lambda v: float(v[1]), FloatType())
        predictions = predictions.withColumn("prob_1", extract_prob(F.col("probability")))
        predictions = predictions.withColumn("prediction",
                                             F.when(F.col("prob_1") >= threshold, 1.0).otherwise(0.0))

        self.model_evaluations(predictions, model_name)

        Model.write().overwrite().save("/tables/" + data_mart_name + "/RETAIN/ModelObj/model_" + model_name
                                       + model_date)
        print("model saved, took %.1f min" % ((time.time() - t0) / 60))
        return Model

    def shap_modeling(self, data_mart_name: str, data_date: str, model_date: str):
        """Trains a GBT on the full model dataset; only used to sanity check the SHAP reasons.

        Args:
            data_mart_name (str): "SYNTH_MART".
            data_date (str): date of the training_dataset run.
            model_date (str): date appended to the saved model folder.

        Returns:
            GBTClassificationModel
        """
        path = ("/tables/" + data_mart_name + "/RETAIN/FD_RET_IMPUTED_model_dataset_" + str(data_date)
                + "/model_dataset.parquet")
        data = self.spark.read.parquet(path)
        data = data.withColumnRenamed("target_label", "label")
        data_v = self.model_PP(data.select(self.columns), self.ccols, self.ncols)

        gbt = GBTClassifier(labelCol="label", featuresCol="features", maxIter=100, maxBins=64, maxDepth=8)
        Model = gbt.fit(data_v)
        print(Model.featureImportances)

        fi = pd.DataFrame({"feature": self.columns[1:-1],
                           "importance": Model.featureImportances.toArray()})
        print(fi.sort_values("importance", ascending=False).head(15))

        Model.write().overwrite().save("/tables/" + data_mart_name + "/RETAIN/ModelObj/model_gbtshap"
                                       + model_date)
        return Model

    def threshold_sweep(self, predictions: DataFrame, thresholds=(0.3, 0.4, 0.5, 0.6, 0.7, 0.8)) -> pd.DataFrame:
        """Precision / recall of the positive class for a few cut-offs (used to pick the 0.5 / 0.8 risk splits).

        Args:
            predictions (DataFrame): scored test set with label and prob_1.
            thresholds (tuple): cut-offs to try.

        Returns:
            pandas.DataFrame: one row per threshold.
        """
        pdf = predictions.select("label", "prob_1").toPandas()
        rows = []
        for t in thresholds:
            pred = (pdf["prob_1"] >= t).astype(float)
            tp = float(((pred == 1) & (pdf["label"] == 1)).sum())
            fp = float(((pred == 1) & (pdf["label"] == 0)).sum())
            fn = float(((pred == 0) & (pdf["label"] == 1)).sum())
            prec = tp / (tp + fp) if (tp + fp) else np.nan
            rec = tp / (tp + fn) if (tp + fn) else np.nan
            rows.append({"threshold": t, "precision": prec, "recall": rec, "flagged": int(pred.sum())})
        out = pd.DataFrame(rows)
        print(out)
        return out

    def decile_lift(self, predictions: DataFrame) -> pd.DataFrame:
        """Lift by score decile on the test set."""
        pdf = predictions.select("label", "prob_1").toPandas()
        pdf["decile"] = pd.qcut(pdf["prob_1"].rank(method="first"), 10, labels=False)
        lift = pdf.groupby("decile").agg(n=("label", "size"), responders=("label", "sum"),
                                         min_prob=("prob_1", "min"), max_prob=("prob_1", "max"))
        lift = lift.sort_index(ascending=False)
        lift["resp_rate"] = lift["responders"] / lift["n"]
        lift["lift"] = lift["resp_rate"] / (pdf["label"].sum() / float(len(pdf)))
        print(lift)
        if plt is not None:
            lift["lift"].plot(kind="bar", title="Lift by decile")
            plt.show()
        return lift

    def feature_importance(self, Model) -> pd.DataFrame:
        """Feature importances of a fitted tree model against the assembler input order."""
        names = [c + "Index" for c in self.ccols] + self.ncols
        fi = pd.DataFrame({"feature": names, "importance": Model.featureImportances.toArray()})
        fi = fi.sort_values("importance", ascending=False)
        print(fi)
        if plt is not None:
            fi.head(20).plot(x="feature", y="importance", kind="barh", figsize=(8, 8))
            plt.show()
        return fi

    # def modeling_v1(self, data_mart_name, data_date, model_date):
    #     train = self.spark.read.parquet("/tables/" + data_mart_name + "/RETAIN/train.parquet")
    #     test = self.spark.read.parquet("/tables/" + data_mart_name + "/RETAIN/test.parquet")
    #     train_v = self.model_PP(train, self.instance.model_ccolumns, self.instance.model_nCols)
    #     test_v = self.model_PP(test, self.instance.model_ccolumns, self.instance.model_nCols)
    #     gbt = GBTClassifier(labelCol="label", featuresCol="features", maxIter=50)
    #     Model = gbt.fit(train_v)
    #     predictions = Model.transform(test_v)
    #     self.model_evaluations(predictions)
    #     Model.save("/tables/" + data_mart_name + "/RETAIN/ModelObj/model_gbt" + model_date)


if __name__ == "__main__":
    instance = spark_model_config()
    data_mart_name = instance.data_mart_name
    data_date = "2025-08-01"
    model_date = "2025-07-27"
    m = model()
    m.modeling(data_mart_name, data_date, model_date, "rfc")
    # m.modeling(data_mart_name, data_date, model_date, "gbt")
    # m.shap_modeling(data_mart_name, data_date, model_date)
