"""Monthly retention scoring with the random forest model and SHAP reason codes.

python -m synthmart.retention_model.model_scoring_rfc_shap

Builds the scoring feature set for the last day of the previous month, scores it, writes the FINAL
TABLE synth_mart.cust_retention_scoring and the reason-code table synth_mart.cust_retention_score_shap.
"""
import os
import sys
import time
import datetime

import numpy as np
import pandas as pd
from pandas import DataFrame

from pyspark.sql import SparkSession
import pyspark.sql.functions as F
from pyspark.sql.types import ArrayType, FloatType, StringType, DoubleType
from pyspark.ml.classification import RandomForestClassificationModel
from pyspark.ml.feature import Bucketizer

try:
    import shap
except ImportError:  # shap only lives on the workbench image
    shap = None

from sparkprofile.create_spark_instance import generate_spark_instance
from hive_apply import apply_hive
from hive_apply.orchestrator import get_datalake_env
from lakeio.config import get_schema
from lakeio.IO import write_hive_table_from_schema

from synthmart.retention_model.spark_model_config import spark_model_config
from synthmart.retention_model.scoring_dataset_noparquets import scoring_dataset
from synthmart.retention_model.model_training import model
from synthmart.retention_model.Utils.Spark_session import launch_spark

schema_pkg = "synthmart.retention_model"


class score_pipeline:

    def __init__(self):
        self.spark = generate_spark_instance(total_memory=300, total_vcpu=50, pyarrow=True)
        self.instance = spark_model_config()
        # columns ends with the label column, scoring data has no label
        self.columns = self.instance.columns[:-1]
        self.ccols = self.instance.ccols
        self.ncols = self.instance.ncols
        self.score_output_columns = self.instance.score_output_columns
        self.data_mart_name = self.instance.data_mart_name
        self.model_func = model()

    def get_scoring_set(self, date):
        score_data = scoring_dataset().feature_scoringset(date)
        return score_data

    def preprocess(self, dataset):
        score_v = self.model_func.model_PP(dataset.select(self.columns), self.ccols, self.ncols)
        return score_v

    def score_model(self, score_v, date):
        """Scores the assembled feature set and writes the final table.

        model_path is the random forest; the GBT alternative is
        /tables/SYNTH_MART/RETAIN/ModelObj/model_gbt2025-07-27 (same inputs, swap the model class to
        GBTClassificationModel).

        Args:
            score_v (DataFrame): output of preprocess (features + model columns).
            date (str): score date, becomes business_date.

        Returns:
            (DataFrame, RandomForestClassificationModel): predictions and the loaded model.
        """
        Model = RandomForestClassificationModel.load(self.instance.model_path)
        predictions = Model.transform(score_v)

        to_array = F.udf(lambda v: v.toArray().tolist(), ArrayType(FloatType()))
        predictions = predictions.withColumn("prob_array", to_array(F.col("probability")))
        predictions = predictions.withColumn("prob0", F.col("prob_array").getItem(0))
        predictions = predictions.withColumn("prob1", F.col("prob_array").getItem(1))
        predictions = predictions.drop("features")
        print(predictions.columns)

        bucketizer = Bucketizer(splits=[0, 0.5, 0.8, float('Inf')], inputCol="prob1", outputCol="Risk")
        bucketizer = bucketizer.setHandleInvalid("keep")
        predictions = bucketizer.transform(predictions)

        risk_dict = {0.0: "Low", 1.0: "Moderate", 2.0: "High"}
        risk_map = F.udf(lambda x: risk_dict[x], StringType())
        predictions = predictions.withColumn("risk_flag", risk_map(F.col("Risk")))

        predictions = predictions.withColumn("business_date", F.lit(date).cast("string"))
        predictions = predictions.withColumn("cust_key", F.col("cust_key").cast("string"))

        dbl_cols = ["rev_1", "rev_2", "rev_3", "rev_4", "rev_5", "rev_6",
                    "ods_tramt0", "ods_tramt1", "ods_tramt2", "ods_tramt3", "ods_tramt4", "ods_tramt5",
                    "rev_C0_avg", "rev_C1_avg", "rev_C0_C1_diff"]
        for c in dbl_cols:
            predictions = predictions.withColumn(c, F.col(c).cast(DoubleType()))

        # for name, dtype in predictions.dtypes:
        #     if dtype.startswith("decimal"):
        #         predictions = predictions.withColumn(name, F.col(name).cast(DoubleType()))

        predictions_scoring = predictions.select(self.score_output_columns)

        schema_config = get_schema(schema_pkg, "scoreschema.yml")
        write_hive_table_from_schema(predictions_scoring, 'synth_mart', 'cust_retention_scoring', schema_config,
                                     "overwrite")
        # self.spark.sql("msck repair table synth_mart.cust_retention_scoring")
        # self.spark.sql("refresh table synth_mart.cust_retention_scoring")
        return predictions, Model

    def run_shap(self, score_v, Model, date):
        shapcols = self.columns[1:]
        data = score_v.select('features')
        print(data.count())
        data2 = data.rdd.map(lambda x: [float(y) for y in x['features']]).toDF(shapcols)
        data1 = data2.toPandas()

        shap.initjs()
        explainer = shap.TreeExplainer(Model, model_output="raw")
        shap_values = explainer.shap_values(data1, check_additivity=False)
        print(shap_values)
        result_shap = DataFrame(shap_values[1], columns=shapcols)

        y_nall = score_v.select(self.score_output_columns).drop("rawprediction", "probability").toPandas()
        # matched by position: both frames come from the same slice of score_v
        results = pd.merge(result_shap, y_nall, left_index=True, right_index=True)

        new_cols = []
        for c in results.columns:
            if c.endswith("_x"):
                new_cols.append(c[:-2] + "_shap")
            elif c.endswith("_y"):
                new_cols.append(c[:-2])
            else:
                new_cols.append(c)
        results.columns = new_cols

        shap_values = results[[c for c in results.columns if c.endswith("_shap")]]
        top_idx = np.argsort(-np.abs(shap_values.values), axis=1)[:, :3]
        Tops = pd.DataFrame(shap_values.columns.values[top_idx], columns=["reason1", "reason2", "reason3"],
                            index=shap_values.index)
        top_results = pd.merge(results, Tops, left_index=True, right_index=True)

        text_mapping = self.spark.read.options(header=True).csv(
            "/tables/SYNTH_MART/RETAIN_V2/shap_column_text_mapping.csv").toPandas()
        mapping = dict(zip(text_mapping["Feature"], text_mapping["TEXT"]))

        top_results["Top1_reason"] = top_results["reason1"].map(mapping).astype(str)
        top_results["Top2_reason"] = top_results["reason2"].map(mapping).astype(str)
        top_results["Top3_reason"] = top_results["reason3"].map(mapping).astype(str)

        def friendly(row):
            texts = []
            for t in [row["Top1_reason"], row["Top2_reason"], row["Top3_reason"]]:
                for part in t.split(","):
                    part = part.strip()
                    if part not in texts:
                        texts.append(part)
            return ", ".join(texts) + " indicate a <b>" + row["risk_flag"] + "</b> attrition risk."

        top_results["friendly_reason"] = top_results.apply(friendly, axis=1)

        keep = ["cust_key", "prediction", "prob1", "risk_flag", "reason1", "reason2", "reason3",
                "friendly_reason", "business_date"]
        shap_score = self.spark.createDataFrame(top_results[keep])
        shap_score = shap_score.select("cust_key", "prediction", F.col("prob1").alias("probability"), "risk_flag",
                                       "reason1", "reason2", "reason3", "friendly_reason", "business_date")
        print(shap_score.count())

        schema_config = get_schema(schema_pkg, "scoreschema.yml")
        write_hive_table_from_schema(shap_score, 'synth_mart', 'cust_retention_score_shap', schema_config, "append")
        shap_score.unpersist()

    def check_scores(self, predictions, date):
        """Prints the risk mix of this run next to the previous partition of the final table.

        Args:
            predictions (DataFrame): output of score_model.
            date (str): score date.

        Returns:
            dict: risk_flag -> count for this run.
        """
        current = {r["risk_flag"]: r["count"] for r in predictions.groupBy("risk_flag").count().collect()}
        print("risk mix for", date, current)
        prev = self.spark.sql(f"""select risk_flag, count(*) as cnt from synth_mart.cust_retention_scoring
                                  where business_date = (select max(business_date) from synth_mart.cust_retention_scoring
                                                         where business_date < '{date}')
                                  group by risk_flag""").collect()
        prev = {r["risk_flag"]: r["cnt"] for r in prev}
        print("risk mix previous run", prev)
        for k in ["High", "Moderate", "Low"]:
            a, b = current.get(k, 0), prev.get(k, 0)
            if b and abs(a - b) / float(b) > 0.25:
                print("WARNING: %s risk count moved more than 25%% (%s -> %s)" % (k, b, a))
        return current

    def score_set_batches(self, date, batch=8):
        t0 = time.time()
        Score = self.get_scoring_set(date)
        print("scoring set built in %.1f min" % ((time.time() - t0) / 60))

        score_v = self.preprocess(Score)
        predictions, Model = self.score_model(score_v, date)
        print("scored in %.1f min" % ((time.time() - t0) / 60))
        # self.check_scores(predictions, date)   # run by hand from the workbench, too slow in the job

        # Low risk customers get no reasons, write them straight to the shap table
        no_shap = predictions.filter(F.col("risk_flag") == 'Low').select(
            "cust_key", "prediction", F.col("prob1").alias("probability"), "risk_flag")
        no_shap = (no_shap.withColumn("reason1", F.lit(None).cast(StringType()))
                          .withColumn("reason2", F.lit(None).cast(StringType()))
                          .withColumn("reason3", F.lit(None).cast(StringType()))
                          .withColumn("friendly_reason", F.lit(None).cast(StringType()))
                          .withColumn("business_date", F.lit(date).cast("string")))
        schema_config = get_schema(schema_pkg, "scoreschema.yml")
        write_hive_table_from_schema(no_shap, 'synth_mart', 'cust_retention_score_shap', schema_config, "overwrite")

        score_v = score_v.select('features', 'cust_key')
        score_v = score_v.join(predictions, score_v.cust_key == predictions.cust_key, "inner").drop(
            predictions.cust_key)
        score_v = score_v.filter(F.col("risk_flag") != 'Low')
        score_v = score_v.withColumn("id", F.monotonically_increasing_id())
        score_v = score_v.withColumn("id_tmp", F.col("id") % batch)
        score_v = score_v.orderBy("id_tmp")

        for i in range(batch):
            cnt = score_v.filter(F.col("id_tmp") == i).count()
            print(cnt)
            if cnt == 0:
                break
            else:
                self.run_shap(score_v.filter(F.col("id_tmp") == i), Model, date)
                print("completed batch: " + str(i))

        print("total time %.1f min" % ((time.time() - t0) / 60))

    # older single pass version, ran out of driver memory on the full population
    # def score_set(self, date):
    #     Score = self.get_scoring_set(date)
    #     score_v = self.preprocess(Score)
    #     predictions, Model = self.score_model(score_v, date)
    #     score_v = score_v.select('features', 'cust_key').join(predictions, 'cust_key', 'inner')
    #     self.run_shap(score_v, Model, date)


if __name__ == "__main__":
    schema_config = get_schema(schema_pkg, "scoreschema.yml")
    env = get_datalake_env(return_test_as_dr=True)
    apply_hive(schema_config, env)

    today = datetime.date.today()
    score_day = (today.replace(day=1) - datetime.timedelta(days=1)).strftime("%Y-%m-%d")
    # score_day = "2025-06-30"
    print("score day:", score_day)
    score_pipeline().score_set_batches(date=score_day)
