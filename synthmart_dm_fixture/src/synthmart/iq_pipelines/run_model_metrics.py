import os
import sys
import time

import pandas as pd
from pyspark.sql import DataFrame as DF, SparkSession
import pyspark.sql.functions as F

from sparkprofile.create_spark_instance import generate_spark_instance
from synthmart.data_engineering.utils import write_data_to_db_env, execute_stored_proc_env
from synthmart.iq_pipelines.schema_constants import AUD_MODEL_METRICS, IQ_MODEL_METRICS_COLS, IQ_TABLE_MAP


# Model metrics -> IQ_ModelMetrics (model governance screen)
# The table is tiny (a few hundred rows per run) so the checks run in pandas.

REQUIRED_METRICS = ["auc", "precision", "recall", "f1", "accuracy"]
METRIC_RANGES = {"auc": (0.5, 1.0), "precision": (0.0, 1.0), "recall": (0.0, 1.0), "f1": (0.0, 1.0),
                 "accuracy": (0.0, 1.0)}


def pandas_checks(pdf: pd.DataFrame) -> list:
    problems = []
    for (model_nm, version), grp in pdf.groupby(["model_nm", "model_version"]):
        have = set(grp["metric_nm"].str.lower())
        missing = [m for m in REQUIRED_METRICS if m not in have]
        if missing:
            problems.append("%s %s missing %s" % (model_nm, version, missing))
        for _, r in grp.iterrows():
            lo_hi = METRIC_RANGES.get(str(r["metric_nm"]).lower())
            if lo_hi and not (lo_hi[0] <= r["metric_val"] <= lo_hi[1]):
                problems.append("%s %s %s=%s out of range" % (model_nm, version, r["metric_nm"], r["metric_val"]))
    return problems


def compare_versions(pdf: pd.DataFrame) -> pd.DataFrame:
    # auc per model version side by side, printed so the governance mail can quote it
    auc = pdf[pdf["metric_nm"].str.lower() == "auc"]
    if auc.empty:
        print("no auc rows")
        return auc
    wide = auc.pivot_table(index="model_nm", columns="model_version", values="metric_val", aggfunc="max")
    print(wide.round(4).to_string())
    return wide


# def plot_metrics(pdf):
#     import matplotlib.pyplot as plt
#     pdf.pivot_table(index="metric_nm", columns="model_nm", values="metric_val").plot(kind="bar")
#     plt.savefig("output/plots/model_metrics.png")


def previous_run_delta(spark: SparkSession, run_date: str) -> None:
    # auc change vs the previous run for each model
    prev = (spark.table(AUD_MODEL_METRICS)
            .where((F.col("run_date") < run_date) & (F.lower("metric_nm") == "auc"))
            .agg(F.max("run_date").alias("rd")).first()["rd"])
    if prev is None:
        print("no previous run to compare")
        return
    print("previous metrics run:", prev)


def main(spark: SparkSession, run_date: str = None):
    home_path = "/home/workbench"
    environment = os.getenv("SQL_ENVIRONMENT", "dev")
    iq_table, proc = IQ_TABLE_MAP[AUD_MODEL_METRICS]

    mm = spark.sql("SELECT model_nm, model_version, metric_nm, metric_val, run_date FROM SYNTH_AUDIT.aud_model_metrics")
    run_date = run_date or mm.agg(F.max("run_date")).first()[0]
    mm = mm.where(F.col("run_date") == run_date)

    pdf = mm.toPandas()
    print("metrics rows:", len(pdf))
    probs = pandas_checks(pdf)
    for p in probs:
        print("PROBLEM:", p)
    assert not probs, "model metrics failed checks"
    compare_versions(pdf)
    previous_run_delta(spark, run_date)

    # print(pdf.pivot_table(index="model_nm", columns="metric_nm", values="metric_val"))

    pdf["metric_val"] = pdf["metric_val"].round(6)
    out = spark.createDataFrame(pdf[IQ_MODEL_METRICS_COLS])
    write_data_to_db_env(out, iq_table, environment, home_path)
    execute_stored_proc_env(proc, environment, home_path, params=[run_date])


if __name__ == "__main__":
    spark = generate_spark_instance(total_memory=20, total_vcpu=1)
    main(spark, sys.argv[1] if len(sys.argv) > 1 else None)
    spark.stop()
