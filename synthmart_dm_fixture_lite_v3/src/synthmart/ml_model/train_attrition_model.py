#####################################################################################################
# Attrition model - training
#
# Reads the MODEL_INPUT parquet (one folder per run date) plus the DELTA parquet, builds the
# pyspark.ml pipeline (indexers -> one hot -> assembler -> chi-sq selector -> classifier) and fits a
# RandomForest (champion) and a GBT (challenger). Saves:
#   /tables/SYNTH_MART/ATTRITION/ModelObj/pipeline_<run_date>
#   /tables/SYNTH_MART/ATTRITION/ModelObj/model_rfc<run_date>
#   /tables/SYNTH_MART/ATTRITION/ModelObj/model_gbt<run_date>
# Plots go to output/plots, metric csv files to output/metrics.
#
# --job spark   : the pyspark.ml champion / challenger (default)
# --job sklearn : sklearn RF on the 10 sklearn_feature_cols -> models/attrition_rf_v3.pkl (SHAP needs it)
# --job tune    : GBT CrossValidator grid + sklearn manual grid -> output/tuning (run by hand, not in Oozie)
# --job all     : spark then sklearn
#
# History
#   2023-11  first version (RF only, 40 features)
#   2024-06  added GBT challenger, chi-sq selector
#   2025-02  per segment models for the review (not used in scoring)
#   2025-07  moved to the 2025 dates, v3.2
#   2025-08  training/train_sklearn_rf.py and tuning/hyperparameter_search.py merged in here
#####################################################################################################
import os, copy, time
import sys
import json
import math
import pickle
import argparse
import itertools
import warnings
from datetime import datetime

import numpy as np
import pandas as pd

from pyspark.sql import DataFrame as DF, SparkSession
import pyspark.sql.functions as F
from pyspark.sql.types import *
from pyspark.sql.window import Window

from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.feature import StringIndexer, VectorAssembler, ChiSqSelector
try:
    from pyspark.ml.feature import OneHotEncoderEstimator          # Spark 2.x (the CDH cluster)
except ImportError:
    from pyspark.ml.feature import OneHotEncoder as OneHotEncoderEstimator   # Spark 3 renamed it
from pyspark.ml.classification import GBTClassifier, RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator, MulticlassClassificationEvaluator
from pyspark.ml.tuning import ParamGridBuilder, CrossValidator

try:
    from sklearn.ensemble import RandomForestClassifier as SkRandomForestClassifier
    from sklearn.model_selection import train_test_split, StratifiedKFold
    from sklearn.metrics import (
        roc_curve,
        roc_auc_score,
        classification_report,
        confusion_matrix,
        accuracy_score,
        precision_score,
        recall_score,
        f1_score,
        average_precision_score,
    )
except ImportError:  # sklearn is only on the edge node image, the spark job does not need it
    SkRandomForestClassifier = None

try:
    import joblib
except ImportError:
    joblib = None

try:
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
except ImportError:
    plt = None

from synthmart.ml_model import config
from synthmart.ml_model.config import spark_model_config
from synthmart.ml_model.ml_utils import session_init
from synthmart.ml_model.ml_utils import ks_statistic, lift_table, gini_from_auc, safe_div
from synthmart.ml_model.ml_utils import save_feature_importance, save_roc_curve, save_lift_chart, save_gains_chart
from synthmart.ml_model.ml_utils import save_confusion_matrix, save_histogram
from synthmart.ml_model.ml_utils import register_model, spark_model_dir, save_sklearn_model
from synthmart.ml_model.ml_utils import to_period, model_input_path, delta_path, probability_of_one
import os  # noqa

warnings.filterwarnings("ignore", category=FutureWarning)

# Creating variables
data_mart_name = config.data_mart_name
cfg = spark_model_config
LABEL = cfg.label_col
KEY = cfg.key_col
SEED = config.SEED
PLOT_DIR = cfg.plot_dir
METRIC_DIR = "output/metrics"
TRAIN_FRACTION = 0.7
NEG_POS_RATIO = 4.0          # downsample non-attriters to 4:1
MIN_SEGMENT_ROWS = 20000
MAX_CATEGORIES = 50
DEBUG = os.getenv("SYNTH_DEBUG", "0") == "1"

# old params, before the 2024 tuning run
# RF_PARAMS = {"numTrees": 100, "maxDepth": 6, "maxBins": 32}
# GBT_PARAMS = {"maxIter": 40, "maxDepth": 4, "stepSize": 0.1}
RF_PARAMS = dict(cfg.rf_params)
GBT_PARAMS = dict(cfg.gbt_params)

# segments trained separately for the model review
SEGMENT_COL = "segment_cd"
# SEGMENTS = ["MASS", "AFFLUENT", "PB", "SB"]

# sklearn RF (SHAP explainer model)
SK_FEATURES = list(cfg.sklearn_feature_cols)
MODEL_FILE = cfg.sklearn_model_file          # models/attrition_rf_v3.pkl
# MODEL_FILE = "models/attrition_rf_v2.pkl"
MAX_ROWS = 3000000          # driver has 64g, 3M x 12 floats is fine
TEST_SIZE = 0.25
SK_RF_KWARGS = dict(
    n_estimators=300,
    max_depth=10,
    min_samples_leaf=50,
    max_features="sqrt",
    class_weight="balanced_subsample",
    n_jobs=-1,
    random_state=SEED,
)
# SK_RF_KWARGS_V2 = dict(n_estimators=150, max_depth=8, min_samples_leaf=100, n_jobs=8)

# tuning grids (was tuning/param_grids.py)
TUNING_DIR = "output/tuning"
GBT_GRID = {
    "maxDepth": [3, 5, 7],
    "maxIter": [40, 60],
    "stepSize": [0.05, 0.1],
    "subsamplingRate": [0.8],
}

# GBT_GRID_FULL = {
#     "maxDepth": [3, 4, 5, 6, 7, 8],
#     "maxIter": [20, 40, 60, 80, 100],
#     "stepSize": [0.01, 0.05, 0.1, 0.2],
#     "subsamplingRate": [0.6, 0.8, 1.0],
# }
# -> 360 fits x 3 folds, ran for 31 hours, never again

SK_RF_GRID = {
    "n_estimators": [150, 300],
    "max_depth": [8, 10, 12],
    "min_samples_leaf": [25, 50, 100],
    "max_features": ["sqrt", 0.3],
}

CV_FOLDS = 3
PARALLELISM = 4
TUNING_SAMPLE_FRACTION = 0.25
PRIMARY_METRIC = "areaUnderROC"
# RF_GRID = {"numTrees": [100, 200, 300], "maxDepth": [6, 8, 10], "minInstancesPerNode": [10, 25, 50]}   # never run


#####################################################################################################
# reading
#####################################################################################################

def read_model_input(dates):
    """Reads and unions the MODEL_INPUT parquet for the given run dates.

    Args:
        dates (list): Run dates yyyy-mm-dd.

    Returns:
        DataFrame: Model input rows with a non-null label.
    """
    frames = []

    for dt in dates:

        period = to_period(dt)

        path = model_input_path(dt, period)

        print("reading", path)

        df = session_init().read.parquet(path).where(F.col("period") == period)

        # old folders have attrition_flag as int
        if dict(df.dtypes).get(LABEL) != "tinyint":
            df = df.withColumn(LABEL, F.col(LABEL).cast(ByteType()))

        frames.append(df)

    out = frames[0]

    for f in frames[1:]:
        out = out.unionByName(f)

    out = out.where(F.col(LABEL).isNotNull())

    return out


def read_delta_wide(dates):
    # pivot the long delta table back to <feature>_d1 columns
    frames = []
    for dt in dates:
        period = to_period(dt)
        try:
            d = session_init().read.parquet(delta_path(dt, period)).where(F.col("period") == period)
        except Exception as e:
            print("no delta parquet for", dt, "->", str(e)[:80])
            continue
        frames.append(d)
    if not frames:
        return None
    long_df = frames[0]
    for f in frames[1:]:
        long_df = long_df.unionByName(f)
    wide = (long_df.groupBy(KEY, "period")
                   .pivot("feature_nm", cfg.delta_source_cols)
                   .agg(F.first("delta_abs")))
    for c in cfg.delta_source_cols:
        wide = wide.withColumnRenamed(c, c + "_d1")
    return wide


def read_from_hive_fallback(spark, dates):
    # used when the parquet folders were cleaned up by the retention job
    periods = ",".join(["'" + to_period(d) + "'" for d in dates])
    return spark.sql(f"""
        SELECT *
        FROM SYNTH_FEATURES.ftr_model_input
        WHERE period IN ({periods})
          AND attrition_flag IS NOT NULL
    """)


def load_training_frame(spark, dates):

    try:
        base = read_model_input(dates)
    except Exception as e:
        print("eeeee parquet read failed, using hive", e)
        base = read_from_hive_fallback(spark, dates)

    delta = read_delta_wide(dates)

    if delta is not None:
        base = base.join(delta, on=[KEY, "period"], how="left")

    # decimals -> double (VectorAssembler does not take DecimalType)
    for field in base.schema.fields:
        if isinstance(field.dataType, DecimalType):
            base = base.withColumn(field.name, F.col(field.name).cast(DoubleType()))

    base = base.repartition(200, KEY)

    base = base.cache()

    print("training frame rows:", base.count())

    return base


#####################################################################################################
# features
#####################################################################################################

def resolve_feature_columns(df):
    # config lists 100+ features, only use the ones in the frame
    numeric = [c for c in cfg.feature_cols if c in df.columns and c not in cfg.categorical_cols]
    categorical = [c for c in cfg.categorical_cols if c in df.columns]
    missing = [c for c in cfg.feature_cols if c not in df.columns]
    print("numeric features:", len(numeric), "categorical:", len(categorical), "missing from frame:", len(missing))
    if DEBUG:
        print("missing:", missing)
    return numeric, categorical


def drop_constant_columns(df, cols):
    # columns with one distinct value break the chi-sq selector
    exprs = [F.countDistinct(F.col(c)).alias(c) for c in cols]
    counts = df.agg(*exprs).first().asDict()
    keep = [c for c in cols if counts.get(c, 0) > 1]
    dropped = sorted(set(cols) - set(keep))
    if dropped:
        print("dropping constant columns:", dropped)
    return keep


def fill_numeric_nulls(df, cols):
    # trees can not take nulls in the vector; -999 keeps "missing" separate
    return df.fillna(-999.0, subset=cols)


#####################################################################################################
# sampling
#####################################################################################################

def class_balance(df):
    r = df.agg(F.sum(F.when(F.col(LABEL) == 1, 1).otherwise(0)).alias("pos"),
               F.sum(F.when(F.col(LABEL) == 0, 1).otherwise(0)).alias("neg")).first()
    pos = int(r["pos"] or 0)
    neg = int(r["neg"] or 0)
    counts = {1: pos, 0: neg}
    print("label counts:", counts, "rate=%.4f" % safe_div(pos, pos + neg))
    return pos, neg


def downsample(df, pos, neg, ratio=NEG_POS_RATIO):
    if pos == 0:
        raise ValueError("no positive labels in the training frame")
    frac = min(1.0, ratio * pos / float(max(neg, 1)))
    print("negative sampling fraction %.4f" % frac)
    return df.sampleBy(LABEL, fractions={0: frac, 1: 1.0}, seed=SEED)


def split_train_test(df):
    # stratified by label: split each class then union
    pos = df.where(F.col(LABEL) == 1)
    neg = df.where(F.col(LABEL) == 0)
    p_tr, p_te = pos.randomSplit([TRAIN_FRACTION, 1 - TRAIN_FRACTION], seed=SEED)
    n_tr, n_te = neg.randomSplit([TRAIN_FRACTION, 1 - TRAIN_FRACTION], seed=SEED)
    train = p_tr.unionByName(n_tr)
    test = p_te.unionByName(n_te)
    return train, test


def out_of_time_split(df, holdout_periods):
    oot = df.where(F.col("period").isin(holdout_periods))
    intime = df.where(~F.col("period").isin(holdout_periods))
    return intime, oot


#####################################################################################################
# pipeline
#####################################################################################################

def build_feature_stages(numeric_cols, categorical_cols, top_k=None):
    """Indexer / one-hot / assembler / selector stages.

    Args:
        numeric_cols (list): Numeric feature names.
        categorical_cols (list): String feature names.
        top_k (int): Number of features the chi-sq selector keeps.

    Returns:
        tuple: (stages list, assembler input column names)
    """
    top_k = top_k or cfg.chisq_top_features

    indexers = [
        StringIndexer(inputCol=c, outputCol=c + "_idx", handleInvalid="keep")
        for c in categorical_cols
    ]

    encoder = OneHotEncoderEstimator(
        inputCols=[c + "_idx" for c in categorical_cols],
        outputCols=[c + "_ohe" for c in categorical_cols],
        handleInvalid="keep",
    )

    assembler_inputs = numeric_cols + [c + "_ohe" for c in categorical_cols]

    assembler = VectorAssembler(inputCols=assembler_inputs, outputCol="features_raw", handleInvalid="keep")

    selector = ChiSqSelector(
        numTopFeatures=top_k,
        featuresCol="features_raw",
        outputCol="features",
        labelCol=LABEL,
    )

    stages = indexers + [encoder, assembler, selector]

    return stages, assembler_inputs


def build_classifiers(rf_params=None, gbt_params=None):

    rf_params = rf_params or RF_PARAMS
    gbt_params = gbt_params or GBT_PARAMS

    rf = RandomForestClassifier(
        labelCol=LABEL,
        featuresCol="features",
        probabilityCol="probability",
        seed=SEED,
        **rf_params
    )

    gbt = GBTClassifier(
        labelCol=LABEL,
        featuresCol="features",
        seed=SEED,
        **gbt_params
    )

    # lr = LogisticRegression(labelCol=LABEL, featuresCol="features", maxIter=50, regParam=0.01)
    # lr was 0.03 AUC below RF in 2024-06, dropped

    return {"rfc": rf, "gbt": gbt}


def build_evaluators():
    # shared with tuning.hyperparameter_search
    auc_eval = BinaryClassificationEvaluator(labelCol=LABEL, rawPredictionCol="rawPrediction", metricName="areaUnderROC")
    mc_eval = MulticlassClassificationEvaluator(labelCol=LABEL, predictionCol="prediction", metricName="f1")
    return auc_eval, mc_eval


def make_pipeline(stages, clf):
    return Pipeline(stages=list(stages) + [clf])


def fit_pipeline(pipeline, train):
    t0 = time.time()
    model = pipeline.fit(train)
    print("fit took %.1f min" % ((time.time() - t0) / 60.0))
    return model


#####################################################################################################
# evaluation
#####################################################################################################

def evaluate_model(model, test, name, auc_eval, mc_eval):

    pred = model.transform(test)

    pred = pred.cache()

    metrics = {"model_nm": name}

    metrics["auc"] = auc_eval.evaluate(pred)

    metrics["pr_auc"] = auc_eval.evaluate(pred, {auc_eval.metricName: "areaUnderPR"})

    for m in ["f1", "accuracy", "weightedPrecision", "weightedRecall"]:
        metrics[m] = mc_eval.evaluate(pred, {mc_eval.metricName: m})

    metrics["gini"] = gini_from_auc(metrics["auc"])

    # confusion matrix from spark
    cm = pred.groupBy(LABEL, "prediction").count().collect()
    for r in cm:
        metrics["cm_%d_%d" % (int(r[LABEL]), int(r["prediction"]))] = int(r["count"])

    print(json.dumps(metrics, indent=1, default=str))

    return metrics, pred


def spark_lift_by_decile(pred, n=10):
    w = Window.orderBy(F.col("p1").desc())
    dec = pred.withColumn("decile", F.ntile(n).over(w))
    tbl = (dec.groupBy("decile")
              .agg(F.count(F.lit(1)).alias("cust_cnt"),
                   F.sum(F.col(LABEL)).alias("attr_cnt"),
                   F.min("p1").alias("min_p"),
                   F.max("p1").alias("max_p"))
              .orderBy("decile"))
    return tbl


def sample_for_plots(pred, max_rows=200000):
    n = pred.count()
    frac = min(1.0, float(max_rows) / max(n, 1))
    pdf = pred.select(F.col(LABEL).alias("y"), F.col("p1").alias("p")).sample(False, frac, seed=SEED).toPandas()
    return pdf


def roc_and_ks(pdf, name):
    fpr, tpr, _ = roc_curve(pdf["y"], pdf["p"])
    auc = roc_auc_score(pdf["y"], pdf["p"])
    ks = ks_statistic(pdf["y"], pdf["p"])
    save_roc_curve(fpr, tpr, auc, os.path.join(PLOT_DIR, "roc_%s.png" % name), label=name)
    lt = lift_table(pdf["y"], pdf["p"])
    save_lift_chart(lt, os.path.join(PLOT_DIR, "lift_%s.png" % name), title="Lift - " + name)
    print("pandas auc=%.4f ks=%.4f" % (auc, ks))
    return auc, ks, lt


def feature_names_after_selector(model, assembler_inputs, df):
    # map the selector indices back to names (one-hot columns expand to n levels)
    names = []
    for c in assembler_inputs:
        if c.endswith("_ohe"):
            base = c[:-4]
            meta = df.schema[c].metadata if c in df.columns else {}
            n_levels = len(meta.get("ml_attr", {}).get("attrs", {}).get("binary", [])) or 1
            names.extend(["%s=%d" % (base, i) for i in range(n_levels)])
        else:
            names.append(c)
    selector_model = [s for s in model.stages if s.__class__.__name__ == "ChiSqSelectorModel"][0]
    return [names[i] if i < len(names) else "f%d" % i for i in selector_model.selectedFeatures]


def plot_importances(model, assembler_inputs, transformed, name):
    clf_model = model.stages[-1]
    imps = clf_model.featureImportances.toArray()
    names = feature_names_after_selector(model, assembler_inputs, transformed)
    names = names[: len(imps)]
    path = os.path.join(PLOT_DIR, "importance_%s.png" % name)
    save_feature_importance(names, list(imps), path, title="Feature importance - " + name)
    imp_df = pd.DataFrame({"feature": names, "importance": imps[: len(names)]}).sort_values("importance", ascending=False)
    os.makedirs(METRIC_DIR, exist_ok=True)
    imp_df.to_csv(os.path.join(METRIC_DIR, "importance_%s.csv" % name), index=False)
    print(imp_df.head(20))
    return imp_df


def plot_score_distribution(pdf, name):
    path = os.path.join(PLOT_DIR, "score_dist_%s.png" % name)
    return save_histogram({"retained": pdf.loc[pdf["y"] == 0, "p"], "attrited": pdf.loc[pdf["y"] == 1, "p"]},
                          path, title="Score distribution - " + name)


#####################################################################################################
# metric tables
#####################################################################################################

#####################################################################################################
# metric tables
#####################################################################################################

def metrics_to_frame(spark, metrics_list, run_date):
    rows = []
    for m in metrics_list:
        for k, v in m.items():
            if k == "model_nm" or v is None:
                continue
            rows.append((m["model_nm"], cfg.model_version, k, float(v), run_date))
    schema = StructType([
        StructField("model_nm", StringType()),
        StructField("model_version", StringType()),
        StructField("metric_nm", StringType()),
        StructField("metric_val", DoubleType()),
        StructField("run_date", StringType()),
    ])
    return spark.createDataFrame(rows, schema)


def compare_models_sql(spark, metric_df):
    metric_df.createOrReplaceTempView("train_metrics")
    cmp = spark.sql("""
        SELECT metric_nm,
               max(CASE WHEN model_nm = 'rfc' THEN metric_val END) AS rfc,
               max(CASE WHEN model_nm = 'gbt' THEN metric_val END) AS gbt,
               max(CASE WHEN model_nm = 'rfc' THEN metric_val END)
                 - max(CASE WHEN model_nm = 'gbt' THEN metric_val END) AS rfc_minus_gbt
        FROM train_metrics
        WHERE metric_nm IN ('auc', 'pr_auc', 'f1', 'gini', 'ks', 'accuracy')
        GROUP BY metric_nm
        ORDER BY metric_nm
    """)
    cmp.show(20, False)
    return cmp


def champion_check(spark, run_date, new_auc, test, auc_eval):
    # AUC of the currently promoted pipeline on the same test customers, read before save_models overwrites it
    # (used to come from the score history table; training now runs before scoring in the workflow)
    try:
        current = PipelineModel.load(cfg.pipeline_path)
    except Exception as e:
        print("no promoted pipeline at %s, new model is champion (%s)" % (cfg.pipeline_path, str(e)[:80]))
        return True
    try:
        old_auc = auc_eval.evaluate(current.transform(test))
    except Exception as e:
        # feature list changed since the last promotion -> the old pipeline can not score the new frame
        print("promoted pipeline could not score the test frame:", str(e)[:120])
        return True
    print("promoted model AUC on test customers %.4f, new %.4f" % (old_auc, new_auc))
    return new_auc >= old_auc - 0.005


def label_rate_by_period(spark, df):
    # label rate by month and segment - the 2025-03 month had a data issue, check it stays in line
    return (df.groupBy("period", SEGMENT_COL)
              .agg(F.count(F.lit(1)).alias("n"),
                   F.avg(LABEL).alias("attr_rate"),
                   F.sum(LABEL).alias("attr_cnt"))
              .orderBy("period", SEGMENT_COL))


def save_metric_csv(metrics_list, name):
    os.makedirs(METRIC_DIR, exist_ok=True)
    out = os.path.join(METRIC_DIR, name + ".csv")
    pd.DataFrame(metrics_list).to_csv(out, index=False)
    print("metrics ->", out)
    return out


#####################################################################################################
# saving
#####################################################################################################

def save_models(models, run_date):
    """Saves the fitted pipelines and the bare classifier stages.

    Args:
        models (dict): name -> PipelineModel.
        run_date (str): Run date used in the folder names.

    Returns:
        dict: name -> path written.
    """
    paths = {}

    pipeline_path = cfg.pipeline_path if run_date == cfg.scoring_date else spark_model_dir("pipeline", run_date)
    rfc_path = cfg.model_path if run_date == cfg.scoring_date else spark_model_dir("rfc", run_date)
    gbt_path = cfg.gbt_model_path if run_date == cfg.scoring_date else spark_model_dir("gbt", run_date)

    rf_pipe = models["rfc"]
    rf_pipe.write().overwrite().save(pipeline_path)
    paths["pipeline"] = pipeline_path

    # bare classifier, scoring loads it with RandomForestClassificationModel.load
    rf_pipe.stages[-1].write().overwrite().save(rfc_path)
    paths["rfc"] = rfc_path

    if "gbt" in models:
        models["gbt"].stages[-1].save(gbt_path)
        paths["gbt"] = gbt_path

    for k, v in paths.items():
        print("saved", k, "->", v)

    return paths


def write_training_manifest(paths, metrics_list, numeric_cols, categorical_cols, run_date):
    manifest = {
        "run_date": run_date,
        "model_version": cfg.model_version,
        "paths": paths,
        "numeric_cols": numeric_cols,
        "categorical_cols": categorical_cols,
        "metrics": metrics_list,
        "created": datetime.now().isoformat(),
    }
    os.makedirs(METRIC_DIR, exist_ok=True)
    out = os.path.join(METRIC_DIR, "manifest_%s.json" % run_date)
    with open(out, "w") as fh:
        json.dump(manifest, fh, indent=1, default=str)
    return out


#####################################################################################################
# main
#####################################################################################################

def run_spark_training(spark: SparkSession, run_date=None, train_dates=None, holdout_dates=None, segments=True):

    run_date = run_date or cfg.scoring_date
    train_dates = train_dates or list(cfg.training_dates)
    holdout_dates = holdout_dates or list(cfg.holdout_dates)

    # spark.conf.set("spark.sql.shuffle.partitions", "600")    # set in the oozie spark-opts now
    log_spark_settings(spark)

    print("training dates", train_dates, "holdout", holdout_dates)

    df = load_training_frame(spark, train_dates + holdout_dates)

    numeric_cols, categorical_cols = resolve_feature_columns(df)

    numeric_cols = drop_constant_columns(df, numeric_cols)
    # label_leakage_check(df, numeric_cols[:50])    # corr per column, 20 min - run by hand when features change

    df = fill_numeric_nulls(df, numeric_cols)

    # out of time holdout first, then a stratified split of the in-time months
    intime, oot = out_of_time_split(df, [to_period(d) for d in holdout_dates])

    label_rate_by_period(spark, df).show(50, False)

    pos, neg = class_balance(intime)

    intime = downsample(intime, pos, neg)

    train, test = split_train_test(intime)

    train = train.cache()
    test = test.cache()

    print("train", train.count(), "test", test.count(), "oot", oot.count())

    stages, assembler_inputs = build_feature_stages(numeric_cols, categorical_cols)

    classifiers = build_classifiers()

    auc_eval, mc_eval = build_evaluators()

    models = {}
    metrics_list = []
    t_start = time.time()

    for name, clf in classifiers.items():

        print("=" * 30, name, "=" * 30)

        model = fit_pipeline(make_pipeline(stages, clf), train)

        models[name] = model

        m, pred = evaluate_model(model, test, name, auc_eval, mc_eval)

        pred = probability_of_one(pred)

        pdf = sample_for_plots(pred)

        auc_pd, ks, lt = roc_and_ks(pdf, name)

        m["ks"] = ks
        gains_from_lift(lt, name)

        plot_score_distribution(pdf, name)

        # thr = threshold_table(pdf)    # cut-off table moved to the retention team's notebook

        spark_lift_by_decile(pred).show(10, False)

        # out of time
        m_oot, _ = evaluate_model(model, oot, name + "_oot", auc_eval, mc_eval)
        m["oot_auc"] = m_oot["auc"]

        metrics_list.append(m)
        print("eeeee %s done, %.1f min so far" % (name, (time.time() - t_start) / 60.0))

        try:
            plot_importances(model, assembler_inputs, model.transform(test.limit(1000)), name)
        except Exception as e:
            print("importance plot failed", e)

        pred.unpersist()

    metric_df = metrics_to_frame(spark, metrics_list, run_date)

    compare_models_sql(spark, metric_df)

    save_metric_csv(metrics_list, "train_metrics_" + run_date)

    rf_auc = [m for m in metrics_list if m["model_nm"] == "rfc"][0]["auc"]

    is_champion = champion_check(spark, run_date, rf_auc, test, auc_eval)

    print("is champion:", is_champion)

    # if segments:
    #     seg_results = train_per_segment(train, test, stages, numeric_cols, auc_eval, mc_eval)
    #     segment_results_table(seg_results)
    # per segment review models were dropped from the monthly run in 2025-08 (MRM only asked once)

    if is_champion or os.getenv("SYNTH_FORCE_SAVE", "0") == "1":
        paths = save_models(models, run_date)
        register_model(cfg.model_nm, cfg.model_version, paths["rfc"], {"auc": rf_auc})
    else:
        paths = {}
        print("eeeee new model not saved (worse than champion)")

    write_training_manifest(paths, metrics_list, numeric_cols, categorical_cols, run_date)
    for m in metrics_list:
        print("%-10s auc=%.4f f1=%.4f oot_auc=%s" % (m["model_nm"], m.get("auc", 0), m.get("f1", 0), m.get("oot_auc")))

    train.unpersist()
    test.unpersist()
    df.unpersist()

    return models, metrics_list


#####################################################################################################
# extra diagnostics for the model review pack
#####################################################################################################

#####################################################################################################
# old experiments - kept for the model documentation, do not delete (MRM asked for the history)
#####################################################################################################

# ---- 2024-06 logistic regression challenger ----------------------------------------------------------
# from pyspark.ml.classification import LogisticRegression
# from pyspark.ml.feature import StandardScaler
# scaler = StandardScaler(inputCol="features", outputCol="features_scaled", withMean=True, withStd=True)
# lr = LogisticRegression(labelCol=LABEL, featuresCol="features_scaled", maxIter=100, regParam=0.01,
#                         elasticNetParam=0.5)
# lr_model = Pipeline(stages=stages + [scaler, lr]).fit(train)
# print("lr auc", auc_eval.evaluate(lr_model.transform(test)))   # 0.741
# print(lr_model.stages[-1].coefficients)

# ---- 2025-02 extra trees style: RF with featureSubsetStrategy=all, subsamplingRate=1 -------------------
# rf_all = RandomForestClassifier(labelCol=LABEL, featuresCol="features", featureSubsetStrategy="all",
#                                 subsamplingRate=1.0, numTrees=200, maxDepth=10)
# overfit badly: train auc 0.93, test auc 0.77

# ---- 2025-05 tried to persist the transformed train frame to avoid recomputing the one hot ----------
# train_t = Pipeline(stages=stages).fit(train).transform(train).select(LABEL, "features")
# train_t.write.mode("overwrite").parquet("/tables/SYNTH_MART/ATTRITION/tmp/train_t_" + run_date)
# train_t = spark.read.parquet("/tables/SYNTH_MART/ATTRITION/tmp/train_t_" + run_date)
# -> saved 12 minutes but the folder was never cleaned up, removed again


def log_spark_settings(spark):
    # printed at the top of every training log so the run can be reproduced
    keys = ["spark.executor.memory", "spark.executor.cores", "spark.executor.instances",
            "spark.sql.shuffle.partitions", "spark.driver.memory", "spark.kryoserializer.buffer.max"]
    conf = dict(spark.sparkContext.getConf().getAll())
    for k in keys:
        print("%-40s %s" % (k, conf.get(k, "<default>")))
    print("spark version", spark.version, "python", sys.version.split()[0])


def gains_from_lift(lt, name):
    if lt is None or not len(lt):
        return None
    return save_gains_chart(list(lt["cum_capture"]), os.path.join(PLOT_DIR, "gains_%s.png" % name), "Gains - " + name)


# ---- 2025-07 dropping the region one-hot (fairness review) -------------------------------------
# cfg.categorical_cols = ["segment_cd", "engagement_band"]
# auc 0.7831 -> 0.7826, region kept out of the v3.3 candidate
# print("eeeee region dropped")


#####################################################################################################
# sklearn RF (was training/train_sklearn_rf.py)
# The Spark model is the one that scores the full base; this one exists because SHAP (TreeExplainer)
# needs a sklearn tree model. Trained on the 10 sklearn_feature_cols only.
#####################################################################################################

def read_training_rows(spark, dates):
    frames = []
    for dt in dates:
        df = session_init().read.parquet(model_input_path(dt, to_period(dt))).where(F.col("period") == to_period(dt))
        frames.append(df)
    df = frames[0]
    for f in frames[1:]:
        df = df.unionByName(f)
    return df.where(F.col(LABEL).isNotNull())


def add_delta_columns(spark, df, dates):
    # the 3 *_d1 columns come from the long delta table
    periods = ", ".join(["'%s'" % to_period(d) for d in dates])
    delta = spark.sql(f"""
        SELECT cust_id, period,
               max(CASE WHEN feature_nm = 'total_bal' THEN delta_abs END) AS total_bal_d1,
               max(CASE WHEN feature_nm = 'product_cnt' THEN delta_abs END) AS product_cnt_d1,
               max(CASE WHEN feature_nm = 'utilization_pct' THEN delta_abs END) AS utilization_pct_d1
        FROM SYNTH_FEATURES.ftr_delta_features
        WHERE period IN ({periods})
        GROUP BY cust_id, period
    """)
    return df.join(delta, [KEY, "period"], "left")


def hive_fallback(spark, dates):
    periods = ", ".join(["'%s'" % to_period(d) for d in dates])
    return spark.sql("SELECT * FROM SYNTH_FEATURES.ftr_model_input WHERE attrition_flag IS NOT NULL AND period IN (" + periods + ")")


def to_float_frame(df: DF) -> DF:
    # float32 halves the driver memory for toPandas
    sel = [F.col(KEY), F.col("period"), F.col(LABEL)]
    for c in SK_FEATURES:
        sel.append(F.col(c).cast("float").alias(c) if c in df.columns else F.lit(None).cast("double").alias(c))
    return df.select(*sel)


def spark_to_pandas(spark, df: DF) -> pd.DataFrame:
    n = df.count()
    print("rows to pull to the driver:", n)
    if n > MAX_ROWS:
        frac = float(MAX_ROWS) / n
        print("sampling %.3f of the rows" % frac)
        df = df.sampleBy(LABEL, fractions={0: frac, 1: min(1.0, frac * 3)}, seed=SEED)
    spark.conf.set("spark.sql.execution.arrow.enabled", "true")
    t0 = time.time()
    pdf = df.toPandas()
    print("toPandas took %.1fs, shape %s, %.0f MB" % (time.time() - t0, pdf.shape, pdf.memory_usage(deep=True).sum() / 1e6))
    return pdf


def clean_pandas(pdf: pd.DataFrame) -> pd.DataFrame:
    # Creating variables for the null handling
    before = len(pdf)
    pdf = pdf.drop_duplicates(subset=[KEY, "period"])
    for c in SK_FEATURES:
        if pdf[c].isnull().all():
            print("feature all null, filling 0:", c)
            pdf[c] = 0.0
        else:
            pdf[c] = pdf[c].fillna(pdf[c].median())
    pdf[LABEL] = pdf[LABEL].astype(int)
    print("clean: %d -> %d rows" % (before, len(pdf)))
    return pdf


def split(pdf: pd.DataFrame, holdout_period=None):
    if holdout_period and holdout_period in set(pdf["period"]):
        oot = pdf[pdf["period"] == holdout_period]
        intime = pdf[pdf["period"] != holdout_period]
    else:
        oot = None
        intime = pdf
    X = intime[SK_FEATURES].values
    y = intime[LABEL].values
    X_train, X_test, y_train, y_test = train_test_split(X, y, test_size=TEST_SIZE, stratify=y, random_state=SEED)
    return X_train, X_test, y_train, y_test, oot


def fit_rf(X_train, y_train, **kwargs):
    if SkRandomForestClassifier is None:
        raise RuntimeError("sklearn is not installed on this node, run the sklearn job on the edge node")
    params = dict(SK_RF_KWARGS)
    params.update(kwargs)
    rf = SkRandomForestClassifier(**params)
    t0 = time.time()
    rf.fit(X_train, y_train)
    print("sklearn RF fit in %.1f min" % ((time.time() - t0) / 60))
    return rf


def evaluate_sklearn(rf, X, y, name="test", threshold=0.5):
    proba = rf.predict_proba(X)[:, 1]
    pred = (proba >= threshold).astype(int)
    res = {
        "set": name,
        "accuracy": accuracy_score(y, pred),
        "precision": precision_score(y, pred, zero_division=0),
        "recall": recall_score(y, pred, zero_division=0),
        "f1": f1_score(y, pred, zero_division=0),
        "auc": roc_auc_score(y, proba),
        "avg_precision": average_precision_score(y, proba),
        "ks": ks_statistic(y, proba),
    }
    print("=" * 20, name, "=" * 20)
    print(classification_report(y, pred, target_names=["retained", "attrited"], digits=4))
    cm = confusion_matrix(y, pred)
    print(cm)
    res["cm"] = cm.tolist()
    save_confusion_matrix(cm, ["retained", "attrited"], os.path.join(PLOT_DIR, "sk_confusion_%s.png" % name))
    return res, proba


def importance_plot(rf, name="sk_rf"):
    imps = rf.feature_importances_
    path = os.path.join(PLOT_DIR, "importance_%s.png" % name)
    save_feature_importance(SK_FEATURES, list(imps), path, top_n=len(SK_FEATURES), title="sklearn RF importance")
    if plt is None:
        return dict(zip(SK_FEATURES, imps))
    # error bars from the tree std, see 2024 model doc
    std = np.std([est.feature_importances_ for est in rf.estimators_], axis=0)
    print("importance std:", dict(zip(SK_FEATURES, np.round(std, 4))))
    return dict(zip(SK_FEATURES, imps))


# def balanced_rf_test(X_train, y_train):
#     # imblearn BalancedRandomForest, not installed on the cluster image
#     from imblearn.ensemble import BalancedRandomForestClassifier
#     brf = BalancedRandomForestClassifier(n_estimators=300, max_depth=10, n_jobs=-1)
#     brf.fit(X_train, y_train)
#     return brf


def save(rf, metrics, importances):
    meta = {
        "features": SK_FEATURES,
        "label": LABEL,
        "params": SK_RF_KWARGS,
        "metrics": metrics,
        "importances": importances,
        "sklearn_version": __import__("sklearn").__version__,
        "trained": time.strftime("%Y-%m-%d %H:%M:%S"),
    }
    path = save_sklearn_model(rf, MODEL_FILE, meta)
    # same thing again with plain joblib, the SHAP job used to load models/ directly
    joblib.dump(rf, MODEL_FILE, compress=3)
    with open(MODEL_FILE.replace(".pkl", "_features.pkl"), "wb") as fh:
        pickle.dump(SK_FEATURES, fh)
    return path


# feature list before v3 (no delta columns) - kept for the v2 comparison notebook
# FEATURES_V2 = ["total_bal", "product_cnt", "bureau_score", "utilization_pct", "bal_trend_3m",
#                "total_rev_12m", "digital_flag"]
#
# v2 results on 2025-04-27 holdout:
#   accuracy 0.8412  precision 0.3120  recall 0.6011  f1 0.4108  auc 0.7652
# v3 results on 2025-07-27 holdout:
#   accuracy 0.8530  precision 0.3388  recall 0.6205  f1 0.4383  auc 0.7811
#
# rf = RandomForestClassifier(n_estimators=500, max_depth=None, min_samples_leaf=1, n_jobs=-1)
# -> train auc 0.999, test 0.74: overfit, min_samples_leaf=50 fixed it


def run_sklearn(spark: SparkSession, run_date=None, dates=None, do_cv=False):

    run_date = run_date or spark_model_config.scoring_date
    dates = dates or list(spark_model_config.training_dates) + list(spark_model_config.holdout_dates)
    holdout = to_period(spark_model_config.holdout_dates[0])

    os.makedirs(PLOT_DIR, exist_ok=True)
    os.makedirs(os.path.dirname(MODEL_FILE), exist_ok=True)

    try:
        sdf = read_training_rows(spark, dates)
    except Exception as e:
        print("eeeee parquet failed, hive fallback:", e)
        sdf = hive_fallback(spark, dates)

    sdf = add_delta_columns(spark, sdf, dates)
    sdf = to_float_frame(sdf)

    # big pull to the driver
    pdf = spark_to_pandas(spark, sdf)

    pdf = clean_pandas(pdf)
    print(pdf[SK_FEATURES + [LABEL]].describe().T)

    X_train, X_test, y_train, y_test, oot = split(pdf, holdout)
    print("train", X_train.shape, "test", X_test.shape, "oot", None if oot is None else oot.shape)

    if do_cv:
        print("cross_validate() was removed in 2025-08, use the tune job")

    rf = fit_rf(X_train, y_train)

    metrics = {}
    m_train, _ = evaluate_sklearn(rf, X_train, y_train, "train")
    m_test, proba_test = evaluate_sklearn(rf, X_test, y_test, "test")
    metrics["train"] = m_train
    metrics["test"] = m_test

    if oot is not None and len(oot):
        m_oot, proba_oot = evaluate_sklearn(rf, oot[SK_FEATURES].values, oot[LABEL].values, "oot")
        metrics["oot"] = m_oot
        lt = lift_table(oot[LABEL].values, proba_oot)
        save_lift_chart(lt, os.path.join(PLOT_DIR, "sk_lift_oot.png"), title="sklearn RF lift (oot)")
        print(lt)

    print("train auc %.4f test auc %.4f (gap %.4f)" % (m_train["auc"], m_test["auc"], m_train["auc"] - m_test["auc"]))

    importances = importance_plot(rf)
    # perm = permutation_importance_manual(rf, X_test[:50000], y_test[:50000])   # 25 min, only for MRM packs

    save(rf, metrics, {"impurity": importances})

    with open(os.path.join(PLOT_DIR, "..", "sk_rf_metrics.json"), "w") as fh:
        json.dump(metrics, fh, indent=1, default=str)

    # compare_with_spark_scores(...) read the score table, gone since training runs before scoring

    return rf, metrics


#####################################################################################################
# tuning (was tuning/hyperparameter_search.py + param_grids.py)
#####################################################################################################

def grid_size(grid):
    n = 1
    for v in grid.values():
        n *= len(v)
    return n


def sample_for_tuning(df, fraction=TUNING_SAMPLE_FRACTION):
    # keep all positives, sample negatives
    return df.sampleBy(LABEL, fractions={0: fraction, 1: min(1.0, fraction * 3)}, seed=SEED)


def spark_param_grid(estimator, grid_dict):
    builder = ParamGridBuilder()
    for name, values in grid_dict.items():
        builder = builder.addGrid(getattr(estimator, name), values)
    grid = builder.build()
    print("spark grid size:", len(grid))
    return grid


def _base_gbt():
    # one place for the fixed GBT settings (CV and random search both start from it)
    return GBTClassifier(labelCol=LABEL, featuresCol="features", seed=SEED, maxBins=64, cacheNodeIds=True)


def run_gbt_cv(train, stages, auc_eval):
    gbt = _base_gbt()
    pipeline = make_pipeline(stages, gbt)
    grid = spark_param_grid(gbt, GBT_GRID)
    cv = CrossValidator(
        estimator=pipeline,
        estimatorParamMaps=grid,
        evaluator=auc_eval,
        numFolds=CV_FOLDS,
        parallelism=PARALLELISM,
        seed=SEED,
    )
    t0 = time.time()
    cv_model = cv.fit(train)
    print("CV took %.1f min" % ((time.time() - t0) / 60))
    return cv_model, grid


def cv_results_table(cv_model, grid):
    rows = []
    for params, metric in zip(grid, cv_model.avgMetrics):
        r = {p.name: v for p, v in params.items()}
        r["avg_auc"] = metric
        rows.append(r)
    pdf = pd.DataFrame(rows).sort_values("avg_auc", ascending=False)
    os.makedirs(TUNING_DIR, exist_ok=True)
    pdf.to_csv(os.path.join(TUNING_DIR, "gbt_cv_results.csv"), index=False)
    print(pdf.head(10))
    return pdf


def best_params_from_cv(cv_model):
    best = cv_model.bestModel.stages[-1]
    out = {}
    for name in GBT_GRID:
        try:
            out[name] = best.getOrDefault(best.getParam(name))
        except Exception:
            out[name] = None
    print("best GBT params:", out)
    return out


def sklearn_manual_grid(pdf, feats):
    """GridSearch-style loop for the sklearn RF (GridSearchCV ran out of memory with n_jobs=-1).

    Args:
        pdf (pandas.DataFrame): Training rows.
        feats (list): Feature columns.

    Returns:
        pandas.DataFrame: One row per combination with AUC and F1.
    """
    X = pdf[feats].values
    y = pdf[LABEL].values
    X_tr, X_va, y_tr, y_va = train_test_split(X, y, test_size=0.3, stratify=y, random_state=SEED)
    keys = list(SK_RF_GRID.keys())
    results = []
    for combo in itertools.product(*[SK_RF_GRID[k] for k in keys]):
        params = dict(zip(keys, combo))
        t0 = time.time()
        rf = SkRandomForestClassifier(n_jobs=8, random_state=SEED, class_weight="balanced_subsample", **params)
        rf.fit(X_tr, y_tr)
        p = rf.predict_proba(X_va)[:, 1]
        res = dict(params)
        res["auc"] = roc_auc_score(y_va, p)
        res["f1"] = f1_score(y_va, (p >= 0.5).astype(int))
        res["secs"] = round(time.time() - t0, 1)
        results.append(res)
        print(res)
    out = pd.DataFrame(results).sort_values("auc", ascending=False)
    os.makedirs(TUNING_DIR, exist_ok=True)
    out.to_csv(os.path.join(TUNING_DIR, "sk_rf_grid.csv"), index=False)
    return out


def previous_tuning_rows(spark):
    # how many customers per period the last tuning sample had (for the doc)
    return spark.sql(f"""
        SELECT period, count(*) AS n, sum(attrition_flag) AS pos
        FROM SYNTH_FEATURES.ftr_model_input
        WHERE period IN ('{to_period(cfg.training_dates[0])}', '{to_period(cfg.training_dates[-1])}')
        GROUP BY period
    """)


# TrainValidationSplit was tried instead of the 3 fold CV (2024-09): 3x faster, picked the same
# maxDepth/stepSize but a different maxIter every run -> back to CV
# from pyspark.ml.tuning import TrainValidationSplit
# tvs = TrainValidationSplit(estimator=pipeline, estimatorParamMaps=grid, evaluator=auc_eval,
#                            trainRatio=0.8, parallelism=4, seed=SEED)
# tvs_model = tvs.fit(train)
# print(list(zip(tvs_model.validationMetrics, grid)))


def write_best(best_spark, best_sk):
    os.makedirs(TUNING_DIR, exist_ok=True)
    out = os.path.join(TUNING_DIR, "best_params.json")
    with open(out, "w") as fh:
        json.dump({"gbt": best_spark, "sk_rf": best_sk}, fh, indent=1, default=str)
    print("best params ->", out, "(copy into config.spark_model_config by hand)")
    return out


def run_tuning(spark: SparkSession, run_spark=True, run_sklearn=True):

    print("GBT grid: %d combinations x %d folds, sklearn grid: %d" % (grid_size(GBT_GRID), CV_FOLDS, grid_size(SK_RF_GRID)))

    df = load_training_frame(spark, list(cfg.training_dates))
    numeric_cols, categorical_cols = resolve_feature_columns(df)
    numeric_cols = drop_constant_columns(df, numeric_cols)
    df = fill_numeric_nulls(df, numeric_cols)

    tune_df = sample_for_tuning(df).cache()
    print("tuning rows:", tune_df.count())

    previous_tuning_rows(spark).show()

    best_spark, best_sk = {}, {}

    if run_spark:
        stages, _ = build_feature_stages(numeric_cols, categorical_cols, top_k=30)
        auc_eval, _ = build_evaluators()
        cv_model, grid = run_gbt_cv(tune_df, stages, auc_eval)
        cv_results_table(cv_model, grid)
        best_spark = best_params_from_cv(cv_model)
        # compare_with_current_config(best_spark)   # diff vs config printed by hand now
        # random search / early stopping curve (2024-10) dropped in 2025-08, the CV grid is enough

    if run_sklearn:
        feats = [c for c in cfg.sklearn_feature_cols if c in tune_df.columns]
        pdf = tune_df.select(LABEL, *feats).fillna(0.0).toPandas()
        grid_df = sklearn_manual_grid(pdf, feats)
        best_sk = grid_df.iloc[0].to_dict() if len(grid_df) else {}

    write_best(best_spark, best_sk)
    tune_df.unpersist()
    df.unpersist()
    return best_spark, best_sk


#####################################################################################################
# entry point
#####################################################################################################

def parse_args(argv=None):
    p = argparse.ArgumentParser(description="attrition model training (spark-submit from the monthly workflow)")
    p.add_argument("--job", choices=["spark", "sklearn", "tune", "all"], default="spark")
    p.add_argument("--run-date", default=cfg.scoring_date, help="run date yyyy-mm-dd used in the ModelObj folder names")
    p.add_argument("--cv", action="store_true", help="3-fold CV check of the sklearn RF")
    p.add_argument("--no-segments", action="store_true", help="skip the per segment review models")
    return p.parse_args(argv)


def main(spark: SparkSession, run_date=None, job="spark", do_cv=False, segments=True):

    run_date = run_date or cfg.scoring_date
    out = {}

    if job in ("spark", "all"):
        out["spark"] = run_spark_training(spark, run_date, segments=segments)

    if job in ("sklearn", "all"):
        out["sklearn"] = run_sklearn(spark, run_date, do_cv=do_cv)

    if job == "tune":
        out["tune"] = run_tuning(spark)

    print("eeeee training done:", list(out))
    return out


if __name__ == "__main__":
    args = parse_args()
    spark = session_init()
    main(spark, args.run_date, job=args.job, do_cv=args.cv, segments=not args.no_segments)
    spark.stop()
