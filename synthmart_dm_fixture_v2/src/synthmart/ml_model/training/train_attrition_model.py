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
# History
#   2023-11  first version (RF only, 40 features)
#   2024-06  added GBT challenger, chi-sq selector
#   2025-02  per segment models for the review (not used in scoring)
#   2025-07  moved to the 2025 dates, v3.2
#####################################################################################################
import os, copy, time
import sys
import json
import math
from datetime import datetime

import numpy as np
import pandas as pd
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

from pyspark.sql import DataFrame as DF, SparkSession
import pyspark.sql.functions as F
from pyspark.sql.types import *
from pyspark.sql.window import Window

from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.feature import StringIndexer, OneHotEncoderEstimator, VectorAssembler, ChiSqSelector
from pyspark.ml.classification import GBTClassifier, RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator, MulticlassClassificationEvaluator

from sklearn.metrics import roc_curve, roc_auc_score

from synthmart.ml_model import config
from synthmart.ml_model.config import spark_model_config
from synthmart.ml_model.Utils.session_init import session_init
from synthmart.ml_model.Utils.metrics import ks_statistic, lift_table, gini_from_auc, safe_div
from synthmart.ml_model.Utils.plotting import save_feature_importance, save_roc_curve, save_lift_chart
from synthmart.ml_model.Utils.model_io import register_model, spark_model_dir
from synthmart.ml_model.Utils.dates import to_period
import os  # noqa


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


#####################################################################################################
# reading
#####################################################################################################

def model_input_path(run_date, period):
    return "/tables/" + str(data_mart_name) + "/MODEL_INPUT/FD_MODEL_INPUT_" + str(run_date) + "/" + str(period) + ".parquet"


def delta_path(run_date, period):
    return "/tables/" + str(data_mart_name) + "/DELTA/FD_DELTA_" + str(run_date) + "/" + str(period) + ".parquet"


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


def high_cardinality_check(df, cols):
    out = []
    for c in cols:
        n = df.select(c).distinct().count()
        if n > MAX_CATEGORIES:
            print("WARN", c, "has", n, "levels, capping to top", MAX_CATEGORIES)
            out.append(c)
    return out


def cap_categories(df, col_nm, top_n=MAX_CATEGORIES):
    top = [r[0] for r in df.groupBy(col_nm).count().orderBy(F.desc("count")).limit(top_n).collect()]
    return df.withColumn(col_nm, F.when(F.col(col_nm).isin(top), F.col(col_nm)).otherwise(F.lit("OTHER")))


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


def probability_of_one(pred):
    # probability is a vector, element 1 is P(attrition)
    get_p1 = F.udf(lambda v: float(v[1]) if v is not None else None, DoubleType())
    return pred.withColumn("p1", get_p1(F.col("probability")))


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
    fig, ax = plt.subplots(figsize=(7, 4))
    ax.hist(pdf.loc[pdf["y"] == 0, "p"], bins=50, alpha=0.6, label="retained", density=True)
    ax.hist(pdf.loc[pdf["y"] == 1, "p"], bins=50, alpha=0.6, label="attrited", density=True)
    ax.set_xlabel("P(attrition)")
    ax.legend()
    ax.set_title("Score distribution - " + name)
    os.makedirs(PLOT_DIR, exist_ok=True)
    fig.savefig(os.path.join(PLOT_DIR, "score_dist_%s.png" % name), dpi=110)
    plt.close(fig)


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


def champion_check(spark, run_date, new_auc, test):
    # AUC of the production model's last scores on the same test customers
    hist_tbl = "SYNTH_MART.mart_score_history"
    prev = spark.sql(f"""
        SELECT h.cust_id, h.score AS old_score
        FROM {hist_tbl} h
        WHERE h.model_nm = '{cfg.model_nm}'
          AND h.run_date = (SELECT max(run_date) FROM {hist_tbl} WHERE run_date < '{run_date}')
    """)
    joined = test.select(KEY, LABEL).join(prev, KEY, "inner")
    pdf = joined.toPandas()
    if len(pdf) < 1000 or pdf[LABEL].nunique() < 2:
        print("not enough overlap with the previous scores (%d rows), new model is champion" % len(pdf))
        return True
    old_auc = roc_auc_score(pdf[LABEL], pdf["old_score"])
    print("previous model AUC on test customers %.4f, new %.4f" % (old_auc, new_auc))
    return new_auc >= old_auc - 0.005


def segment_names(spark, segments):
    # pretty names for the review csv
    in_list = ", ".join(["'%s'" % s for s in segments]) or "''"
    q = (
        "SELECT segment_cd, count(DISTINCT cust_id) AS cust_cnt, count(DISTINCT branch_id) AS branch_cnt "
        "FROM SYNTH_CORE.core_customer_dim WHERE segment_cd IN (" + in_list + ") AND is_active = 1 GROUP BY segment_cd"
    )
    return {r["segment_cd"]: (r["cust_cnt"], r["branch_cnt"]) for r in spark.sql(q).collect()}


def threshold_table(pdf, steps=20):
    # precision / recall at score cut-offs, the retention team picks the cut-off from this
    rows = []
    for i in range(1, steps):
        t = i / float(steps)
        pred = (pdf["p"] >= t).astype(int)
        tp = int(((pred == 1) & (pdf["y"] == 1)).sum())
        fp = int(((pred == 1) & (pdf["y"] == 0)).sum())
        fn = int(((pred == 0) & (pdf["y"] == 1)).sum())
        precision = safe_div(tp, tp + fp)
        recall = safe_div(tp, tp + fn)
        f1 = safe_div(2 * precision * recall, precision + recall)
        rows.append({"threshold": t, "precision": precision, "recall": recall, "f1": f1,
                     "flagged_pct": float(pred.mean())})
    out = pd.DataFrame(rows)
    best = out.loc[out["f1"].idxmax()] if len(out) else None
    if best is not None:
        print("best f1 threshold %.2f (precision %.3f recall %.3f)" % (best["threshold"], best["precision"], best["recall"]))
    return out


def calibration_table(pdf, n_bins=10):
    # mean predicted vs observed rate per bin; RF probabilities are usually squashed to the middle
    pdf = pdf.copy()
    pdf["bin"] = pd.cut(pdf["p"], bins=np.linspace(0, 1, n_bins + 1), include_lowest=True, labels=False)
    cal = pdf.groupby("bin").agg(mean_p=("p", "mean"), obs_rate=("y", "mean"), n=("y", "size")).reset_index()
    fig, ax = plt.subplots(figsize=(5, 5))
    ax.plot(cal["mean_p"], cal["obs_rate"], marker="o")
    ax.plot([0, 1], [0, 1], linestyle="--", color="grey")
    ax.set_xlabel("mean predicted")
    ax.set_ylabel("observed attrition rate")
    os.makedirs(PLOT_DIR, exist_ok=True)
    fig.savefig(os.path.join(PLOT_DIR, "calibration.png"), dpi=110)
    plt.close(fig)
    return cal


def train_vs_oot_shift(train, oot, cols, top_n=15):
    # mean shift of each numeric feature between training months and the holdout month
    exprs = [F.avg(c).alias(c) for c in cols]
    tr = train.agg(*exprs).first().asDict()
    ot = oot.agg(*exprs).first().asDict()
    shifts = []
    for c in cols:
        a, b = tr.get(c), ot.get(c)
        if a is None or b is None:
            continue
        shifts.append((c, a, b, safe_div(b - a, abs(a))))
    shifts.sort(key=lambda x: -abs(x[3]))
    for c, a, b, s in shifts[:top_n]:
        print("%-28s train=%12.3f oot=%12.3f shift=%6.1f%%" % (c, a, b, 100 * s))
    return shifts


def label_rate_by_period(spark, df):
    # label rate by month and segment - the 2025-03 month had a data issue, check it stays in line
    return (df.groupBy("period", SEGMENT_COL)
              .agg(F.count(F.lit(1)).alias("n"),
                   F.avg(LABEL).alias("attr_rate"),
                   F.sum(LABEL).alias("attr_cnt"))
              .orderBy("period", SEGMENT_COL))


def save_metric_csv(metric_df, name):
    os.makedirs(METRIC_DIR, exist_ok=True)
    out = os.path.join(METRIC_DIR, name + ".csv")
    metric_df.toPandas().to_csv(out, index=False)
    print("metrics ->", out)
    return out


#####################################################################################################
# per segment models (review only)
#####################################################################################################

def segment_list(df):
    rows = df.groupBy(SEGMENT_COL).count().where(F.col("count") >= MIN_SEGMENT_ROWS).collect()
    return sorted([r[SEGMENT_COL] for r in rows if r[SEGMENT_COL] is not None])


def train_per_segment(train, test, stages, numeric_cols, auc_eval, mc_eval):
    results = []

    segments = segment_list(train)
    print("segments with enough rows:", segments)

    for seg in segments:

        seg_train = train.where(F.col(SEGMENT_COL) == seg)
        seg_test = test.where(F.col(SEGMENT_COL) == seg)

        # segment column is constant inside a segment -> drop its indexer
        seg_stages = [s for s in stages if not (hasattr(s, "getInputCol") and s.getInputCol() == SEGMENT_COL)]
        keep_num = [c for c in numeric_cols if c in seg_train.columns]

        if len(keep_num) < 5:
            print("too few features for", seg)
            continue

        clf = build_classifiers()["rfc"]
        clf = clf.setNumTrees(100)

        try:
            model = fit_pipeline(make_pipeline(seg_stages, clf), seg_train)
        except Exception as e:
            print("segment", seg, "failed:", e)
            continue

        m, _ = evaluate_model(model, seg_test, "rfc_" + str(seg), auc_eval, mc_eval)
        m["segment"] = seg
        results.append(m)

        print("eeeee segment done", seg, m.get("auc"))

    return results


def segment_results_table(results):
    if not results:
        return pd.DataFrame()
    pdf = pd.DataFrame(results)
    cols = ["segment", "auc", "pr_auc", "f1", "accuracy", "gini"]
    pdf = pdf[[c for c in cols if c in pdf.columns]].sort_values("auc", ascending=False)
    os.makedirs(METRIC_DIR, exist_ok=True)
    pdf.to_csv(os.path.join(METRIC_DIR, "segment_models.csv"), index=False)
    print(pdf)
    return pdf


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

def main(spark: SparkSession, run_date=None, train_dates=None, holdout_dates=None, segments=True):

    run_date = run_date or cfg.scoring_date
    train_dates = train_dates or list(cfg.training_dates)
    holdout_dates = holdout_dates or list(cfg.holdout_dates)

    spark.conf.set("spark.sql.shuffle.partitions", "600")
    log_spark_settings(spark)

    print("training dates", train_dates, "holdout", holdout_dates)

    df = load_training_frame(spark, train_dates + holdout_dates)

    numeric_cols, categorical_cols = resolve_feature_columns(df)

    numeric_cols = drop_constant_columns(df, numeric_cols)
    if os.getenv("SYNTH_LEAKAGE_CHECK", "1") == "1":
        label_leakage_check(df, numeric_cols[:50])

    for c in high_cardinality_check(df, categorical_cols):
        df = cap_categories(df, c)

    df = fill_numeric_nulls(df, numeric_cols)

    # out of time holdout first, then a stratified split of the in-time months
    intime, oot = out_of_time_split(df, [to_period(d) for d in holdout_dates])

    label_rate_by_period(spark, df).show(50, False)

    train_vs_oot_shift(intime, oot, numeric_cols[:40])

    pos, neg = class_balance(intime)

    intime = downsample(intime, pos, neg)

    train, test = split_train_test(intime)

    train = train.cache()
    test = test.cache()
    oot = oot.cache()

    print("train", train.count(), "test", test.count(), "oot", oot.count())

    stages, assembler_inputs = build_feature_stages(numeric_cols, categorical_cols)

    classifiers = build_classifiers()

    auc_eval, mc_eval = build_evaluators()

    models = {}
    metrics_list = []
    run = TrainingRun(spark, run_date)
    rf_ci = None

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

        thr = threshold_table(pdf)
        thr.to_csv(os.path.join(METRIC_DIR, "thresholds_%s.csv" % name), index=False)

        if name == "rfc":
            cal = calibration_table(pdf)
            print(cal)
            rf_ci = bootstrap_auc_ci(pdf)
            if os.getenv("SYNTH_PDP", "0") == "1":
                pdps = {}
                for feat in ["total_bal", "product_cnt", "bureau_score"]:
                    if feat in numeric_cols:
                        pdps[feat] = partial_dependence(model, test, feat)
                plot_partial_dependence(pdps)

        spark_lift_by_decile(pred).show(10, False)

        # out of time
        m_oot, _ = evaluate_model(model, oot, name + "_oot", auc_eval, mc_eval)
        m["oot_auc"] = m_oot["auc"]

        metrics_list.append(m)
        run.add(name, model, m, pdf)

        try:
            plot_importances(model, assembler_inputs, model.transform(test.limit(1000)), name)
        except Exception as e:
            print("importance plot failed", e)

        pred.unpersist()

    metric_df = metrics_to_frame(spark, metrics_list, run_date)

    compare_models_sql(spark, metric_df)

    save_metric_csv(metric_df, "train_metrics_" + run_date)

    rf_auc = [m for m in metrics_list if m["model_nm"] == "rfc"][0]["auc"]

    is_champion = champion_check(spark, run_date, rf_auc, test)

    print("is champion:", is_champion)

    if segments:
        seg_results = train_per_segment(train, test, stages, numeric_cols, auc_eval, mc_eval)
        seg_pdf = segment_results_table(seg_results)
        if len(seg_pdf):
            info = segment_names(spark, list(seg_pdf["segment"]))
            seg_pdf["cust_cnt"] = [info.get(s, (None, None))[0] for s in seg_pdf["segment"]]
            print(seg_pdf)

    if is_champion or os.getenv("SYNTH_FORCE_SAVE", "0") == "1":
        paths = save_models(models, run_date)
        register_model(cfg.model_nm, cfg.model_version, paths["rfc"], {"auc": rf_auc})
    else:
        paths = {}
        print("eeeee new model not saved (worse than champion)")

    write_training_manifest(paths, metrics_list, numeric_cols, categorical_cols, run_date)
    write_model_card(metrics_list, paths, run_date, ci=rf_ci)
    imp_tables = {}
    for name in models:
        imp_path = os.path.join(METRIC_DIR, "importance_%s.csv" % name)
        if os.path.exists(imp_path):
            imp_tables[name] = format_importance_table(pd.read_csv(imp_path))
    write_model_card_text(model_card_text(metrics_list, imp_tables, run_date), run_date)
    run.summary()

    train.unpersist()
    test.unpersist()
    oot.unpersist()
    df.unpersist()

    return models, metrics_list


#####################################################################################################
# extra diagnostics for the model review pack
#####################################################################################################

def bootstrap_auc_ci(pdf, n_boot=200, alpha=0.05):
    # percentile bootstrap on the pandas sample
    rng = np.random.RandomState(SEED)
    aucs = []
    y = pdf["y"].values
    p = pdf["p"].values
    for _ in range(n_boot):
        idx = rng.randint(0, len(y), len(y))
        if len(np.unique(y[idx])) < 2:
            continue
        aucs.append(roc_auc_score(y[idx], p[idx]))
    if not aucs:
        return None, None
    lo = float(np.percentile(aucs, 100 * alpha / 2))
    hi = float(np.percentile(aucs, 100 * (1 - alpha / 2)))
    print("AUC %.1f%% CI: [%.4f, %.4f] from %d resamples" % (100 * (1 - alpha), lo, hi, len(aucs)))
    return lo, hi


def partial_dependence(model, df, feature, grid=None, sample_rows=20000):
    # average P(attrition) when one feature is forced to each grid value
    base = df.sample(False, min(1.0, float(sample_rows) / max(1, df.count())), seed=SEED)
    if grid is None:
        qs = base.approxQuantile(feature, [0.05, 0.25, 0.5, 0.75, 0.95], 0.01)
        grid = sorted(set(qs))
    out = []
    for v in grid:
        forced = base.withColumn(feature, F.lit(float(v)))
        p = probability_of_one(model.transform(forced)).agg(F.avg("p1")).first()[0]
        out.append((v, p))
        print("pdp %s=%s -> %.4f" % (feature, v, p or 0.0))
    return pd.DataFrame(out, columns=[feature, "avg_p1"])


def plot_partial_dependence(pdp_frames):
    n = len(pdp_frames)
    if n == 0:
        return None
    fig, axes = plt.subplots(1, n, figsize=(4 * n, 3.5))
    if n == 1:
        axes = [axes]
    for ax, (feat, pdp) in zip(axes, pdp_frames.items()):
        ax.plot(pdp[feat], pdp["avg_p1"], marker="o")
        ax.set_title(feat, fontsize=9)
        ax.set_ylabel("avg P(attrition)")
    fig.tight_layout()
    path = os.path.join(PLOT_DIR, "partial_dependence.png")
    os.makedirs(PLOT_DIR, exist_ok=True)
    fig.savefig(path, dpi=110)
    plt.close(fig)
    return path


def write_model_card(metrics_list, paths, run_date, ci=None, out_dir=METRIC_DIR):
    lines = []
    lines.append("Model card - %s %s" % (cfg.model_nm, cfg.model_version))
    lines.append("run date: %s" % run_date)
    lines.append("training dates: %s" % ", ".join(cfg.training_dates))
    lines.append("holdout dates: %s" % ", ".join(cfg.holdout_dates))
    lines.append("label: %s (no holdings or balance under threshold within 3 months)" % LABEL)
    lines.append("")
    for m in metrics_list:
        lines.append("[%s] auc=%.4f pr_auc=%.4f f1=%.4f ks=%s oot_auc=%s" % (
            m["model_nm"], m.get("auc", 0), m.get("pr_auc", 0), m.get("f1", 0), m.get("ks"), m.get("oot_auc")))
    if ci and ci[0] is not None:
        lines.append("rfc auc 95%% CI: %.4f - %.4f" % ci)
    lines.append("")
    for k, v in (paths or {}).items():
        lines.append("%s: %s" % (k, v))
    os.makedirs(out_dir, exist_ok=True)
    out = os.path.join(out_dir, "model_card_%s.txt" % run_date)
    with open(out, "w") as fh:
        fh.write("\n".join(lines) + "\n")
    print("\n".join(lines))
    return out


class TrainingRun(object):
    """Keeps the bits of state the notebook needs between cells."""

    def __init__(self, spark, run_date):

        self.spark = spark

        self.run_date = run_date

        self.models = {}

        self.metrics = []

        self.pdfs = {}

        self.started = time.time()

    def add(self, name, model, metrics, pdf=None):

        self.models[name] = model

        self.metrics.append(metrics)

        if pdf is not None:
            self.pdfs[name] = pdf

    def best(self, metric="auc"):

        if not self.metrics:
            return None

        return max(self.metrics, key=lambda m: m.get(metric, 0))["model_nm"]

    def elapsed_min(self):

        return round((time.time() - self.started) / 60.0, 1)

    def summary(self):

        for m in self.metrics:
            print("%-10s auc=%.4f f1=%.4f" % (m["model_nm"], m.get("auc", 0), m.get("f1", 0)))

        print("elapsed %.1f min, best=%s" % (self.elapsed_min(), self.best()))


#####################################################################################################
# old experiments - kept for the model documentation, do not delete (MRM asked for the history)
#####################################################################################################

# ---- 2023-11 baseline: RF on 40 raw features, no selector ------------------------------------------
# def baseline_rf(train, test):
#     feats = ["bureau_score", "utilization_pct", "dda_avg_bal", "sav_avg_bal", "total_bal", "product_cnt",
#              "tenure_months", "digital_flag", "total_rev_12m", "bal_trend_3m"]
#     va = VectorAssembler(inputCols=feats, outputCol="features")
#     rf = RandomForestClassifier(labelCol=LABEL, featuresCol="features", numTrees=50, maxDepth=5)
#     model = Pipeline(stages=[va, rf]).fit(train)
#     pred = model.transform(test)
#     print(BinaryClassificationEvaluator(labelCol=LABEL).evaluate(pred))   # 0.712
#     return model

# ---- 2024-03 class weights instead of downsampling (worse, PR AUC 0.21 vs 0.24) --------------------
# def add_class_weight(df):
#     rate = df.agg(F.avg(LABEL)).first()[0]
#     return df.withColumn("w", F.when(F.col(LABEL) == 1, 1.0 - rate).otherwise(rate))
# rf = RandomForestClassifier(labelCol=LABEL, featuresCol="features", weightCol="w")   # weightCol is 3.0+ only

# ---- 2024-06 logistic regression challenger ----------------------------------------------------------
# from pyspark.ml.classification import LogisticRegression
# from pyspark.ml.feature import StandardScaler
# scaler = StandardScaler(inputCol="features", outputCol="features_scaled", withMean=True, withStd=True)
# lr = LogisticRegression(labelCol=LABEL, featuresCol="features_scaled", maxIter=100, regParam=0.01,
#                         elasticNetParam=0.5)
# lr_model = Pipeline(stages=stages + [scaler, lr]).fit(train)
# print("lr auc", auc_eval.evaluate(lr_model.transform(test)))   # 0.741
# print(lr_model.stages[-1].coefficients)

# ---- 2024-09 chi-sq top 20 vs top 40 vs fpr selection --------------------------------------------------
# for k in [20, 30, 40, 60]:
#     st, inputs = build_feature_stages(numeric_cols, categorical_cols, top_k=k)
#     m = fit_pipeline(make_pipeline(st, build_classifiers()["rfc"]), train)
#     print(k, auc_eval.evaluate(m.transform(test)))
# # 20 -> 0.768, 30 -> 0.779, 40 -> 0.783, 60 -> 0.782
# selector = ChiSqSelector(selectorType="fpr", fpr=0.01, featuresCol="features_raw", outputCol="features",
#                          labelCol=LABEL)

# ---- 2024-12 bucketizer on balances (no gain for trees) ------------------------------------------------
# from pyspark.ml.feature import QuantileDiscretizer
# qd = QuantileDiscretizer(numBuckets=20, inputCol="total_bal", outputCol="total_bal_bkt")
# df = qd.fit(df).transform(df)

# ---- debug: check the vector size after the one hot encoder ---------------------------------------------
# tmp = Pipeline(stages=stages[:-1]).fit(train.limit(10000)).transform(train.limit(10))
# print(tmp.select("features_raw").first()[0].size)
# tmp.select("features_raw").show(2, False)
# print("eeeee")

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


def label_leakage_check(df, cols, threshold=0.6):
    # a feature that correlates this much with the label is probably built from the outcome window
    suspects = []
    for c in cols:
        try:
            r = df.stat.corr(c, LABEL)
        except Exception:
            continue
        if r is not None and abs(r) >= threshold:
            suspects.append((c, r))
            print("LEAKAGE? %s corr with label %.3f" % (c, r))
    return suspects


def gains_from_lift(lt, name):
    from synthmart.ml_model.Utils.plotting import save_gains_chart
    if lt is None or not len(lt):
        return None
    return save_gains_chart(list(lt["cum_capture"]), os.path.join(PLOT_DIR, "gains_%s.png" % name), "Gains - " + name)


# ---- 2025-06 monotone constraints asked for by MRM (balance up -> risk down) ----------------------
# not available for spark GBT in this version; checked with the sklearn HistGradientBoosting instead:
# from sklearn.ensemble import HistGradientBoostingClassifier
# hgb = HistGradientBoostingClassifier(monotonic_cst=[-1, -1, 0, 1, 0, 0, -1], max_iter=300)
# hgb.fit(X_train, y_train)
# print(roc_auc_score(y_test, hgb.predict_proba(X_test)[:, 1]))   # 0.774, kept as a reference only

# ---- 2025-07 dropping the region one-hot (fairness review) -------------------------------------
# cfg.categorical_cols = ["segment_cd", "engagement_band"]
# auc 0.7831 -> 0.7826, region kept out of the v3.3 candidate
# print("eeeee region dropped")


def summarise_metrics(metrics_list, keys=("auc", "pr_auc", "f1", "accuracy", "gini", "ks", "oot_auc")):
    """Plain python summary of the metric dicts, one line per model.

    Args:
        metrics_list (list): Dicts from evaluate_model (plus ks / oot_auc).
        keys (tuple): Metric names to show, in order.

    Returns:
        list: Formatted lines (also printed).
    """
    header = "%-10s" % "model" + "".join(["%10s" % k for k in keys])
    lines = [header, "-" * len(header)]
    for m in metrics_list:
        vals = []
        for k in keys:
            v = m.get(k)
            vals.append("%10s" % ("-" if v is None else "%.4f" % v))
        lines.append("%-10s" % m.get("model_nm", "?") + "".join(vals))
    # gap between in-time and out-of-time AUC, anything above 0.03 gets a flag
    for m in metrics_list:
        if m.get("auc") is not None and m.get("oot_auc") is not None:
            gap = m["auc"] - m["oot_auc"]
            flag = "  <-- unstable" if gap > 0.03 else ""
            lines.append("%s in-time vs oot gap %.4f%s" % (m.get("model_nm"), gap, flag))
    for ln in lines:
        print(ln)
    return lines


def format_importance_table(imp_df, top_n=25, width=40):
    """Text table of feature importances with a crude bar, for the run log and the model card.

    Args:
        imp_df (pandas.DataFrame): Columns feature, importance.
        top_n (int): Rows to show.
        width (int): Width of the bar in characters.

    Returns:
        str: The table.
    """
    if imp_df is None or not len(imp_df):
        return "(no importances)"
    top = imp_df.sort_values("importance", ascending=False).head(top_n)
    max_imp = float(top["importance"].max()) or 1.0
    total = float(imp_df["importance"].sum()) or 1.0
    out = []
    cum = 0.0
    for rank, (feat, imp) in enumerate(zip(top["feature"], top["importance"]), start=1):
        cum += imp / total
        bar = "#" * int(round(width * imp / max_imp))
        out.append("%3d %-32s %7.4f %6.1f%% %s" % (rank, feat[:32], imp, 100 * cum, bar))
    return "\n".join(out)


def model_card_text(metrics_list, imp_tables, run_date):
    # longer text version for the MRM submission folder (write_model_card has the short one)
    parts = []
    parts.append("ATTRITION MODEL - %s %s" % (cfg.model_nm, cfg.model_version))
    parts.append("=" * 60)
    parts.append("Purpose: rank retail customers by risk of closing the relationship within 3 months.")
    parts.append("Population: active customers with at least one product at the observation month.")
    parts.append("Run date: %s, training months: %s, holdout: %s" % (
        run_date, ", ".join(cfg.training_dates), ", ".join(cfg.holdout_dates)))
    parts.append("Sampling: non-attriters downsampled to %.0f:1, stratified %.0f/%.0f split." % (
        NEG_POS_RATIO, 100 * TRAIN_FRACTION, 100 * (1 - TRAIN_FRACTION)))
    parts.append("")
    parts.append("Performance")
    parts.extend(summarise_metrics(metrics_list))
    for name, table in imp_tables.items():
        parts.append("")
        parts.append("Top features - %s" % name)
        parts.append(table)
    parts.append("")
    parts.append("Limitations: no macro variables; contacted customers are not excluded from training labels.")
    return "\n".join(parts)


def write_model_card_text(text, run_date, out_dir=METRIC_DIR):
    os.makedirs(out_dir, exist_ok=True)
    path = os.path.join(out_dir, "model_card_long_%s.txt" % run_date)
    with open(path, "w") as fh:
        fh.write(text + "\n")
    print("long model card ->", path)
    return path


def debug_dump(df, n=5):
    # prints a few rows of the main columns, used from the notebook
    cols = [KEY, "period", LABEL] + [c for c in cfg.sklearn_feature_cols if c in df.columns]
    df.select(*cols).show(n, False)
    print(df.count())


if __name__ == "__main__":
    spark = session_init()
    rd = sys.argv[1] if len(sys.argv) > 1 else cfg.scoring_date
    main(spark, rd)
    spark.stop()
