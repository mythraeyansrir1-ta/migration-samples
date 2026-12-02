# sklearn version of the attrition RF.
# The Spark model is the one that scores the full base; this one exists because SHAP (TreeExplainer)
# needs a sklearn tree model. Trained on the 10 sklearn_feature_cols only.
import os
import sys
import time
import json
import pickle
import warnings

import numpy as np
import pandas as pd
import joblib
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

from sklearn.ensemble import RandomForestClassifier
from sklearn.model_selection import train_test_split, StratifiedKFold
from sklearn.metrics import (
    classification_report,
    confusion_matrix,
    accuracy_score,
    precision_score,
    recall_score,
    f1_score,
    roc_auc_score,
    average_precision_score,
)

import pyspark.sql.functions as F
from pyspark.sql import DataFrame as DF, SparkSession

from synthmart.ml_model import config
from synthmart.ml_model.config import spark_model_config
from synthmart.ml_model.Utils.session_init import session_init
from synthmart.ml_model.Utils.dates import to_period
from synthmart.ml_model.Utils.metrics import ks_statistic, lift_table
from synthmart.ml_model.Utils.plotting import save_feature_importance, save_confusion_matrix, save_lift_chart
from synthmart.ml_model.Utils.model_io import save_sklearn_model

warnings.filterwarnings("ignore", category=FutureWarning)

# Creating variables
data_mart_name = config.data_mart_name
FEATURES = list(spark_model_config.sklearn_feature_cols)
LABEL = spark_model_config.label_col
KEY = spark_model_config.key_col
MODEL_FILE = spark_model_config.sklearn_model_file          # models/attrition_rf_v3.pkl
# MODEL_FILE = "models/attrition_rf_v2.pkl"
PLOT_DIR = spark_model_config.plot_dir
SEED = config.SEED
MAX_ROWS = 3000000          # driver has 64g, 3M x 12 floats is fine
TEST_SIZE = 0.25

RF_KWARGS = dict(
    n_estimators=300,
    max_depth=10,
    min_samples_leaf=50,
    max_features="sqrt",
    class_weight="balanced_subsample",
    n_jobs=-1,
    random_state=SEED,
)
# RF_KWARGS_V2 = dict(n_estimators=150, max_depth=8, min_samples_leaf=100, n_jobs=8)


def model_input_path(run_date):
    period = to_period(run_date)
    return "/tables/" + str(data_mart_name) + "/MODEL_INPUT/FD_MODEL_INPUT_" + str(run_date) + "/" + str(period) + ".parquet"


def read_training_rows(spark, dates):
    frames = []
    for dt in dates:
        df = session_init().read.parquet(model_input_path(dt)).where(F.col("period") == to_period(dt))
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
    sel = [F.col(KEY), F.col("period"), F.col(LABEL).cast("int").alias(LABEL)]
    for c in FEATURES:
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
    for c in FEATURES:
        if pdf[c].isnull().all():
            print("feature all null, filling 0:", c)
            pdf[c] = 0.0
        else:
            pdf[c] = pdf[c].fillna(pdf[c].median())
    pdf[LABEL] = pdf[LABEL].astype(int)
    print("clean: %d -> %d rows" % (before, len(pdf)))
    return pdf


def describe_pandas(pdf: pd.DataFrame) -> None:
    print(pdf[FEATURES + [LABEL]].describe().T)
    print("label rate by period:")
    print(pdf.groupby("period")[LABEL].mean())


def split(pdf: pd.DataFrame, holdout_period=None):
    if holdout_period and holdout_period in set(pdf["period"]):
        oot = pdf[pdf["period"] == holdout_period]
        intime = pdf[pdf["period"] != holdout_period]
    else:
        oot = None
        intime = pdf
    X = intime[FEATURES].values
    y = intime[LABEL].values
    X_train, X_test, y_train, y_test = train_test_split(X, y, test_size=TEST_SIZE, stratify=y, random_state=SEED)
    return X_train, X_test, y_train, y_test, oot


def fit_rf(X_train, y_train, **kwargs):
    params = dict(RF_KWARGS)
    params.update(kwargs)
    rf = RandomForestClassifier(**params)
    t0 = time.time()
    rf.fit(X_train, y_train)
    print("sklearn RF fit in %.1f min" % ((time.time() - t0) / 60))
    return rf


def evaluate(rf, X, y, name="test", threshold=0.5):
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


def cross_validate(X, y, n_splits=3):
    # quick 3-fold check that the test split was not lucky
    skf = StratifiedKFold(n_splits=n_splits, shuffle=True, random_state=SEED)
    aucs = []
    for i, (tr, te) in enumerate(skf.split(X, y)):
        rf = RandomForestClassifier(**dict(RF_KWARGS, n_estimators=100))
        rf.fit(X[tr], y[tr])
        auc = roc_auc_score(y[te], rf.predict_proba(X[te])[:, 1])
        print("fold", i, "auc %.4f" % auc)
        aucs.append(auc)
    print("cv auc mean %.4f std %.4f" % (np.mean(aucs), np.std(aucs)))
    return aucs


def importance_plot(rf, name="sk_rf"):
    imps = rf.feature_importances_
    path = os.path.join(PLOT_DIR, "importance_%s.png" % name)
    save_feature_importance(FEATURES, list(imps), path, top_n=len(FEATURES), title="sklearn RF importance")
    std = np.std([t.feature_importances_ for t in rf.estimators_], axis=0)
    fig, ax = plt.subplots(figsize=(8, 4))
    order = np.argsort(imps)[::-1]
    ax.bar(range(len(FEATURES)), imps[order], yerr=std[order], color="#8172b2")
    ax.set_xticks(range(len(FEATURES)))
    ax.set_xticklabels([FEATURES[i] for i in order], rotation=45, ha="right", fontsize=8)
    ax.set_title("importance with tree std")
    fig.tight_layout()
    fig.savefig(os.path.join(PLOT_DIR, "importance_%s_std.png" % name), dpi=110)
    plt.close(fig)
    return dict(zip(FEATURES, imps))


def permutation_importance_manual(rf, X, y, n_repeats=3):
    # sklearn.inspection is not on the cluster version, so done by hand
    rng = np.random.RandomState(SEED)
    base = roc_auc_score(y, rf.predict_proba(X)[:, 1])
    out = {}
    for j, c in enumerate(FEATURES):
        drops = []
        for _ in range(n_repeats):
            Xp = X.copy()
            rng.shuffle(Xp[:, j])
            drops.append(base - roc_auc_score(y, rf.predict_proba(Xp)[:, 1]))
        out[c] = float(np.mean(drops))
    for c, v in sorted(out.items(), key=lambda kv: -kv[1]):
        print("perm importance %-22s %.5f" % (c, v))
    return out


def threshold_sweep(y, proba):
    rows = []
    for t in np.arange(0.05, 0.95, 0.05):
        pred = (proba >= t).astype(int)
        rows.append({
            "threshold": round(float(t), 2),
            "precision": precision_score(y, pred, zero_division=0),
            "recall": recall_score(y, pred, zero_division=0),
            "f1": f1_score(y, pred, zero_division=0),
        })
    df = pd.DataFrame(rows)
    fig, ax = plt.subplots(figsize=(7, 4))
    for m in ["precision", "recall", "f1"]:
        ax.plot(df["threshold"], df[m], label=m)
    ax.set_xlabel("threshold")
    ax.legend()
    fig.savefig(os.path.join(PLOT_DIR, "sk_threshold_sweep.png"), dpi=110)
    plt.close(fig)
    return df


def compare_with_spark_scores(spark, pdf_test_ids, proba, run_date):
    # sanity check against the spark RF scores of the same customers (if scored already)
    ids = pd.DataFrame({KEY: pdf_test_ids, "sk_score": proba})
    sdf = spark.createDataFrame(ids)
    sdf.createOrReplaceTempView("sk_test_scores")
    cmp = spark.sql(f"""
        SELECT corr(s.score, k.sk_score) AS score_corr, count(*) AS n
        FROM sk_test_scores k
        JOIN SYNTH_MART.mart_attrition_scores s
          ON s.cust_id = k.cust_id
        WHERE s.run_date = '{run_date}' AND s.model_nm = '{spark_model_config.model_nm}'
    """).first()
    print("spark vs sklearn score correlation:", cmp["score_corr"], "on", cmp["n"], "customers")
    return cmp


def check_feature_drift_vs_v2(pdf, meta_path=MODEL_FILE.replace("v3", "v2") + ".meta.json"):
    # compares the training means with the ones stored next to the v2 pickle (if it is still there)
    if not os.path.exists(meta_path):
        print("no v2 metadata at", meta_path)
        return None
    with open(meta_path) as fh:
        old = json.load(fh)
    old_means = old.get("feature_means", {})
    for c in FEATURES:
        if c in old_means and old_means[c]:
            chg = (pdf[c].mean() - old_means[c]) / abs(old_means[c])
            print("%-22s v2 mean %.3f now %.3f (%+.1f%%)" % (c, old_means[c], pdf[c].mean(), 100 * chg))
    return old_means


def feature_means(pdf):
    return {c: float(pdf[c].mean()) for c in FEATURES}


def report_to_frame(y, pred):
    # classification_report as a DataFrame for the csv in output/metrics
    rep = classification_report(y, pred, target_names=["retained", "attrited"], output_dict=True)
    df = pd.DataFrame(rep).T.reset_index().rename(columns={"index": "class"})
    return df


def save_report(y, proba, threshold=0.5, out_path="output/metrics/sk_classification_report.csv"):
    pred = (proba >= threshold).astype(int)
    df = report_to_frame(y, pred)
    d = os.path.dirname(out_path)
    if d and not os.path.exists(d):
        os.makedirs(d)
    df.to_csv(out_path, index=False)
    print(df)
    return out_path


def metrics_table(metrics):
    # train / test / oot side by side, plain text for the log
    sets = [s for s in ("train", "test", "oot") if s in metrics]
    keys = ["accuracy", "precision", "recall", "f1", "auc", "avg_precision", "ks"]
    lines = ["%-14s" % "metric" + "".join("%10s" % s for s in sets)]
    for k in keys:
        row = "%-14s" % k
        for s in sets:
            v = metrics[s].get(k)
            row += "%10s" % ("-" if v is None else "%.4f" % v)
        lines.append(row)
    txt = "\n".join(lines)
    print(txt)
    return txt


# def balanced_rf_test(X_train, y_train):
#     # imblearn BalancedRandomForest, not installed on the cluster image
#     from imblearn.ensemble import BalancedRandomForestClassifier
#     brf = BalancedRandomForestClassifier(n_estimators=300, max_depth=10, n_jobs=-1)
#     brf.fit(X_train, y_train)
#     return brf


def save(rf, metrics, importances):
    meta = {
        "features": FEATURES,
        "label": LABEL,
        "params": RF_KWARGS,
        "metrics": metrics,
        "importances": importances,
        "sklearn_version": __import__("sklearn").__version__,
        "trained": time.strftime("%Y-%m-%d %H:%M:%S"),
    }
    path = save_sklearn_model(rf, MODEL_FILE, meta)
    # same thing again with plain joblib, the SHAP job used to load models/ directly
    joblib.dump(rf, MODEL_FILE, compress=3)
    with open(MODEL_FILE.replace(".pkl", "_features.pkl"), "wb") as fh:
        pickle.dump(FEATURES, fh)
    return path


def learning_curve_manual(X_train, y_train, X_test, y_test, fractions=(0.1, 0.25, 0.5, 0.75, 1.0)):
    # how much would more data help - train on growing slices of the training set
    rows = []
    rng = np.random.RandomState(SEED)
    idx_all = rng.permutation(len(X_train))
    for frac in fractions:
        n = int(len(idx_all) * frac)
        idx = idx_all[:n]
        rf = RandomForestClassifier(**dict(RF_KWARGS, n_estimators=100))
        rf.fit(X_train[idx], y_train[idx])
        tr_auc = roc_auc_score(y_train[idx], rf.predict_proba(X_train[idx])[:, 1])
        te_auc = roc_auc_score(y_test, rf.predict_proba(X_test)[:, 1])
        rows.append({"fraction": frac, "n": n, "train_auc": tr_auc, "test_auc": te_auc})
        print("learning curve %.2f n=%d train=%.4f test=%.4f" % (frac, n, tr_auc, te_auc))
    lc = pd.DataFrame(rows)
    fig, ax = plt.subplots(figsize=(7, 4))
    ax.plot(lc["n"], lc["train_auc"], marker="o", label="train")
    ax.plot(lc["n"], lc["test_auc"], marker="o", label="test")
    ax.set_xlabel("training rows")
    ax.set_ylabel("AUC")
    ax.legend()
    fig.savefig(os.path.join(PLOT_DIR, "sk_learning_curve.png"), dpi=110)
    plt.close(fig)
    return lc


def calibration_by_decile(y, proba):
    df = pd.DataFrame({"y": y, "p": proba})
    df["decile"] = pd.qcut(df["p"].rank(method="first"), 10, labels=False) + 1
    cal = df.groupby("decile").agg(mean_p=("p", "mean"), obs=("y", "mean"), n=("y", "size")).reset_index()
    cal["ratio"] = cal["obs"] / cal["mean_p"].replace(0, np.nan)
    print(cal)
    return cal


def period_metrics(pdf, rf):
    # AUC month by month - should be flat if the model is stable
    out = {}
    for p, grp in pdf.groupby("period"):
        if grp[LABEL].nunique() < 2:
            continue
        out[p] = roc_auc_score(grp[LABEL].values, rf.predict_proba(grp[FEATURES].values)[:, 1])
        print("period %s auc %.4f n=%d" % (p, out[p], len(grp)))
    return out


def tree_depth_stats(rf):
    depths = [est.tree_.max_depth for est in rf.estimators_]
    leaves = [est.tree_.n_leaves for est in rf.estimators_]
    print("trees=%d depth min/mean/max=%d/%.1f/%d leaves mean=%.0f" % (
        len(depths), min(depths), np.mean(depths), max(depths), np.mean(leaves)))
    return {"depth_mean": float(np.mean(depths)), "leaves_mean": float(np.mean(leaves))}


def save_test_predictions(y, proba, out_path="output/metrics/sk_test_predictions.csv"):
    d = os.path.dirname(out_path)
    if d and not os.path.exists(d):
        os.makedirs(d)
    pd.DataFrame({"y": y, "p": proba}).to_csv(out_path, index=False)
    return out_path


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


def main(spark: SparkSession, run_date=None, dates=None, do_cv=False):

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
    sdf = to_float_frame(sdf).cache()

    # big pull to the driver
    pdf = spark_to_pandas(spark, sdf)
    sdf.unpersist()

    pdf = clean_pandas(pdf)
    describe_pandas(pdf)
    check_feature_drift_vs_v2(pdf)
    means = feature_means(pdf)
    print("feature means:", json.dumps(means, indent=1))

    X_train, X_test, y_train, y_test, oot = split(pdf, holdout)
    print("train", X_train.shape, "test", X_test.shape, "oot", None if oot is None else oot.shape)

    if do_cv:
        cross_validate(X_train, y_train)

    rf = fit_rf(X_train, y_train)

    metrics = {}
    m_train, _ = evaluate(rf, X_train, y_train, "train")
    m_test, proba_test = evaluate(rf, X_test, y_test, "test")
    metrics["train"] = m_train
    metrics["test"] = m_test

    if oot is not None and len(oot):
        m_oot, proba_oot = evaluate(rf, oot[FEATURES].values, oot[LABEL].values, "oot")
        metrics["oot"] = m_oot
        lt = lift_table(oot[LABEL].values, proba_oot)
        save_lift_chart(lt, os.path.join(PLOT_DIR, "sk_lift_oot.png"), title="sklearn RF lift (oot)")
        print(lt)

    print("train auc %.4f test auc %.4f (gap %.4f)" % (m_train["auc"], m_test["auc"], m_train["auc"] - m_test["auc"]))
    metrics_table(metrics)

    importances = importance_plot(rf)
    calibration_by_decile(y_test, proba_test)
    period_metrics(pdf, rf)
    metrics["trees"] = tree_depth_stats(rf)
    save_test_predictions(y_test, proba_test)
    save_report(y_test, proba_test)
    if os.getenv("SYNTH_LEARNING_CURVE", "0") == "1":
        learning_curve_manual(X_train, y_train, X_test, y_test)

    perm = permutation_importance_manual(rf, X_test[:50000], y_test[:50000])
    sweep = threshold_sweep(y_test, proba_test)
    print(sweep)

    save(rf, metrics, {"impurity": importances, "permutation": perm})

    with open(os.path.join(PLOT_DIR, "..", "sk_rf_metrics.json"), "w") as fh:
        json.dump(metrics, fh, indent=1, default=str)

    if oot is not None and len(oot):
        try:
            compare_with_spark_scores(spark, oot[KEY].values, proba_oot, run_date)
        except Exception as e:
            print("score comparison skipped:", e)

    return rf, metrics


# old xgboost attempt - xgboost is not installed on the cluster
# import xgboost as xgb
# clf = xgb.XGBClassifier(n_estimators=400, max_depth=5, learning_rate=0.05, subsample=0.8)
# clf.fit(X_train, y_train, eval_set=[(X_test, y_test)], eval_metric="auc", early_stopping_rounds=20)
# print(roc_auc_score(y_test, clf.predict_proba(X_test)[:, 1]))   # 0.781, same as RF


if __name__ == "__main__":
    spark = session_init()
    main(spark, do_cv="--cv" in sys.argv)
    spark.stop()
