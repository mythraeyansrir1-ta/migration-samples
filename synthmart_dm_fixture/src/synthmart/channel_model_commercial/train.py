import os, sys, time
import json
import pickle
import itertools

import numpy as np
import pandas as pd
from sklearn.ensemble import GradientBoostingClassifier
from sklearn.model_selection import train_test_split, StratifiedKFold
from sklearn.metrics import accuracy_score, f1_score, classification_report, confusion_matrix

from pyspark.sql import DataFrame as DF, SparkSession
import pyspark.sql.functions as F

from sparkprofile.create_spark_instance import generate_spark_instance
from synthmart.channel_model_commercial.config import cfg, LOCAL_OUT, DEBUG
from synthmart.channel_model_commercial.constants import LABEL_INDEX, INDEX_LABEL, PREF_UNKNOWN, MIN_ACTIVITY
from synthmart.channel_model_commercial.build_features import model_frame, prev_period
from synthmart.channel_model_commercial.segment_rules import SegmentRules


# Hybrid model: ops rules handle the low-activity customers, a GBT (sklearn) handles the rest.
# The fitted model is pickled and stored on HDFS next to the spark models so score.py can find it
# by run date like everything else in ModelObj.

PARAM_GRID = {
    "n_estimators": [100, 150],
    "max_depth": [3, 4],
    "learning_rate": [0.05, 0.08],
}

# grid used for the first model, too slow on the edge node
# PARAM_GRID = {"n_estimators": [100, 200, 400], "max_depth": [3, 4, 5, 6], "learning_rate": [0.03, 0.05, 0.1]}


class HybridChannelModel(object):
    """Rules + GBT. Picklable, no spark objects inside."""

    def __init__(self, feature_cols, gbt_params=None, min_prob=0.4, rules=None):

        self.feature_cols = list(feature_cols)

        self.gbt_params = dict(gbt_params or cfg.gbt_params)

        self.min_prob = min_prob

        self.rules = rules or SegmentRules()

        self.gbt = None

        self.classes_ = None

        self.trained_on = None


    def fit(self, pdf, label_col="label"):

        X = pdf[self.feature_cols].fillna(0).values

        y = pdf[label_col].values

        self.gbt = GradientBoostingClassifier(**self.gbt_params)

        self.gbt.fit(X, y)

        self.classes_ = list(self.gbt.classes_)

        self.trained_on = len(pdf)

        return self


    def predict_proba(self, pdf):

        X = pdf[self.feature_cols].fillna(0).values

        return self.gbt.predict_proba(X)


    def predict(self, pdf):
        """Returns (label, prob, source) per row; source is MODEL or RULE."""

        probs = self.predict_proba(pdf)

        out = []

        records = pdf.to_dict("records")

        for rec, p in zip(records, probs):
            i = int(np.argmax(p))
            label = INDEX_LABEL[self.classes_[i]]
            prob = float(p[i])
            act = sum(float(rec.get(k) or 0) for k in ("branch_visits", "online_sessions", "rm_contacts", "wire_cnt", "ach_cnt"))
            if act < MIN_ACTIVITY or prob < self.min_prob:
                rule_label = self.rules.classify(rec)
                if rule_label != PREF_UNKNOWN:
                    out.append((rule_label, prob, "RULE"))
                    continue
            out.append((label, prob, "MODEL"))

        return out


def training_frame(spark: SparkSession, periods) -> DF:
    # features at t, label = observed preferred channel at t+1
    frames = []
    for p in periods[1:]:
        feat = model_frame(spark, p)
        nxt = [q for q in periods if prev_period(q) == p]
        if not nxt:
            continue
        lab = spark.sql(f"""
            SELECT cust_id, pref_channel AS next_pref
            FROM {cfg.feature_table}
            WHERE period = '{nxt[0]}' AND pref_channel != 'UNK'
        """)
        frames.append(feat.join(lab, "cust_id").withColumn("feat_period", F.lit(p)))
    df = frames[0]
    for f in frames[1:]:
        df = df.unionByName(f)
    return df


def to_pandas_sample(df: DF, fraction: float, seed: int = 2025) -> pd.DataFrame:
    # stratified-ish: sample each label with the same fraction
    labels = list(LABEL_INDEX.keys())
    sampled = df.sampleBy("next_pref", {lab: fraction for lab in labels}, seed=seed)
    cols = ["cust_id", "feat_period", "next_pref"] + [c for c in cfg.feature_cols if c != "cust_id"]
    pdf = sampled.select(*cols).toPandas()
    pdf["label"] = pdf["next_pref"].map(LABEL_INDEX)
    pdf = pdf[pdf["label"].notnull()].copy()
    pdf["label"] = pdf["label"].astype(int)
    print("training sample", pdf.shape, pdf["next_pref"].value_counts().to_dict())
    return pdf


def grid_search(pdf: pd.DataFrame, feature_cols, n_splits: int = 3) -> dict:
    """Small manual grid search with stratified folds (GridSearchCV used too much memory).

    Args:
        pdf (pandas.DataFrame): Training sample with a label column.
        feature_cols (list): Model features.
        n_splits (int): Number of folds.

    Returns:
        dict: best params plus the macro f1 they scored.
    """
    X = pdf[feature_cols].fillna(0).values
    y = pdf["label"].values
    skf = StratifiedKFold(n_splits=n_splits, shuffle=True, random_state=7)
    keys = sorted(PARAM_GRID)
    best, best_f1 = None, -1.0
    for combo in itertools.product(*[PARAM_GRID[k] for k in keys]):
        params = dict(zip(keys, combo))
        params.update({"subsample": cfg.gbt_params["subsample"], "random_state": cfg.gbt_params["random_state"]})
        scores = []
        for tr, va in skf.split(X, y):
            m = GradientBoostingClassifier(**params).fit(X[tr], y[tr])
            scores.append(f1_score(y[va], m.predict(X[va]), average="macro"))
        f1 = float(np.mean(scores))
        print("grid", params, "f1=%.4f" % f1)
        if f1 > best_f1:
            best, best_f1 = params, f1
    return {"params": best, "f1_macro": best_f1}


def evaluate(model: HybridChannelModel, test: pd.DataFrame) -> dict:
    preds = model.predict(test)
    y_true = [INDEX_LABEL[i] for i in test["label"]]
    y_pred = [p[0] for p in preds]
    src = pd.Series([p[2] for p in preds]).value_counts().to_dict()
    labels = list(LABEL_INDEX.keys())
    res = {
        "accuracy": accuracy_score(y_true, y_pred),
        "f1_macro": f1_score(y_true, y_pred, average="macro"),
        "confusion": confusion_matrix(y_true, y_pred, labels=labels).tolist(),
        "source_mix": src,
        "n_test": len(test),
    }
    print(classification_report(y_true, y_pred, labels=labels, zero_division=0))
    print("accuracy %.4f  f1 %.4f  sources %s" % (res["accuracy"], res["f1_macro"], src))
    return res


def rules_only_baseline(test: pd.DataFrame) -> dict:
    # what we had before the model: rules for everyone, UNK counted as a miss
    rules = SegmentRules()
    y_true = [INDEX_LABEL[i] for i in test["label"]]
    y_pred = rules.classify_many(test.to_dict("records"))
    res = {
        "accuracy": accuracy_score(y_true, y_pred),
        "f1_macro": f1_score(y_true, y_pred, average="macro", labels=list(LABEL_INDEX.keys()), zero_division=0),
        "unknown_share": float(np.mean([p == PREF_UNKNOWN for p in y_pred])),
    }
    print("rules only baseline", res)
    return res


def calibration_table(model: HybridChannelModel, test: pd.DataFrame, bins: int = 10) -> pd.DataFrame:
    # max class probability vs hit rate, the IQ app shows the probability so it should mean something
    probs = model.predict_proba(test)
    top = probs.max(axis=1)
    pred = np.asarray(model.classes_)[probs.argmax(axis=1)]
    hit = (pred == test["label"].values).astype(float)
    df = pd.DataFrame({"prob": top, "hit": hit})
    df["bin"] = pd.cut(df["prob"], bins=np.linspace(0, 1, bins + 1), include_lowest=True)
    tab = df.groupby("bin", observed=True).agg(n=("hit", "size"), avg_prob=("prob", "mean"), hit_rate=("hit", "mean"))
    tab["gap"] = tab["avg_prob"] - tab["hit_rate"]
    print(tab.to_string())
    return tab.reset_index()


def period_stability(model: HybridChannelModel, pdf: pd.DataFrame) -> dict:
    # accuracy by feature period, a big drop in the newest period means retrain sooner
    out = {}
    for p, grp in pdf.groupby("feat_period"):
        preds = [x[0] for x in model.predict(grp)]
        truth = [INDEX_LABEL[i] for i in grp["label"]]
        out[p] = round(accuracy_score(truth, preds), 4)
    print("accuracy by period", out)
    return out


def feature_importance(model: HybridChannelModel) -> pd.DataFrame:
    imp = pd.DataFrame({"feature": model.feature_cols, "importance": model.gbt.feature_importances_})
    return imp.sort_values("importance", ascending=False).reset_index(drop=True)


def plot_importance(imp: pd.DataFrame, path: str = "output/plots/channel_comm_importance.png", top_n: int = 16) -> str:
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    d = os.path.dirname(path)
    if d and not os.path.exists(d):
        os.makedirs(d)
    top = imp.head(top_n).iloc[::-1]
    fig, ax = plt.subplots(figsize=(7, 5))
    ax.barh(top["feature"], top["importance"], color="#4c72b0")
    ax.set_title("Commercial channel GBT - feature importance")
    fig.tight_layout()
    fig.savefig(path, dpi=100)
    plt.close(fig)
    return path


def save_model(spark: SparkSession, model: HybridChannelModel, meta: dict) -> str:
    # pickled bytes as a one-element pickle file under ModelObj
    blob = pickle.dumps(model, protocol=4)
    path = cfg.model_path
    print("saving model (%s bytes) to %s" % (len(blob), path))
    spark.sparkContext.parallelize([blob], 1).saveAsPickleFile(path)
    # local copy of the metadata for the model doc
    if not os.path.exists(LOCAL_OUT):
        os.makedirs(LOCAL_OUT)
    with open(os.path.join(LOCAL_OUT, "model_gbt_comm_meta.json"), "w") as fh:
        json.dump(meta, fh, indent=2, default=str)
    return path


def main(spark: SparkSession, periods=None, tune: bool = False):
    periods = periods or cfg.train_periods
    t0 = time.time()

    df = training_frame(spark, periods)
    df = df.cache()
    print("training rows", df.count())

    pdf = to_pandas_sample(df, cfg.sample_fraction)
    df.unpersist()

    feats = [c for c in cfg.feature_cols if c in pdf.columns]
    missing = sorted(set(cfg.feature_cols) - set(feats))
    if missing:
        print("WARNING: features missing from the frame:", missing)

    train, test = train_test_split(pdf, test_size=0.25, random_state=11, stratify=pdf["label"])

    params = dict(cfg.gbt_params)
    if tune:
        best = grid_search(train, feats)
        params = best["params"]
        print("best params", best)

    model = HybridChannelModel(feats, params, min_prob=cfg.min_prob).fit(train)
    metrics = evaluate(model, test)
    metrics["baseline"] = rules_only_baseline(test)
    metrics["by_period"] = period_stability(model, test)
    if DEBUG:
        calibration_table(model, test)
    imp = feature_importance(model)
    print(imp.head(15).to_string())
    print("importance plot", plot_importance(imp))

    meta = {
        "run_date": cfg.run_date,
        "periods": periods,
        "params": params,
        "metrics": metrics,
        "features": feats,
        "importance": imp.to_dict("records"),
        "train_rows": len(train),
        "secs": round(time.time() - t0, 1),
    }
    path = save_model(spark, model, meta)
    print("done", path)
    return meta


if __name__ == "__main__":
    spark = generate_spark_instance(total_memory=120, total_vcpu=4, app_name="channel_comm_train")
    main(spark, tune="--tune" in sys.argv)
    spark.stop()
