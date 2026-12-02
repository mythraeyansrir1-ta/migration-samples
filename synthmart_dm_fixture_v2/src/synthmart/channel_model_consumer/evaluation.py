"""Evaluation helpers for the consumer channel models (pandas / sklearn only)."""
import json
import os

import numpy as np
import pandas as pd
from sklearn.metrics import (
    accuracy_score,
    precision_score,
    recall_score,
    f1_score,
    classification_report,
    confusion_matrix,
    log_loss,
)

from synthmart.channel_model_consumer.constants import CHANNELS, IDX_TO_CHANNEL
from synthmart.channel_model_consumer.utils import ensure_dir


def to_names(idx):
    return [IDX_TO_CHANNEL.get(int(i), "UNK") for i in idx]


def basic_metrics(y_true, y_pred):
    """Accuracy and macro / weighted precision, recall, f1.

    Args:
        y_true (list): True channel names.
        y_pred (list): Predicted channel names.

    Returns:
        dict: Metric name -> value.
    """
    return {
        "accuracy": accuracy_score(y_true, y_pred),
        "precision_macro": precision_score(y_true, y_pred, labels=CHANNELS, average="macro", zero_division=0),
        "recall_macro": recall_score(y_true, y_pred, labels=CHANNELS, average="macro", zero_division=0),
        "f1_macro": f1_score(y_true, y_pred, labels=CHANNELS, average="macro", zero_division=0),
        "f1_weighted": f1_score(y_true, y_pred, labels=CHANNELS, average="weighted", zero_division=0),
    }


def per_class(y_true, y_pred):
    rep = classification_report(y_true, y_pred, labels=CHANNELS, output_dict=True, zero_division=0)
    rows = []
    for ch in CHANNELS:
        r = rep.get(ch, {})
        rows.append({"channel": ch, "precision": r.get("precision"), "recall": r.get("recall"),
                     "f1": r.get("f1-score"), "support": r.get("support")})
    return pd.DataFrame(rows)


def confusion(y_true, y_pred):
    return confusion_matrix(y_true, y_pred, labels=CHANNELS)


def top2_accuracy(y_true, probs, classes):
    # is the true channel in the top two? the IQ card shows two channels so this matters
    probs = np.asarray(probs)
    top2 = np.argsort(-probs, axis=1)[:, :2]
    cls = np.asarray(classes)
    hits = [t in cls[row] for t, row in zip(y_true, top2)]
    return float(np.mean(hits)) if hits else 0.0


def multiclass_logloss(y_true, probs, classes):
    try:
        return float(log_loss(y_true, probs, labels=list(classes)))
    except ValueError as e:
        print("log loss failed:", e)
        return None


def compare_models(results):
    # results: dict model name -> metrics dict; prints a small table
    df = pd.DataFrame(results).T
    cols = [c for c in ["accuracy", "f1_macro", "f1_weighted", "top2_accuracy"] if c in df.columns]
    print(df[cols].round(4).to_string())
    return df


def agreement(pred_a, pred_b):
    a = np.asarray(pred_a)
    b = np.asarray(pred_b)
    return float((a == b).mean()) if len(a) else 0.0


def per_period(df_pred, period_col="feat_period", true_col="label", pred_col="prediction"):
    # pandas frame with a period column -> accuracy per period
    out = {}
    for p, g in df_pred.groupby(period_col):
        out[p] = round(accuracy_score(g[true_col], g[pred_col]), 4)
    return out


def save_report(metrics, name="cons_eval.json", out_dir="output"):
    path = ensure_dir(os.path.join(out_dir, name))
    with open(path, "w") as fh:
        json.dump(metrics, fh, indent=2, default=str)
    return path


def evaluate_all(y_true_idx, pred_idx, probs=None, classes=None, name="model"):
    y_true = to_names(y_true_idx)
    y_pred = to_names(pred_idx)
    m = basic_metrics(y_true, y_pred)
    if probs is not None and classes is not None:
        m["top2_accuracy"] = top2_accuracy(list(y_true_idx), probs, classes)
        m["log_loss"] = multiclass_logloss(list(y_true_idx), probs, classes)
    m["confusion"] = confusion(y_true, y_pred).tolist()
    print(name, {k: (round(v, 4) if isinstance(v, float) else v) for k, v in m.items() if k != "confusion"})
    print(per_class(y_true, y_pred).round(3).to_string())
    return m
