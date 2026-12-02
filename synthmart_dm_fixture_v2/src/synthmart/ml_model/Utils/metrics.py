"""Small metric helpers shared by training and monitoring (pandas / numpy only)."""
import numpy as np
import pandas as pd


def ks_statistic(y_true, y_score):
    """Kolmogorov-Smirnov separation between attriters and non-attriters.

    Args:
        y_true (array-like): 0/1 labels.
        y_score (array-like): Model scores.

    Returns:
        float: Max distance between the two cumulative distributions.
    """
    df = pd.DataFrame({"y": np.asarray(y_true), "s": np.asarray(y_score)})
    df = df.sort_values("s", ascending=False)
    pos = (df["y"] == 1).sum()
    neg = (df["y"] == 0).sum()
    if pos == 0 or neg == 0:
        return 0.0
    cum_pos = (df["y"] == 1).cumsum() / float(pos)
    cum_neg = (df["y"] == 0).cumsum() / float(neg)
    return float(np.max(np.abs(cum_pos - cum_neg)))


def lift_table(y_true, y_score, n_bins=10):
    """Builds a decile lift table.

    Args:
        y_true (array-like): 0/1 labels.
        y_score (array-like): Model scores.
        n_bins (int): Number of bins (deciles by default).

    Returns:
        pandas.DataFrame: One row per decile with counts, rate and lift.
    """
    df = pd.DataFrame({"y": np.asarray(y_true), "s": np.asarray(y_score)})
    df["decile"] = pd.qcut(df["s"].rank(method="first", ascending=False), n_bins, labels=False) + 1
    base_rate = df["y"].mean() if len(df) else 0.0
    out = df.groupby("decile").agg(cust_cnt=("y", "size"), attr_cnt=("y", "sum"), min_score=("s", "min"),
                                   max_score=("s", "max")).reset_index()
    out["attr_rate"] = out["attr_cnt"] / out["cust_cnt"]
    out["lift"] = out["attr_rate"] / base_rate if base_rate else 0.0
    out["cum_capture"] = out["attr_cnt"].cumsum() / max(1, out["attr_cnt"].sum())
    return out


def gini_from_auc(auc):
    return 2.0 * float(auc) - 1.0


def safe_div(a, b, default=0.0):
    try:
        return float(a) / float(b) if b else default
    except (TypeError, ValueError):
        return default


def psi(expected_pct, actual_pct, eps=1e-4):
    """Population stability index for two aligned bin distributions.

    Args:
        expected_pct (array-like): Baseline share per bin.
        actual_pct (array-like): Current share per bin.
        eps (float): Floor to avoid log(0).

    Returns:
        float: PSI value.
    """
    e = np.clip(np.asarray(expected_pct, dtype=float), eps, None)
    a = np.clip(np.asarray(actual_pct, dtype=float), eps, None)
    return float(np.sum((a - e) * np.log(a / e)))


def confusion_counts(y_true, y_pred):
    y_true = np.asarray(y_true)
    y_pred = np.asarray(y_pred)
    tp = int(((y_true == 1) & (y_pred == 1)).sum())
    fp = int(((y_true == 0) & (y_pred == 1)).sum())
    fn = int(((y_true == 1) & (y_pred == 0)).sum())
    tn = int(((y_true == 0) & (y_pred == 0)).sum())
    return {"tp": tp, "fp": fp, "fn": fn, "tn": tn}
