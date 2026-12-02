import os
import matplotlib
matplotlib.use("Agg")  # no display on the edge nodes
import matplotlib.pyplot as plt
import numpy as np

PLOT_DIR = "output/plots"


def _ensure_dir(path):
    d = os.path.dirname(path)
    if d and not os.path.exists(d):
        os.makedirs(d)
    return path


def save_feature_importance(names, importances, path, top_n=25, title="Feature importance"):
    # sort descending and keep top_n
    order = np.argsort(importances)[::-1][:top_n]
    names = [names[i] for i in order]
    vals = [importances[i] for i in order]
    fig, ax = plt.subplots(figsize=(8, max(4, 0.3 * len(names))))
    ax.barh(range(len(names))[::-1], vals, color="#4c72b0")
    ax.set_yticks(range(len(names))[::-1])
    ax.set_yticklabels(names, fontsize=8)
    ax.set_title(title)
    ax.set_xlabel("importance")
    fig.tight_layout()
    fig.savefig(_ensure_dir(path), dpi=110)
    plt.close(fig)
    return path


def save_roc_curve(fpr, tpr, auc, path, label="model"):
    fig, ax = plt.subplots(figsize=(6, 6))
    ax.plot(fpr, tpr, label="%s (AUC=%.3f)" % (label, auc))
    ax.plot([0, 1], [0, 1], linestyle="--", color="grey")
    ax.set_xlabel("False positive rate")
    ax.set_ylabel("True positive rate")
    ax.legend(loc="lower right")
    fig.savefig(_ensure_dir(path), dpi=110)
    plt.close(fig)
    return path


def save_lift_chart(lift_df, path, title="Lift by decile"):
    fig, ax1 = plt.subplots(figsize=(8, 5))
    ax1.bar(lift_df["decile"], lift_df["attr_rate"], color="#dd8452", label="attrition rate")
    ax1.set_xlabel("score decile (1 = highest risk)")
    ax1.set_ylabel("attrition rate")
    ax2 = ax1.twinx()
    ax2.plot(lift_df["decile"], lift_df["lift"], marker="o", color="#55a868", label="lift")
    ax2.set_ylabel("lift")
    ax1.set_title(title)
    fig.tight_layout()
    fig.savefig(_ensure_dir(path), dpi=110)
    plt.close(fig)
    return path


def save_confusion_matrix(cm, labels, path):
    fig, ax = plt.subplots(figsize=(5, 4))
    im = ax.imshow(cm, cmap="Blues")
    ax.set_xticks(range(len(labels)))
    ax.set_yticks(range(len(labels)))
    ax.set_xticklabels(labels)
    ax.set_yticklabels(labels)
    for i in range(len(labels)):
        for j in range(len(labels)):
            ax.text(j, i, str(cm[i][j]), ha="center", va="center", fontsize=9)
    fig.colorbar(im)
    ax.set_xlabel("predicted")
    ax.set_ylabel("actual")
    fig.tight_layout()
    fig.savefig(_ensure_dir(path), dpi=110)
    plt.close(fig)
    return path


def save_psi_bars(feature_names, psi_vals, path, warn=0.10, alert=0.25):
    colors = ["#c44e52" if v >= alert else ("#ccb974" if v >= warn else "#55a868") for v in psi_vals]
    fig, ax = plt.subplots(figsize=(8, 4))
    ax.bar(feature_names, psi_vals, color=colors)
    ax.axhline(warn, linestyle=":", color="grey")
    ax.axhline(alert, linestyle="--", color="red")
    ax.set_ylabel("PSI")
    plt.xticks(rotation=45, ha="right", fontsize=8)
    fig.tight_layout()
    fig.savefig(_ensure_dir(path), dpi=110)
    plt.close(fig)
    return path


def save_gains_chart(cum_capture, path, title="Cumulative gains"):
    # cum_capture: share of attriters captured after each decile
    xs = np.arange(0, len(cum_capture) + 1) / float(len(cum_capture))
    ys = np.concatenate([[0.0], np.asarray(cum_capture, dtype=float)])
    fig, ax = plt.subplots(figsize=(6, 5))
    ax.plot(xs, ys, marker="o", label="model")
    ax.plot([0, 1], [0, 1], linestyle="--", color="grey", label="random")
    ax.set_xlabel("share of customers contacted")
    ax.set_ylabel("share of attriters captured")
    ax.set_title(title)
    ax.legend(loc="lower right")
    fig.savefig(_ensure_dir(path), dpi=110)
    plt.close(fig)
    return path


def save_metric_trend(periods, values, path, metric_nm="auc"):
    fig, ax = plt.subplots(figsize=(8, 4))
    ax.plot(periods, values, marker="o")
    ax.set_title(metric_nm + " by period")
    ax.set_ylabel(metric_nm)
    plt.xticks(rotation=45)
    fig.tight_layout()
    fig.savefig(_ensure_dir(path), dpi=110)
    plt.close(fig)
    return path
