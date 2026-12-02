import os

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np

from synthmart.channel_model_consumer import config
from synthmart.channel_model_consumer.constants import CHANNELS
from synthmart.channel_model_consumer.utils import ensure_dir


def _out(name):
    return ensure_dir(os.path.join(config.plot_dir, name))


def plot_channel_mix(ftr_df, period, name=None):
    # stacked share of sessions by channel per segment of activity, from the feature table
    pdf = ftr_df.groupBy("pref_channel").count().toPandas()
    pdf = pdf.sort_values("count", ascending=False)
    fig, ax = plt.subplots(figsize=(6, 4))
    ax.bar(pdf["pref_channel"], pdf["count"], color="#55a868")
    ax.set_title("Preferred channel mix " + period)
    ax.set_ylabel("customers")
    fig.tight_layout()
    path = _out(name or "cons_channel_mix_" + period + ".png")
    fig.savefig(path, dpi=100)
    plt.close(fig)
    return path


def plot_confusion(cm, labels=None, name="cons_confusion.png", title="Consumer channel model"):
    labels = labels or CHANNELS
    cm = np.asarray(cm)
    fig, ax = plt.subplots(figsize=(5, 4))
    im = ax.imshow(cm, cmap="Greens")
    ax.set_xticks(range(len(labels)))
    ax.set_yticks(range(len(labels)))
    ax.set_xticklabels(labels)
    ax.set_yticklabels(labels)
    for i in range(cm.shape[0]):
        for j in range(cm.shape[1]):
            ax.text(j, i, int(cm[i, j]), ha="center", va="center", fontsize=8)
    ax.set_xlabel("predicted")
    ax.set_ylabel("actual")
    ax.set_title(title)
    fig.colorbar(im)
    fig.tight_layout()
    path = _out(name)
    fig.savefig(path, dpi=100)
    plt.close(fig)
    return path


def plot_rf_importance(names, importances, name="cons_rf_importance.png", top_n=16):
    order = np.argsort(importances)[::-1][:top_n]
    fig, ax = plt.subplots(figsize=(7, 5))
    ax.barh([names[i] for i in order][::-1], [importances[i] for i in order][::-1], color="#8172b2")
    ax.set_title("Random forest importance")
    fig.tight_layout()
    path = _out(name)
    fig.savefig(path, dpi=100)
    plt.close(fig)
    return path


def plot_prob_hist(probs, name="cons_pref_prob_hist.png", bins=20):
    fig, ax = plt.subplots(figsize=(6, 4))
    ax.hist(probs, bins=bins, color="#4c72b0", alpha=0.85)
    ax.axvline(config.min_confidence, linestyle="--", color="red", label="min confidence")
    ax.set_xlabel("pref_prob")
    ax.legend()
    fig.tight_layout()
    path = _out(name)
    fig.savefig(path, dpi=100)
    plt.close(fig)
    return path


# def plot_by_age(df):
#     pdf = df.groupBy("age_band", "pref_channel").count().toPandas()
#     pdf.pivot("age_band", "pref_channel", "count").plot(kind="bar", stacked=True)
