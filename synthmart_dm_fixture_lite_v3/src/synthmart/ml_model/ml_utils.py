#####################################################################################################
# ml_model shared helpers
#
# Used to be the Utils/ package (spark_session, session_init, dates, metrics, model_io, plotting).
# Folded into one module in 2025-08 when the ml_model jobs were consolidated; the old import paths
# (synthmart.ml_model.Utils.*) are gone, import from here.
#####################################################################################################
import os, json, time
import pickle
import datetime
import calendar

import numpy as np
import pandas as pd

from pyspark.sql import DataFrame as DF, SparkSession
import pyspark.sql.functions as F
from pyspark.sql.types import DoubleType, DecimalType

from synthmart.ml_model import config
from synthmart.ml_model.config import spark_model_config

try:
    import joblib
except ImportError:  # joblib comes with sklearn on the edge node image only
    joblib = None

try:
    import matplotlib
    matplotlib.use("Agg")  # no display on the edge nodes
    import matplotlib.pyplot as plt
except ImportError:
    matplotlib = None
    plt = None

PLOT_DIR = "output/plots"


# -------------------------------------------------------------------------------- spark session

def launch_spark(memory, vcpu, app_name="synthmart-ml"):
    # Creating variables
    executor_mem = "%sg" % max(4, int(memory) // max(1, int(vcpu)))
    spark = (
        SparkSession.builder.appName(app_name)
        .config("spark.executor.memory", executor_mem)
        .config("spark.kryoserializer.buffer.max", "512m")
        .enableHiveSupport()
        .getOrCreate()
    )
    return spark


def session_init():
    return launch_spark(config.memory, config.vcpu)


# -------------------------------------------------------------------------------- dates

def to_period(run_date):
    # "2025-07-27" -> "202507"
    return run_date.replace("-", "")[:6]


def prior_period(period, n=1):
    y, m = int(period[:4]), int(period[4:6])
    for _ in range(n):
        m -= 1
        if m == 0:
            y -= 1
            m = 12
    return "%04d%02d" % (y, m)


def next_period(period, n=1):
    # prior_period with a negative step walks forward (was label_builder._next_period)
    y, m = int(period[:4]), int(period[4:6])
    m += n
    while m > 12:
        y += 1
        m -= 12
    return "%04d%02d" % (y, m)


def periods_back(period, n):
    # newest first, includes the given period
    return [prior_period(period, i) for i in range(n)]


def month_end(period):
    y, m = int(period[:4]), int(period[4:6])
    last = calendar.monthrange(y, m)[1]
    return datetime.date(y, m, last).strftime("%Y-%m-%d")


def last_sunday(period):
    # month-end run dates are the last Sunday of the month
    d = datetime.datetime.strptime(month_end(period), "%Y-%m-%d").date()
    while d.weekday() != 6:
        d -= datetime.timedelta(days=1)
    return d.strftime("%Y-%m-%d")


def is_valid_run_date(s):
    try:
        datetime.datetime.strptime(s, "%Y-%m-%d")
        return True
    except (TypeError, ValueError):
        return False


# -------------------------------------------------------------------------------- HDFS paths

def build_parquet_path(area, run_date, period, data_mart_name=None):
    # "/tables/SYNTH_MART/<AREA>/FD_<AREA>_<run_date>/<period>.parquet"
    data_mart_name = data_mart_name or config.data_mart_name
    return "/tables/" + str(data_mart_name) + "/" + area + "/FD_" + area + "_" + str(run_date) + "/" + str(period) + ".parquet"


def model_input_path(run_date, period=None):
    period = period or to_period(run_date)
    return "/tables/" + str(config.data_mart_name) + "/MODEL_INPUT/FD_MODEL_INPUT_" + str(run_date) + "/" + str(period) + ".parquet"


def delta_path(run_date, period=None):
    period = period or to_period(run_date)
    return "/tables/" + str(config.data_mart_name) + "/DELTA/FD_DELTA_" + str(run_date) + "/" + str(period) + ".parquet"


def scores_path(run_date, period=None):
    period = period or to_period(run_date)
    return "/tables/" + str(config.data_mart_name) + "/SCORES/FD_SCORES_" + str(run_date) + "/" + str(period) + ".parquet"


def shap_path(run_date, period=None):
    period = period or to_period(run_date)
    return "/tables/" + str(config.data_mart_name) + "/SHAP/FD_SHAP_" + str(run_date) + "/" + str(period) + ".parquet"


def monitor_path(run_date, period=None):
    period = period or to_period(run_date)
    return "/tables/" + str(config.data_mart_name) + "/MONITOR/FD_MONITOR_" + str(run_date) + "/" + str(period) + ".parquet"


# -------------------------------------------------------------------------------- metrics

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


# -------------------------------------------------------------------------------- model io

def local_model_path(name=None):
    # models/ sits next to the repo root when running from the workbench
    return name or spark_model_config.sklearn_model_file


def save_sklearn_model(model, path=None, meta=None):
    path = local_model_path(path)
    d = os.path.dirname(path)
    if d and not os.path.exists(d):
        os.makedirs(d)
    if joblib is not None:
        joblib.dump(model, path)
    else:
        with open(path, "wb") as fh:
            pickle.dump(model, fh)
    if meta is not None:
        with open(path + ".meta.json", "w") as fh:
            json.dump(meta, fh, indent=2, default=str)
    print("saved sklearn model ->", path)
    return path


def load_sklearn_model(path=None):
    path = local_model_path(path)
    try:
        return joblib.load(path)
    except Exception as e:  # older pickles were written with plain pickle
        print("joblib load failed (%s), trying pickle" % e)
        with open(path, "rb") as fh:
            return pickle.load(fh)


def spark_model_dir(kind="rfc", run_date=None):
    run_date = run_date or config.run_date
    base = "/tables/" + str(config.data_mart_name) + "/ATTRITION/ModelObj/"
    if kind == "pipeline":
        return base + "pipeline_" + run_date
    return base + "model_" + kind + run_date


def register_model(name, version, path, metrics=None):
    """Pushes model metadata to the registry. Prints only unless DRY_RUN=0."""
    payload = {
        "name": name,
        "version": version,
        "path": path,
        "metrics": metrics or {},
        "ts": int(time.time()),
    }
    if os.getenv("DRY_RUN", "1") != "0":
        print("DRY_RUN: would register", json.dumps(payload, default=str))
        return payload
    # token is a placeholder, see config.MODEL_REGISTRY_TOKEN
    headers = {"Authorization": "Bearer " + config.MODEL_REGISTRY_TOKEN}
    print("registry call disabled in this repo", config.MODEL_REGISTRY_URL, list(headers))
    return payload


def list_local_models(model_dir="models"):
    # newest first
    if not os.path.isdir(model_dir):
        return []
    files = [os.path.join(model_dir, f) for f in os.listdir(model_dir) if f.endswith(".pkl")]
    return sorted(files, key=os.path.getmtime, reverse=True)


def read_model_meta(path=None):
    path = local_model_path(path) + ".meta.json"
    if not os.path.exists(path):
        return {}
    with open(path) as fh:
        return json.load(fh)


def write_metrics_json(metrics, name):
    out = os.path.join(spark_model_config.plot_dir, "..", name + "_metrics.json")
    with open(out, "w") as fh:
        json.dump(metrics, fh, indent=2, default=str)
    return out


# -------------------------------------------------------------------------------- plotting

def _ensure_dir(path):
    d = os.path.dirname(path)
    if d and not os.path.exists(d):
        os.makedirs(d)
    return path


def _no_plt(path):
    # matplotlib is missing on some executors images - the jobs carry on without the png
    print("matplotlib not available, skipping", path)
    return None


def save_feature_importance(names, importances, path, top_n=25, title="Feature importance"):
    if plt is None:
        return _no_plt(path)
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
    if plt is None:
        return _no_plt(path)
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
    if plt is None:
        return _no_plt(path)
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
    if plt is None:
        return _no_plt(path)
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
    if plt is None:
        return _no_plt(path)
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
    if plt is None:
        return _no_plt(path)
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
    if plt is None:
        return _no_plt(path)
    fig, ax = plt.subplots(figsize=(8, 4))
    ax.plot(periods, values, marker="o")
    ax.set_title(metric_nm + " by period")
    ax.set_ylabel(metric_nm)
    plt.xticks(rotation=45)
    fig.tight_layout()
    fig.savefig(_ensure_dir(path), dpi=110)
    plt.close(fig)
    return path


def save_histogram(values_by_label, path, bins=50, title="Score distribution", xlabel="P(attrition)"):
    # values_by_label: {"retained": array, "attrited": array}
    if plt is None:
        return _no_plt(path)
    fig, ax = plt.subplots(figsize=(7, 4))
    for lbl, vals in values_by_label.items():
        ax.hist(vals, bins=bins, alpha=0.6, label=lbl, density=True)
    ax.set_xlabel(xlabel)
    ax.legend()
    ax.set_title(title)
    fig.savefig(_ensure_dir(path), dpi=110)
    plt.close(fig)
    return path


# -------------------------------------------------------------------------------- dataframe helpers

def checking_dataframe_values(df: DF, tbl_nm: str) -> None:
    # Grabbing one row to check if any values exist
    row = df.take(1)
    assert len(row) > 0, "No rows found for " + tbl_nm
    print(tbl_nm, "has rows")


def cast_decimals_to_double(df: DF) -> DF:
    # ML stages can not take DecimalType
    for field in df.schema.fields:
        if isinstance(field.dataType, DecimalType):
            df = df.withColumn(field.name, F.col(field.name).cast(DoubleType()))
    return df


def probability_of_one(pred: DF, out_col="p1", prob_col="probability") -> DF:
    # probability is a vector, element 1 is P(attrition)
    get_p1 = F.udf(lambda v: float(v[1]) if v is not None else None, DoubleType())
    return pred.withColumn(out_col, get_p1(F.col(prob_col)))
