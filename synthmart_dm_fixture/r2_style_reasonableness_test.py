#!/usr/bin/env python3
# r2_style_reasonableness_test.py
#
# Reasonableness tests for the monthly attrition run: compares this month's scores / model input
# against the prior run and prints a wall of PASS/WARN/FAIL lines. Plots go to output/plots.
#
# Started as a notebook (Attrition_Model_Development_take4) and got pasted here when the
# model risk team asked for something they could re-run. Not part of the scheduled pipeline.
#
# usage:
#   source config/env.sh
#   python3 r2_style_reasonableness_test.py --run_date 2025-07-27 --prior_run_date 2025-06-29
#   python3 r2_style_reasonableness_test.py --skip_plots --segment RET
#
# On the cluster people used to launch this through spark-submit with --py-files synthmart.zip,
# now it just runs on the edge node in client mode.
import os, sys, time
import argparse
import datetime
import json
import math
import warnings
import copy

import numpy as np
import pandas as pd

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

from pyspark.sql import DataFrame as DF, SparkSession
from pyspark.sql import SQLContext
from pyspark.sql import Window
from pyspark import StorageLevel
import pyspark.sql.functions as F
from pyspark.sql.types import DoubleType, StringType

from sparkprofile import generate_spark_instance
from lakeio.get_schema import get_schema
from synthmart.data_engineering.utils import (
    date_minus_days,
    period_from_date,
    month_end_list,
    timed,
)
from synthmart.ml_model import config as mcfg
from synthmart.ml_model.config import spark_model_config
import pandas as pd

warnings.filterwarnings("ignore")

# Creating variables
RUN_DATE = "2025-07-27"
PRIOR_RUN_DATE = "2025-06-29"
# RUN_DATE = "2025-06-29"
# PRIOR_RUN_DATE = "2025-05-25"
# RUN_DATE = "2025-05-25"
# PRIOR_RUN_DATE = "2025-04-27"

DATA_MART_NAME = "SYNTH_MART"
PLOT_DIR = "output/plots"
OUT_DIR = "output"
MODEL_NM = "attrition_rfc"

# full path of the prior run scores, the old notebook read straight from here
PRIOR_RUN_ROOT = "hdfs://synthns/tables/SYNTH_MART/SCORES/"

# thresholds agreed with model risk (email from 2024-11, see releasenotes)
R2_MIN = 0.80
R2_WARN = 0.90
PEARSON_MIN = 0.85
SPEARMAN_MIN = 0.85
DECILE_STAY_MIN = 0.55          # share of customers staying in the same decile
DECILE_MOVE2_MAX = 0.15         # share moving 2+ deciles
TOP_DECILE_OVERLAP_MIN = 0.60
MEAN_SHIFT_MAX = 0.05           # absolute shift of mean score
ROWCOUNT_PCT_MAX = 0.03
NULL_RATE_MAX = 0.02
FEATURE_SHIFT_PCT_MAX = 0.20
KS_MAX = 0.10
SEGMENT_MIN_ROWS = 500
# R2_MIN = 0.75     # loosened for the Feb rebuild, put back after

SEGMENTS = ["RET", "SBB", "CMB", "WLT", "PRV"]
# SEGMENTS = ["RET", "SBB", "CMB"]

KEY = "cust_id"
SCORE = "score"

# features we always look at, the rest are sampled
CORE_FEATURES = [
    "total_bal",
    "product_cnt",
    "bureau_score",
    "utilization_pct",
    "bal_trend_3m",
    "total_rev_12m",
    "digital_flag",
]

RESULTS = []


def log_check(name, value, threshold, status, detail=""):
    # one row per check, written to json at the end
    RESULTS.append({
        "check": name,
        "value": None if value is None else float(value),
        "threshold": threshold,
        "status": status,
        "detail": detail,
        "ts": datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
    })
    print("[%-4s] %-45s value=%s threshold=%s %s" % (status, name, value, threshold, detail))


def status_for(value, fail_at, warn_at=None, higher_is_better=True):
    if value is None or (isinstance(value, float) and math.isnan(value)):
        return "FAIL"
    if higher_is_better:
        if value < fail_at:
            return "FAIL"
        if warn_at is not None and value < warn_at:
            return "WARN"
        return "PASS"
    if value > fail_at:
        return "FAIL"
    if warn_at is not None and value > warn_at:
        return "WARN"
    return "PASS"


def build_path(area, run_date, period, data_mart_name=DATA_MART_NAME):
    path = "/tables/" + str(data_mart_name) + "/" + area + "/FD_" + area + "_" + str(run_date) + "/" + str(period) + ".parquet"
    return path


def r2_score(y, yhat):
    # plain R^2 of the new score against the prior score (prior treated as truth)
    y = np.asarray(y, dtype=float)
    yhat = np.asarray(yhat, dtype=float)
    mask = ~(np.isnan(y) | np.isnan(yhat))
    y, yhat = y[mask], yhat[mask]
    if len(y) < 2:
        return float("nan")
    ss_res = np.sum((y - yhat) ** 2)
    ss_tot = np.sum((y - np.mean(y)) ** 2)
    if ss_tot == 0:
        return float("nan")
    return 1.0 - ss_res / ss_tot


def adj_r2(r2, n, p=1):
    if n - p - 1 <= 0:
        return float("nan")
    return 1 - (1 - r2) * (n - 1) / (n - p - 1)


def pearson(a, b):
    s = pd.DataFrame({"a": a, "b": b}).dropna()
    if len(s) < 3:
        return float("nan")
    return float(s["a"].corr(s["b"]))


def spearman(a, b):
    s = pd.DataFrame({"a": a, "b": b}).dropna()
    if len(s) < 3:
        return float("nan")
    return float(s["a"].rank().corr(s["b"].rank()))


def ks_stat(a, b):
    # two-sample KS without scipy, scipy wasn't on the old edge node image
    a = np.sort(np.asarray(a, dtype=float))
    b = np.sort(np.asarray(b, dtype=float))
    a = a[~np.isnan(a)]
    b = b[~np.isnan(b)]
    if len(a) == 0 or len(b) == 0:
        return float("nan")
    grid = np.concatenate([a, b])
    cdf_a = np.searchsorted(a, grid, side="right") / float(len(a))
    cdf_b = np.searchsorted(b, grid, side="right") / float(len(b))
    return float(np.max(np.abs(cdf_a - cdf_b)))


def decile_of(s, n=10):
    # 1 = highest score
    r = s.rank(method="first", ascending=False)
    return np.ceil(r / len(s) * n).clip(1, n).astype(int)


def decile_transition(pdf, old_col="decile_old", new_col="decile_new"):
    tab = pd.crosstab(pdf[old_col], pdf[new_col], normalize="index")
    return tab


def top_decile_overlap(pdf):
    old_top = set(pdf.loc[pdf["decile_old"] == 1, KEY])
    new_top = set(pdf.loc[pdf["decile_new"] == 1, KEY])
    if not old_top:
        return float("nan")
    return len(old_top & new_top) / float(len(old_top))


def ensure_dirs():
    for d in [OUT_DIR, PLOT_DIR]:
        if not os.path.exists(d):
            os.makedirs(d)


# ---------------------------------------------------------------- plots

def plot_scatter(pdf, path, sample_n=20000):
    s = pdf.sample(min(sample_n, len(pdf)), random_state=7) if len(pdf) else pdf
    fig, ax = plt.subplots(figsize=(7, 7))
    ax.scatter(s["score_old"], s["score_new"], s=2, alpha=0.3)
    ax.plot([0, 1], [0, 1], "r--", linewidth=1)
    ax.set_xlabel("prior run score")
    ax.set_ylabel("current run score")
    ax.set_title("Score old vs new")
    fig.savefig(path, dpi=110)
    plt.close(fig)
    return path


def plot_decile_heatmap(tab, path):
    fig, ax = plt.subplots(figsize=(8, 6))
    im = ax.imshow(tab.values, cmap="Blues", vmin=0, vmax=1)
    ax.set_xticks(range(len(tab.columns)))
    ax.set_xticklabels(tab.columns)
    ax.set_yticks(range(len(tab.index)))
    ax.set_yticklabels(tab.index)
    ax.set_xlabel("decile (new)")
    ax.set_ylabel("decile (old)")
    for i in range(tab.shape[0]):
        for j in range(tab.shape[1]):
            v = tab.values[i, j]
            if v >= 0.05:
                ax.text(j, i, "%.2f" % v, ha="center", va="center", fontsize=7)
    fig.colorbar(im)
    fig.savefig(path, dpi=110)
    plt.close(fig)
    return path


def plot_hist_overlay(a, b, path, title, bins=50):
    fig, ax = plt.subplots(figsize=(8, 5))
    ax.hist(pd.Series(a).dropna(), bins=bins, alpha=0.5, label="prior", density=True)
    ax.hist(pd.Series(b).dropna(), bins=bins, alpha=0.5, label="current", density=True)
    ax.set_title(title)
    ax.legend()
    fig.savefig(path, dpi=110)
    plt.close(fig)
    return path


def plot_segment_bars(seg_pdf, path):
    fig, ax = plt.subplots(figsize=(9, 5))
    x = np.arange(len(seg_pdf))
    ax.bar(x - 0.2, seg_pdf["mean_old"], width=0.4, label="prior")
    ax.bar(x + 0.2, seg_pdf["mean_new"], width=0.4, label="current")
    ax.set_xticks(x)
    ax.set_xticklabels(seg_pdf["segment_cd"])
    ax.set_ylabel("mean score")
    ax.legend()
    fig.savefig(path, dpi=110)
    plt.close(fig)
    return path


def plot_feature_shift(shift_pdf, path, top_n=25):
    s = shift_pdf.sort_values("abs_pct_shift", ascending=False).head(top_n)
    fig, ax = plt.subplots(figsize=(8, 9))
    ax.barh(s["feature"], s["pct_shift"])
    ax.axvline(FEATURE_SHIFT_PCT_MAX, color="r", linestyle="--")
    ax.axvline(-FEATURE_SHIFT_PCT_MAX, color="r", linestyle="--")
    ax.invert_yaxis()
    ax.set_title("feature mean shift vs prior (pct)")
    fig.tight_layout()
    fig.savefig(path, dpi=110)
    plt.close(fig)
    return path


def plot_band_mix(band_pdf, path):
    fig, ax = plt.subplots(figsize=(6, 5))
    band_pdf.plot(kind="bar", ax=ax)
    ax.set_ylabel("share of customers")
    fig.savefig(path, dpi=110)
    plt.close(fig)
    return path


# ---------------------------------------------------------------- spark reads

def read_scores(spark, run_date):
    df = spark.sql(f"""
        SELECT cust_id, model_nm, score, score_decile, score_band, model_version
        FROM SYNTH_MART.mart_attrition_scores
        WHERE run_date = '{run_date}'
          AND model_nm = '{MODEL_NM}'
    """)
    return df


def read_model_input(spark, period):
    df = spark.sql(f"SELECT * FROM SYNTH_FEATURES.ftr_model_input WHERE period = '{period}'")
    return df


def read_shap(spark, run_date, top_k=5):
    df = spark.sql(f"""
        SELECT cust_id, feature_nm, shap_value, feature_rank
        FROM SYNTH_MART.mart_shap_explanations
        WHERE run_date = '{run_date}'
          AND feature_rank <= {top_k}
    """)
    return df


def read_scores_parquet(spark, run_date):
    # parquet copy written by score_attrition, used when the Hive partition is missing
    p = build_path("SCORES", run_date, period_from_date(run_date))
    print("reading", p)
    return spark.read.parquet(p)


@timed
def score_compare_frame(spark, run_date, prior_run_date):
    new = read_scores(spark, run_date).select(KEY, F.col(SCORE).cast("float").alias("score_new"),
                                               F.col("score_decile").alias("decile_new_tbl"),
                                               F.col("score_band").alias("band_new"))
    old = read_scores(spark, prior_run_date).select(KEY, F.col(SCORE).alias("score_old"),
                                                     F.col("score_decile").cast("int").alias("decile_old_tbl"),
                                                     F.col("score_band").alias("band_old"))
    both = new.join(old, KEY, "full_outer")
    both = both.cache()
    print(both.count())
    return both


# ---------------------------------------------------------------- checks

def check_row_counts(both_pdf):
    n_new = int(both_pdf["score_new"].notna().sum())
    n_old = int(both_pdf["score_old"].notna().sum())
    pct = abs(n_new - n_old) / float(max(n_old, 1))
    log_check("row_count_pct_change", pct, ROWCOUNT_PCT_MAX, status_for(pct, ROWCOUNT_PCT_MAX, higher_is_better=False),
              "new=%s old=%s" % (n_new, n_old))
    only_new = int((both_pdf["score_old"].isna() & both_pdf["score_new"].notna()).sum())
    only_old = int((both_pdf["score_new"].isna() & both_pdf["score_old"].notna()).sum())
    log_check("customers_only_in_new", only_new, None, "INFO")
    log_check("customers_only_in_old", only_old, None, "INFO")
    return n_new, n_old


def check_r2(pdf):
    r2 = r2_score(pdf["score_old"], pdf["score_new"])
    log_check("r2_new_vs_prior", r2, R2_MIN, status_for(r2, R2_MIN, R2_WARN))
    ar2 = adj_r2(r2, len(pdf))
    log_check("adj_r2_new_vs_prior", ar2, R2_MIN, status_for(ar2, R2_MIN, R2_WARN))
    pr = pearson(pdf["score_old"], pdf["score_new"])
    log_check("pearson", pr, PEARSON_MIN, status_for(pr, PEARSON_MIN))
    sp = spearman(pdf["score_old"], pdf["score_new"])
    log_check("spearman", sp, SPEARMAN_MIN, status_for(sp, SPEARMAN_MIN))
    return r2


def check_mean_shift(pdf):
    m_new = pdf["score_new"].mean()
    m_old = pdf["score_old"].mean()
    shift = abs(m_new - m_old)
    log_check("mean_score_shift", shift, MEAN_SHIFT_MAX, status_for(shift, MEAN_SHIFT_MAX, higher_is_better=False),
              "new=%.4f old=%.4f" % (m_new, m_old))
    for q in [0.01, 0.1, 0.25, 0.5, 0.75, 0.9, 0.99]:
        a = pdf["score_old"].quantile(q)
        b = pdf["score_new"].quantile(q)
        print("   q%-4s old=%.4f new=%.4f diff=%.4f" % (q, a, b, b - a))
    return shift


def check_ks(pdf):
    ks = ks_stat(pdf["score_old"], pdf["score_new"])
    log_check("ks_score_distribution", ks, KS_MAX, status_for(ks, KS_MAX, higher_is_better=False))
    return ks


def check_deciles(pdf):
    pdf = pdf.copy()
    pdf["decile_old"] = decile_of(pdf["score_old"])
    pdf["decile_new"] = decile_of(pdf["score_new"])
    diff = (pdf["decile_new"] - pdf["decile_old"]).abs()
    stay = float((diff == 0).mean())
    move2 = float((diff >= 2).mean())
    log_check("decile_stay_share", stay, DECILE_STAY_MIN, status_for(stay, DECILE_STAY_MIN))
    log_check("decile_move_2plus_share", move2, DECILE_MOVE2_MAX,
              status_for(move2, DECILE_MOVE2_MAX, higher_is_better=False))
    ov = top_decile_overlap(pdf)
    log_check("top_decile_overlap", ov, TOP_DECILE_OVERLAP_MIN, status_for(ov, TOP_DECILE_OVERLAP_MIN))
    tab = decile_transition(pdf)
    print(tab.round(3))
    return pdf, tab


def check_table_deciles(pdf):
    # deciles stored on the table should agree with the ones recomputed here
    if "decile_new_tbl" not in pdf or pdf["decile_new_tbl"].isna().all():
        log_check("stored_decile_agreement", None, 0.98, "WARN", "no stored deciles")
        return None
    agree = float((pdf["decile_new_tbl"] == pdf["decile_new"]).mean())
    log_check("stored_decile_agreement", agree, 0.98, status_for(agree, 0.98))
    return agree


def check_bands(pdf):
    old = pdf["band_old"].value_counts(normalize=True)
    new = pdf["band_new"].value_counts(normalize=True)
    band = pd.DataFrame({"prior": old, "current": new}).fillna(0)
    print(band)
    for b in band.index:
        d = abs(band.loc[b, "current"] - band.loc[b, "prior"])
        log_check("band_share_shift_%s" % b, d, 0.05, status_for(d, 0.05, higher_is_better=False))
    return band


def segment_table(pdf, seg_map):
    pdf = pdf.merge(seg_map, on=KEY, how="left")
    pdf["segment_cd"] = pdf["segment_cd"].fillna("UNK")
    rows = []
    for seg, g in pdf.groupby("segment_cd"):
        if len(g) < SEGMENT_MIN_ROWS:
            print("skipping segment", seg, "rows", len(g))
            continue
        rows.append({
            "segment_cd": seg,
            "rows": len(g),
            "mean_old": g["score_old"].mean(),
            "mean_new": g["score_new"].mean(),
            "r2": r2_score(g["score_old"], g["score_new"]),
            "spearman": spearman(g["score_old"], g["score_new"]),
            "top_decile_share_new": float((g["decile_new"] == 1).mean()),
            "top_decile_share_old": float((g["decile_old"] == 1).mean()),
        })
    seg_pdf = pd.DataFrame(rows)
    if len(seg_pdf):
        seg_pdf["mean_shift"] = seg_pdf["mean_new"] - seg_pdf["mean_old"]
    return seg_pdf


def check_segments(seg_pdf):
    for _, r in seg_pdf.iterrows():
        log_check("segment_r2_%s" % r["segment_cd"], r["r2"], R2_MIN, status_for(r["r2"], R2_MIN, R2_WARN),
                  "rows=%s" % r["rows"])
        log_check("segment_mean_shift_%s" % r["segment_cd"], abs(r["mean_shift"]), MEAN_SHIFT_MAX,
                  status_for(abs(r["mean_shift"]), MEAN_SHIFT_MAX, higher_is_better=False))


def feature_profile(df, cols):
    # mean / null rate / min / max for numeric columns in one pass
    exprs = []
    for c in cols:
        exprs += [
            F.mean(F.col(c).cast(DoubleType())).alias(c + "__mean"),
            F.sum(F.when(F.col(c).isNull(), 1).otherwise(0)).alias(c + "__nulls"),
            F.min(F.col(c).cast(DoubleType())).alias(c + "__min"),
            F.max(F.col(c).cast(DoubleType())).alias(c + "__max"),
        ]
    exprs.append(F.count(F.lit(1)).alias("__rows"))
    row = df.agg(*exprs).first().asDict()
    n = float(row["__rows"] or 1)
    out = []
    for c in cols:
        out.append({
            "feature": c,
            "mean": row[c + "__mean"],
            "null_rate": row[c + "__nulls"] / n,
            "min": row[c + "__min"],
            "max": row[c + "__max"],
        })
    return pd.DataFrame(out)


def check_feature_shift(prof_new, prof_old):
    m = prof_new.merge(prof_old, on="feature", suffixes=("_new", "_old"))
    m["pct_shift"] = (m["mean_new"] - m["mean_old"]) / m["mean_old"].abs().replace(0, np.nan)
    m["abs_pct_shift"] = m["pct_shift"].abs()
    for _, r in m.iterrows():
        st = status_for(r["abs_pct_shift"], FEATURE_SHIFT_PCT_MAX, FEATURE_SHIFT_PCT_MAX / 2, higher_is_better=False)
        if r["feature"] in CORE_FEATURES or st != "PASS":
            log_check("feature_mean_shift_%s" % r["feature"], r["abs_pct_shift"], FEATURE_SHIFT_PCT_MAX, st)
        nr = r["null_rate_new"]
        if nr > NULL_RATE_MAX:
            log_check("feature_null_rate_%s" % r["feature"], nr, NULL_RATE_MAX, "FAIL")
    return m


def check_schema_drift(new_df, old_df):
    # columns added / dropped / retyped between the two model input periods
    old_types = {}
    problems = 0
    for c in old_df.columns:
        old_types[c] = dict(old_df.dtypes)[c]
    for c in sorted(old_types):
        if c not in new_df.columns:
            log_check("model_input_column_dropped_%s" % c, None, None, "FAIL")
            problems += 1
    new_types = dict(new_df.dtypes)
    for c, t in new_types.items():
        if c in old_types and old_types[c] != t:
            log_check("model_input_type_change_%s" % c, None, None, "WARN", "%s -> %s" % (old_types[c], t))
            problems += 1
        elif c not in old_types:
            log_check("model_input_column_added_%s" % c, None, None, "WARN")
    # also compare against the catalog
    expected = get_schema("SYNTH_FEATURES.ftr_model_input", include_partitions=True)
    exp_names = [f.name for f in expected.fields]
    missing = [c for c in exp_names if c not in new_types]
    if missing:
        log_check("model_input_vs_catalog_missing", len(missing), 0, "FAIL", ",".join(missing))
    return problems


def check_label_rate(new_df, old_df):
    lr_new = new_df.agg(F.mean(F.col(spark_model_config.label_col).cast(DoubleType())).alias("r")).first()["r"]
    lr_old = old_df.agg(F.mean(F.col(spark_model_config.label_col).cast(DoubleType())).alias("r")).first()["r"]
    if lr_new is None or lr_old is None:
        log_check("label_rate_shift", None, 0.01, "WARN", "label missing")
        return None
    d = abs(lr_new - lr_old)
    log_check("label_rate_shift", d, 0.01, status_for(d, 0.01, higher_is_better=False),
              "new=%.4f old=%.4f" % (lr_new, lr_old))
    return d


def check_shap_stability(spark, run_date, prior_run_date, top_k=5):
    new = read_shap(spark, run_date, top_k)
    old = read_shap(spark, prior_run_date, top_k)
    agg_new = new.groupBy("feature_nm").agg(F.mean(F.abs("shap_value")).alias("mean_abs_new"),
                                            F.count("*").alias("n_new"))
    agg_old = old.groupBy("feature_nm").agg(F.mean(F.abs("shap_value")).alias("mean_abs_old"),
                                            F.count("*").alias("n_old"))
    pdf = agg_new.join(agg_old, "feature_nm", "outer").toPandas()
    pdf = pdf.fillna(0)
    pdf["rank_new"] = pdf["mean_abs_new"].rank(ascending=False)
    pdf["rank_old"] = pdf["mean_abs_old"].rank(ascending=False)
    top_new = set(pdf.sort_values("rank_new").head(10)["feature_nm"])
    top_old = set(pdf.sort_values("rank_old").head(10)["feature_nm"])
    ov = len(top_new & top_old) / 10.0
    log_check("shap_top10_overlap", ov, 0.7, status_for(ov, 0.7))
    rc = spearman(pdf["rank_new"], pdf["rank_old"])
    log_check("shap_rank_spearman", rc, 0.7, status_for(rc, 0.7))
    return pdf


def lift_table(pdf, score_col, label_col, n=10):
    # cumulative lift by decile; label is the prior-period attrition flag
    d = pdf[[score_col, label_col]].dropna().copy()
    if len(d) == 0:
        return pd.DataFrame()
    d["decile"] = decile_of(d[score_col], n)
    base = d[label_col].mean()
    g = d.groupby("decile").agg(rows=(label_col, "size"), events=(label_col, "sum"),
                                 mean_score=(score_col, "mean")).reset_index()
    g["event_rate"] = g["events"] / g["rows"]
    g["lift"] = g["event_rate"] / base if base else np.nan
    g = g.sort_values("decile")
    g["cum_events"] = g["events"].cumsum()
    g["cum_capture"] = g["cum_events"] / max(g["events"].sum(), 1)
    return g


def check_lift(lift_new, lift_old):
    if lift_new.empty or lift_old.empty:
        log_check("top_decile_lift", None, 2.0, "WARN", "no labels")
        return
    l_new = float(lift_new.loc[lift_new["decile"] == 1, "lift"].iloc[0])
    l_old = float(lift_old.loc[lift_old["decile"] == 1, "lift"].iloc[0])
    log_check("top_decile_lift_new", l_new, 2.0, status_for(l_new, 2.0, 2.5))
    log_check("top_decile_lift_old", l_old, 2.0, status_for(l_old, 2.0, 2.5))
    drop = l_old - l_new
    log_check("top_decile_lift_drop", drop, 0.5, status_for(drop, 0.5, 0.25, higher_is_better=False))
    c3_new = float(lift_new.loc[lift_new["decile"] == 3, "cum_capture"].iloc[0])
    log_check("capture_top3_deciles", c3_new, 0.45, status_for(c3_new, 0.45, 0.5))


def check_monotonic_deciles(lift):
    # event rate should fall (more or less) from decile 1 to 10
    if lift.empty:
        return None
    rates = lift.sort_values("decile")["event_rate"].tolist()
    breaks = 0
    for i in range(1, len(rates)):
        if rates[i] > rates[i - 1] * 1.10:
            breaks += 1
    log_check("decile_event_rate_monotonic_breaks", breaks, 2, status_for(breaks, 2, 1, higher_is_better=False))
    return breaks


def calibration_table(pdf, score_col, label_col, bins=10):
    d = pdf[[score_col, label_col]].dropna().copy()
    if len(d) == 0:
        return pd.DataFrame()
    d["bin"] = pd.cut(d[score_col], bins=np.linspace(0, 1, bins + 1), include_lowest=True)
    g = d.groupby("bin").agg(n=(label_col, "size"), mean_pred=(score_col, "mean"),
                              mean_actual=(label_col, "mean")).reset_index()
    g["gap"] = g["mean_pred"] - g["mean_actual"]
    return g


def check_calibration(cal):
    if cal.empty:
        return None
    w = cal["n"] / cal["n"].sum()
    ece = float((w * cal["gap"].abs()).sum())
    log_check("expected_calibration_error", ece, 0.08, status_for(ece, 0.08, 0.05, higher_is_better=False))
    worst = cal.loc[cal["gap"].abs().idxmax()]
    print("   worst bin", worst["bin"], "pred=%.3f actual=%.3f n=%s" % (worst["mean_pred"], worst["mean_actual"], worst["n"]))
    return ece


def score_bin_psi(a, b, bins=10):
    # PSI of the score itself on fixed 0.1 bins (the full PSI job lives in ml_model.monitoring)
    edges = np.linspace(0, 1, bins + 1)
    ca, _ = np.histogram(pd.Series(a).dropna(), bins=edges)
    cb, _ = np.histogram(pd.Series(b).dropna(), bins=edges)
    pa = np.clip(ca / max(ca.sum(), 1), 1e-6, None)
    pb = np.clip(cb / max(cb.sum(), 1), 1e-6, None)
    return float(np.sum((pb - pa) * np.log(pb / pa)))


def check_score_psi(pdf):
    v = score_bin_psi(pdf["score_old"], pdf["score_new"])
    log_check("score_psi_fixed_bins", v, mcfg.PSI_ALERT, status_for(v, mcfg.PSI_ALERT, mcfg.PSI_WARN, higher_is_better=False))
    return v


def bucket_table(pdf, feat_pdf, col, buckets, labels):
    # mean score old/new by bucket of a feature (tenure, product count ...)
    m = pdf[[KEY, "score_old", "score_new"]].merge(feat_pdf[[KEY, col]], on=KEY, how="inner")
    if len(m) == 0:
        return pd.DataFrame()
    m["bucket"] = pd.cut(pd.to_numeric(m[col], errors="coerce"), bins=buckets, labels=labels, include_lowest=True)
    g = m.groupby("bucket").agg(rows=(KEY, "size"), mean_old=("score_old", "mean"),
                                 mean_new=("score_new", "mean")).reset_index()
    g["shift"] = g["mean_new"] - g["mean_old"]
    g["feature"] = col
    return g


def check_buckets(btab):
    if btab.empty:
        return
    for _, r in btab.iterrows():
        if r["rows"] < SEGMENT_MIN_ROWS:
            continue
        nm = "bucket_shift_%s_%s" % (r["feature"], r["bucket"])
        log_check(nm, abs(r["shift"]), MEAN_SHIFT_MAX * 1.5,
                  status_for(abs(r["shift"]), MEAN_SHIFT_MAX * 1.5, higher_is_better=False))


def check_score_range(pdf):
    lo_new, hi_new = pdf["score_new"].min(), pdf["score_new"].max()
    bad = int(((pdf["score_new"] < 0) | (pdf["score_new"] > 1)).sum())
    log_check("score_out_of_range", bad, 0, "PASS" if bad == 0 else "FAIL", "min=%.4f max=%.4f" % (lo_new, hi_new))
    n_const = pdf["score_new"].round(6).value_counts().iloc[0] if len(pdf) else 0
    share_const = n_const / float(max(len(pdf), 1))
    log_check("most_common_score_share", share_const, 0.05, status_for(share_const, 0.05, 0.02, higher_is_better=False))
    return bad


def check_band_thresholds(pdf):
    # bands are derived from the score with fixed cut points in config
    exp = np.where(pdf["score_new"] >= mcfg.SCORE_BAND_HIGH, "HIGH",
                   np.where(pdf["score_new"] >= mcfg.SCORE_BAND_MED, "MEDIUM", "LOW"))
    if "band_new" not in pdf:
        return None
    agree = float((pdf["band_new"].astype(str).str.upper() == exp).mean())
    log_check("band_matches_thresholds", agree, 0.999, status_for(agree, 0.999))
    return agree


def model_version_check(spark, run_date, prior_run_date):
    # model_version should only change when we retrain (releasenotes)
    v = [r["model_version"] for r in read_scores(spark, run_date).select("model_version").distinct().take(10)]
    log_check("distinct_model_versions", len(v), 1, "PASS" if len(v) == 1 else "FAIL", ",".join(map(str, v)))
    if v and str(v[0]) != str(spark_model_config.model_version):
        log_check("model_version_vs_config", None, None, "WARN",
                  "table=%s config=%s" % (v[0], spark_model_config.model_version))
    return v


def write_markdown_summary(run_date, prior_run_date, seg_pdf, lin_pdf):
    # model risk wanted something they can paste into the monthly memo
    p = os.path.join(OUT_DIR, "r2_reasonableness_%s.md" % run_date)
    lines = []
    lines.append("# Attrition reasonableness %s vs %s" % (run_date, prior_run_date))
    lines.append("")
    lines.append("| check | value | threshold | status |")
    lines.append("|---|---|---|---|")
    for r in RESULTS:
        if r["status"] == "INFO":
            continue
        v = "" if r["value"] is None else "%.4f" % r["value"]
        lines.append("| %s | %s | %s | %s |" % (r["check"], v, r["threshold"], r["status"]))
    lines.append("")
    if seg_pdf is not None and len(seg_pdf):
        lines.append("## Segments")
        lines.append("")
        lines.append(seg_pdf.round(4).to_string(index=False))
        lines.append("")
    if lin_pdf is not None and len(lin_pdf):
        lines.append("## Linear fits")
        lines.append("")
        lines.append(lin_pdf.round(4).to_string(index=False))
    with open(p, "w") as fh:
        fh.write("\n".join(lines) + "\n")
    print("wrote", p)
    return p


def plot_lift(lift_new, lift_old, path):
    fig, ax = plt.subplots(figsize=(7, 5))
    if not lift_new.empty:
        ax.plot(lift_new["decile"], lift_new["lift"], marker="o", label="current")
    if not lift_old.empty:
        ax.plot(lift_old["decile"], lift_old["lift"], marker="s", label="prior")
    ax.axhline(1.0, color="grey", linestyle=":")
    ax.set_xlabel("decile (1 = highest score)")
    ax.set_ylabel("lift")
    ax.legend()
    fig.savefig(path, dpi=110)
    plt.close(fig)
    return path


def plot_calibration(cal, path):
    fig, ax = plt.subplots(figsize=(6, 6))
    if not cal.empty:
        ax.plot(cal["mean_pred"], cal["mean_actual"], marker="o")
    ax.plot([0, 1], [0, 1], "k--", linewidth=1)
    ax.set_xlabel("mean predicted")
    ax.set_ylabel("observed rate")
    ax.set_title("calibration")
    fig.savefig(path, dpi=110)
    plt.close(fig)
    return path


def plot_buckets(btab, path):
    if btab.empty:
        return None
    fig, ax = plt.subplots(figsize=(8, 5))
    x = np.arange(len(btab))
    ax.bar(x - 0.2, btab["mean_old"], width=0.4, label="prior")
    ax.bar(x + 0.2, btab["mean_new"], width=0.4, label="current")
    ax.set_xticks(x)
    ax.set_xticklabels([str(b) for b in btab["bucket"]], rotation=30)
    ax.set_title("mean score by %s bucket" % btab["feature"].iloc[0])
    ax.legend()
    fig.tight_layout()
    fig.savefig(path, dpi=110)
    plt.close(fig)
    return path


def plot_residuals(pdf, path):
    res = pdf["score_new"] - pdf["score_old"]
    fig, axes = plt.subplots(1, 2, figsize=(12, 5))
    axes[0].hist(res.dropna(), bins=80)
    axes[0].set_title("score_new - score_old")
    axes[1].scatter(pdf["score_old"], res, s=1, alpha=0.2)
    axes[1].axhline(0, color="r")
    axes[1].set_xlabel("score_old")
    axes[1].set_ylabel("residual")
    fig.tight_layout()
    fig.savefig(path, dpi=110)
    plt.close(fig)
    return path


def region_table(spark, pdf, period):
    # mean score by region, region comes from the customer 360 features (not on model input)
    reg = (read_c360_regions(spark, period)
           .select(KEY, "region_cd")
           .dropDuplicates([KEY]))
    reg_rows = reg.take(2000000)   # small enough, ~1.4M customers in prod
    reg_pdf = pd.DataFrame([r.asDict() for r in reg_rows])
    if reg_pdf.empty:
        return pd.DataFrame()
    m = pdf[[KEY, "score_old", "score_new"]].merge(reg_pdf, on=KEY, how="left")
    m["region_cd"] = m["region_cd"].fillna("UNK")
    g = m.groupby("region_cd").agg(rows=(KEY, "size"), mean_old=("score_old", "mean"),
                                    mean_new=("score_new", "mean")).reset_index()
    g["shift"] = g["mean_new"] - g["mean_old"]
    g["r2"] = [r2_score(m.loc[m.region_cd == r, "score_old"], m.loc[m.region_cd == r, "score_new"])
               for r in g["region_cd"]]
    return g


def read_c360_regions(spark, period, run_date=None):
    run_date = run_date or RUN_DATE
    p = build_path("C360", run_date, period)
    print("reading", p)
    return spark.read.parquet(p)


def check_regions(reg_tab):
    if reg_tab.empty:
        log_check("region_table", None, None, "WARN", "no regions")
        return
    for _, r in reg_tab.iterrows():
        if r["rows"] < SEGMENT_MIN_ROWS:
            continue
        log_check("region_mean_shift_%s" % r["region_cd"], abs(r["shift"]), MEAN_SHIFT_MAX,
                  status_for(abs(r["shift"]), MEAN_SHIFT_MAX, higher_is_better=False))
        if not pd.isna(r["r2"]):
            log_check("region_r2_%s" % r["region_cd"], r["r2"], R2_MIN, status_for(r["r2"], R2_MIN, R2_WARN))


# def check_r2_by_month(spark, dates):
#     # tried chaining the last 6 runs, too slow on the shared queue
#     prev = None
#     for d in dates:
#         cur = read_scores(spark, d).toPandas()
#         if prev is not None:
#             m = cur.merge(prev, on="cust_id", suffixes=("_n", "_o"))
#             print(d, r2_score(m.score_o, m.score_n))
#         prev = cur
#
# check_r2_by_month(spark, spark_model_config.dates)


def write_results(run_date, extra=None):
    ensure_dirs()
    out = {
        "run_date": run_date,
        "generated": datetime.datetime.now().isoformat(),
        "checks": RESULTS,
    }
    if extra:
        out.update(extra)
    p = os.path.join(OUT_DIR, "r2_reasonableness_%s.json" % run_date)
    with open(p, "w") as fh:
        json.dump(out, fh, indent=2, default=str)
    pd.DataFrame(RESULTS).to_csv(os.path.join(OUT_DIR, "r2_reasonableness_%s.csv" % run_date), index=False)
    print("wrote", p)
    return p


def summarize():
    n_fail = sum(1 for r in RESULTS if r["status"] == "FAIL")
    n_warn = sum(1 for r in RESULTS if r["status"] == "WARN")
    n_pass = sum(1 for r in RESULTS if r["status"] == "PASS")
    print("=" * 80)
    print("PASS=%s WARN=%s FAIL=%s" % (n_pass, n_warn, n_fail))
    print("=" * 80)
    for r in RESULTS:
        if r["status"] == "FAIL":
            print("  FAIL:", r["check"], r["value"], r["detail"])
    return n_fail


def parse_args(argv=None):
    p = argparse.ArgumentParser(description="R2-style reasonableness tests: current vs prior attrition run")
    p.add_argument("--run_date", default=RUN_DATE, help="current run date yyyy-mm-dd")
    p.add_argument("--prior_run_date", default=None, help="prior run date; defaults to 28 days before run_date")
    p.add_argument("--segment", default=None, help="only test one segment_cd")
    p.add_argument("--skip_plots", action="store_true")
    p.add_argument("--skip_shap", action="store_true")
    p.add_argument("--from_parquet", action="store_true", help="read scores from the HDFS parquet copy instead of Hive")
    p.add_argument("--sample_frac", type=float, default=1.0)
    p.add_argument("--total_memory", type=int, default=60)
    p.add_argument("--total_vcpu", type=int, default=6)
    p.add_argument("--strict", action="store_true", help="exit 1 on any FAIL")
    return p.parse_args(argv)


def main():
    args = parse_args()
    t0 = time.time()

    run_date = args.run_date
    prior_run_date = args.prior_run_date or date_minus_days(run_date, 28)
    period = period_from_date(run_date)
    prior_period = period_from_date(prior_run_date)
    print("run_date", run_date, "prior_run_date", prior_run_date)
    print("period", period, "prior_period", prior_period)
    print("months in window:", month_end_list(period, 3))

    ensure_dirs()

    spark = generate_spark_instance(total_memory=args.total_memory, total_vcpu=args.total_vcpu,
                                    app_name="r2_reasonableness_" + run_date)
    spark.conf.set("spark.sql.shuffle.partitions", "400")
    # spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
    sqlContext = SQLContext(spark.sparkContext)  # old notebook code still uses sqlContext below
    print("eeeee")

    # ------------------------------------------------------------ 1. scores
    print("\n### 1. score comparison")
    if args.from_parquet:
        new_sc = read_scores_parquet(spark, run_date).select(KEY, F.col(SCORE).alias("score_new"),
                                                             F.col("score_decile").alias("decile_new_tbl"),
                                                             F.col("score_band").alias("band_new"))
        old_sc = spark.read.parquet(PRIOR_RUN_ROOT + "FD_SCORES_" + prior_run_date + "/" + prior_period + ".parquet") \
            .select(KEY, F.col(SCORE).alias("score_old"), F.col("score_decile").alias("decile_old_tbl"),
                    F.col("score_band").alias("band_old"))
        both = new_sc.join(old_sc, KEY, "full_outer")
    else:
        both = score_compare_frame(spark, run_date, prior_run_date)

    if args.sample_frac < 1.0:
        both = both.sample(False, args.sample_frac, seed=mcfg.SEED)

    both.createOrReplaceTempView("v_score_compare")
    big_movers = spark.sql(f"""
        SELECT cust_id, score_old, score_new, ABS(score_new - score_old) AS abs_move
        FROM v_score_compare
        WHERE score_old IS NOT NULL AND score_new IS NOT NULL
          AND ABS(score_new - score_old) > {MEAN_SHIFT_MAX * 6}
        ORDER BY abs_move DESC
    """)
    n_big = big_movers.count()
    log_check("customers_moving_more_than_0.3", n_big, None, "INFO")
    big_movers.show(20, False)

    both_pdf = both.toPandas()
    print("pandas rows", len(both_pdf))
    # both_pdf.to_pickle("/tmp/both_pdf.pkl")

    n_new, n_old = check_row_counts(both_pdf)
    pdf = both_pdf.dropna(subset=["score_new", "score_old"]).copy()
    print("matched rows", len(pdf))
    if len(pdf) == 0:
        print("nothing matched, the prior run probably isn't there")
        write_results(run_date)
        spark.stop()
        sys.exit(2)

    r2 = check_r2(pdf)
    check_mean_shift(pdf)
    check_ks(pdf)
    pdf, tab = check_deciles(pdf)
    check_table_deciles(pdf)
    band = check_bands(pdf)

    # ------------------------------------------------------------ 2. segments
    print("\n### 2. per-segment tables")
    mi_new = read_model_input(spark, period)
    mi_new = mi_new.persist(StorageLevel.MEMORY_AND_DISK)
    seg_map = mi_new.select(KEY, "segment_cd").dropDuplicates([KEY]).toPandas()
    if args.segment:
        seg_map = seg_map[seg_map["segment_cd"] == args.segment]
        pdf = pdf[pdf[KEY].isin(seg_map[KEY])]
        print("segment filter", args.segment, "rows", len(pdf))
    seg_pdf = segment_table(pdf, seg_map)
    print(seg_pdf.to_string(index=False))
    check_segments(seg_pdf)
    seg_pdf.to_csv(os.path.join(OUT_DIR, "r2_segment_table_%s.csv" % run_date), index=False)

    # for seg in SEGMENTS:
    #     g = pdf.merge(seg_map, on=KEY)
    #     g = g[g.segment_cd == seg]
    #     print(seg, len(g), r2_score(g.score_old, g.score_new))

    # ------------------------------------------------------------ 3. features
    print("\n### 3. model input feature checks")
    mi_old = read_model_input(spark, prior_period)
    check_schema_drift(mi_new, mi_old)
    num_cols = [c for c, t in mi_new.dtypes if t not in ("string", "date", "timestamp") and c != "period"]
    print("numeric feature columns", len(num_cols))
    prof_new = feature_profile(mi_new, num_cols)
    prof_old = feature_profile(mi_old, num_cols)
    shift = check_feature_shift(prof_new, prof_old)
    shift.to_csv(os.path.join(OUT_DIR, "r2_feature_shift_%s.csv" % run_date), index=False)
    check_label_rate(mi_new, mi_old)

    rc_new = mi_new.count()
    rc_old = mi_old.count()
    pct = abs(rc_new - rc_old) / float(max(rc_old, 1))
    log_check("model_input_rowcount_pct", pct, ROWCOUNT_PCT_MAX,
              status_for(pct, ROWCOUNT_PCT_MAX, higher_is_better=False), "new=%s old=%s" % (rc_new, rc_old))

    dup = mi_new.groupBy(KEY).count().where(F.col("count") > 1).count()
    log_check("model_input_duplicate_keys", dup, 0, "PASS" if dup == 0 else "FAIL")

    # scores without model input / model input without scores
    sc_keys = both.where(F.col("score_new").isNotNull()).select(KEY)
    orphan = sc_keys.join(mi_new.select(KEY), KEY, "left_anti").count()
    log_check("scores_without_model_input", orphan, 0, "PASS" if orphan == 0 else "WARN")
    unscored = mi_new.select(KEY).join(sc_keys, KEY, "left_anti").count()
    log_check("model_input_without_score", unscored, 0, "PASS" if unscored < 100 else "WARN")

    # ------------------------------------------------------------ 4. shap
    shap_pdf = None
    if not args.skip_shap:
        print("\n### 4. SHAP stability")
        try:
            shap_pdf = check_shap_stability(spark, run_date, prior_run_date)
            print(shap_pdf.sort_values("rank_new").head(15).to_string(index=False))
        except Exception as e:  # shap partition missing is common in dev
            log_check("shap_stability", None, None, "WARN", str(e)[:200])

    # ------------------------------------------------------------ 5. score vs features (R2 of a linear fit)
    print("\n### 5. linear reasonableness: score ~ core features")
    feat_pdf = mi_new.select([KEY] + CORE_FEATURES).sample(False, 0.05, seed=mcfg.SEED).toPandas()
    feat_pdf = feat_pdf.merge(pdf[[KEY, "score_new"]], on=KEY, how="inner")
    lin_rows = []
    for c in CORE_FEATURES:
        x = pd.to_numeric(feat_pdf[c], errors="coerce").astype(float)
        y = feat_pdf["score_new"].astype(float)
        ok = ~(x.isna() | y.isna())
        if ok.sum() < 50:
            continue
        slope, intercept = np.polyfit(x[ok], y[ok], 1)
        yhat = slope * x[ok] + intercept
        lin_rows.append({"feature": c, "slope": slope, "intercept": intercept, "r2": r2_score(y[ok], yhat),
                         "corr": pearson(x[ok], y[ok])})
    lin_pdf = pd.DataFrame(lin_rows)
    print(lin_pdf.to_string(index=False))
    # expected signs from the model doc: higher balance -> lower attrition, etc.
    expected_sign = {"total_bal": -1, "product_cnt": -1, "bureau_score": -1, "utilization_pct": 1,
                     "bal_trend_3m": -1, "total_rev_12m": -1, "digital_flag": -1}
    for _, r in lin_pdf.iterrows():
        exp = expected_sign.get(r["feature"])
        if exp is None or pd.isna(r["corr"]):
            continue
        ok = np.sign(r["corr"]) == exp or abs(r["corr"]) < 0.02
        log_check("direction_%s" % r["feature"], r["corr"], exp, "PASS" if ok else "WARN")

    # ------------------------------------------------------------ 5b. range / bands / version
    print("\n### 5b. score range, band thresholds, model version")
    check_score_range(pdf)
    check_band_thresholds(pdf)
    check_score_psi(pdf)
    try:
        model_version_check(spark, run_date, prior_run_date)
    except Exception as e:
        log_check("model_version_check", None, None, "WARN", str(e)[:200])

    # ------------------------------------------------------------ 5c. lift / calibration vs labels
    # labels: attrition_flag on the CURRENT model input is the outcome for the PRIOR run's customers
    # (the flag looks back one month). So prior scores get evaluated against current labels, and the
    # current scores against... nothing yet. We use the prior labels as a proxy, model risk ok'd it.
    print("\n### 5c. lift and calibration")
    lab_cur = mi_new.select(KEY, F.col(spark_model_config.label_col).cast(DoubleType()).alias("label_cur"))
    lab_prior = mi_old.select(KEY, F.col(spark_model_config.label_col).cast(DoubleType()).alias("label_prior"))
    lab_pdf = lab_cur.join(lab_prior, KEY, "outer").sample(False, 0.25, seed=mcfg.SEED).toPandas()
    lab_pdf = lab_pdf.merge(pdf[[KEY, "score_old", "score_new"]], on=KEY, how="inner")
    print("label rows", len(lab_pdf))
    lift_old = lift_table(lab_pdf, "score_old", "label_cur")
    lift_new = lift_table(lab_pdf, "score_new", "label_prior")
    print(lift_old.round(4).to_string(index=False))
    print(lift_new.round(4).to_string(index=False))
    check_lift(lift_new, lift_old)
    check_monotonic_deciles(lift_old)
    cal = calibration_table(lab_pdf, "score_old", "label_cur")
    check_calibration(cal)
    lift_old.to_csv(os.path.join(OUT_DIR, "r2_lift_prior_%s.csv" % run_date), index=False)

    # ------------------------------------------------------------ 5d. bucket tables
    print("\n### 5d. bucket tables")
    bucket_specs = [
        ("product_cnt", [-1, 1, 2, 3, 5, 100], ["1", "2", "3", "4-5", "6+"]),
        ("bureau_score", [0, 580, 640, 700, 760, 900], ["<580", "580-639", "640-699", "700-759", "760+"]),
        ("utilization_pct", [-0.01, 0.1, 0.3, 0.5, 0.8, 10], ["<10%", "10-30%", "30-50%", "50-80%", "80%+"]),
        # ("total_bal", [-1e12, 0, 1000, 10000, 100000, 1e12], ["neg", "<1k", "1k-10k", "10k-100k", "100k+"]),
    ]
    btabs = []
    for col, edges, labels in bucket_specs:
        bt = bucket_table(pdf, feat_pdf, col, edges, labels)
        print(bt.round(4).to_string(index=False))
        check_buckets(bt)
        btabs.append(bt)
    if btabs:
        pd.concat(btabs).to_csv(os.path.join(OUT_DIR, "r2_bucket_tables_%s.csv" % run_date), index=False)

    # ------------------------------------------------------------ 5e. regions
    print("\n### 5e. regions")
    try:
        reg_tab = region_table(spark, pdf, period)
        print(reg_tab.round(4).to_string(index=False))
        check_regions(reg_tab)
        reg_tab.to_csv(os.path.join(OUT_DIR, "r2_region_table_%s.csv" % run_date), index=False)
    except Exception as e:  # C360 parquet for the run date isn't always there in dev
        log_check("region_table", None, None, "WARN", str(e)[:200])
        reg_tab = pd.DataFrame()
    # print(reg_tab.sort_values("shift").head())

    # ------------------------------------------------------------ 6. old sqlContext bits
    # leftover from the 1.6 days - row count by band through sqlContext, kept because model risk
    # compares this number to their own extract
    band_counts = sqlContext.sql("SELECT band_new, COUNT(*) AS n FROM v_score_compare GROUP BY band_new")
    band_counts.show()

    # ------------------------------------------------------------ 7. plots
    if not args.skip_plots:
        print("\n### 7. plots")
        plot_scatter(pdf, os.path.join(PLOT_DIR, "r2_scatter_%s.png" % run_date))
        plot_decile_heatmap(tab, os.path.join(PLOT_DIR, "r2_decile_transition_%s.png" % run_date))
        plot_hist_overlay(pdf["score_old"], pdf["score_new"], os.path.join(PLOT_DIR, "r2_score_hist_%s.png" % run_date),
                          "score distribution prior vs current")
        if len(seg_pdf):
            plot_segment_bars(seg_pdf, os.path.join(PLOT_DIR, "r2_segment_means_%s.png" % run_date))
        plot_feature_shift(shift, os.path.join(PLOT_DIR, "r2_feature_shift_%s.png" % run_date))
        plot_band_mix(band, os.path.join(PLOT_DIR, "r2_band_mix_%s.png" % run_date))
        plot_lift(lift_new, lift_old, os.path.join(PLOT_DIR, "r2_lift_%s.png" % run_date))
        plot_calibration(cal, os.path.join(PLOT_DIR, "r2_calibration_%s.png" % run_date))
        plot_residuals(pdf, os.path.join(PLOT_DIR, "r2_residuals_%s.png" % run_date))
        for bt in btabs:
            if not bt.empty:
                plot_buckets(bt, os.path.join(PLOT_DIR, "r2_bucket_%s_%s.png" % (bt["feature"].iloc[0], run_date)))
        # for c in CORE_FEATURES:
        #     plot_hist_overlay(...)  # too many pngs, model risk only wants the summary ones

    # ------------------------------------------------------------ done
    both.unpersist()
    mi_new.unpersist()
    n_fail = summarize()
    write_markdown_summary(run_date, prior_run_date, seg_pdf, lin_pdf)
    write_results(run_date, {"prior_run_date": prior_run_date, "r2": r2, "rows_new": n_new, "rows_old": n_old,
                             "elapsed_s": round(time.time() - t0, 1)})
    print("elapsed %.1fs" % (time.time() - t0))
    spark.stop()
    if args.strict and n_fail:
        sys.exit(1)


if __name__ == "__main__":
    main()
