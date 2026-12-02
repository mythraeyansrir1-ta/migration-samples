#!/usr/bin/env python3
# population_stability.py
#
# PSI (score / population) and CSI (characteristic) between two periods of the MODEL_INPUT parquet,
# done in pandas because the ml_model.monitoring.stability job only does the 12 monitored features
# and model risk asked for all of them. Ad hoc, not scheduled.
#
#   python3 population_stability.py --base_run_date 2025-04-27 --curr_run_date 2025-07-27
#   python3 population_stability.py --curr_run_date 2025-07-27 --bins 20 --features total_bal,bureau_score
#
# Results: output/psi_csi_<curr>_vs_<base>.csv, plus a parquet copy in the sandbox for the dashboard.

import os, sys, time
import argparse
import datetime
import math
import json

import numpy as np
import pandas as pd

from pyspark.sql import DataFrame as DF, SparkSession
import pyspark.sql.functions as F
from pyspark.sql.types import StructType, StructField, StringType, FloatType, DoubleType, LongType

from sparkprofile import generate_spark_instance
from synthmart.data_engineering.utils import period_from_date, date_minus_days, month_end_list
from synthmart.ml_model import config as mcfg
from synthmart.ml_model.config import spark_model_config

# Creating variables
BASE_RUN_DATE = "2025-04-27"
CURR_RUN_DATE = "2025-07-27"
# BASE_RUN_DATE = "2025-01-26"
# CURR_RUN_DATE = "2025-04-27"

DATA_MART_NAME = "SYNTH_MART"
N_BINS = 10
EPS = 1e-4
PSI_STABLE = 0.10
PSI_SHIFT = 0.25
SAMPLE_PER_PERIOD = 400000          # rows per period pulled to the driver
OUT_DIR = "output"
SANDBOX_PATH = "/user/svc_synthmart/sandbox/psi_csi/model_input"

# not features, never binned
EXCLUDE = {"cust_id", "period", "attrition_flag"}

CATEGORICAL = ["segment_cd", "digital_flag"]

# what "score" means for the population PSI: the model input has no score, so we use
# total_bal as the population proxy unless --score_parquet is passed
POP_PROXY = "total_bal"


def build_path(area, run_date, period, data_mart_name=DATA_MART_NAME):
    return "/tables/" + str(data_mart_name) + "/" + area + "/FD_" + area + "_" + str(run_date) + "/" + str(period) + ".parquet"


def read_period(spark, run_date, from_hive=False):
    period = period_from_date(run_date)
    if from_hive:
        return spark.sql(f"SELECT * FROM SYNTH_FEATURES.ftr_model_input WHERE period = '{period}'")
    path = build_path("MODEL_INPUT", run_date, period)
    print("reading", path)
    return spark.read.parquet(path)


def quantile_edges(base, n_bins):
    # bin edges from the base period quantiles; duplicates collapse (lots of zero balances)
    qs = np.linspace(0, 1, n_bins + 1)
    edges = np.unique(np.nanquantile(base, qs))
    if len(edges) < 2:
        return None
    edges[0] = -np.inf
    edges[-1] = np.inf
    return edges


def psi_from_counts(b_cnt, c_cnt, eps=EPS):
    b = np.asarray(b_cnt, dtype=float)
    c = np.asarray(c_cnt, dtype=float)
    b_pct = b / max(b.sum(), 1.0)
    c_pct = c / max(c.sum(), 1.0)
    b_pct = np.where(b_pct == 0, eps, b_pct)
    c_pct = np.where(c_pct == 0, eps, c_pct)
    contrib = (c_pct - b_pct) * np.log(c_pct / b_pct)
    return float(contrib.sum()), b_pct, c_pct, contrib


def numeric_psi(base, curr, n_bins=N_BINS):
    base = pd.to_numeric(pd.Series(base), errors="coerce")
    curr = pd.to_numeric(pd.Series(curr), errors="coerce")
    b_null = base.isna().sum()
    c_null = curr.isna().sum()
    edges = quantile_edges(base.dropna().values, n_bins)
    if edges is None:
        return None
    b_cnt, _ = np.histogram(base.dropna(), bins=edges)
    c_cnt, _ = np.histogram(curr.dropna(), bins=edges)
    # missing gets its own bin
    b_cnt = np.append(b_cnt, b_null)
    c_cnt = np.append(c_cnt, c_null)
    psi, b_pct, c_pct, contrib = psi_from_counts(b_cnt, c_cnt)
    labels = ["(%.4g, %.4g]" % (edges[i], edges[i + 1]) for i in range(len(edges) - 1)] + ["NULL"]
    return {"psi": psi, "bins": labels, "base_pct": b_pct, "curr_pct": c_pct, "contrib": contrib,
            "n_bins": len(labels)}


def categorical_psi(base, curr, max_levels=30):
    b = pd.Series(base).fillna("NULL").astype(str)
    c = pd.Series(curr).fillna("NULL").astype(str)
    levels = list(b.value_counts().head(max_levels).index)
    b_l = b.where(b.isin(levels), "OTHER")
    c_l = c.where(c.isin(levels), "OTHER")
    levels = sorted(set(b_l) | set(c_l))
    b_cnt = [int((b_l == lv).sum()) for lv in levels]
    c_cnt = [int((c_l == lv).sum()) for lv in levels]
    psi, b_pct, c_pct, contrib = psi_from_counts(b_cnt, c_cnt)
    return {"psi": psi, "bins": levels, "base_pct": b_pct, "curr_pct": c_pct, "contrib": contrib,
            "n_bins": len(levels)}


def csi_weighted(res, label_rates=None):
    # "CSI" here = PSI of the characteristic weighted by how much the bin's event rate differs
    # from the overall rate (what the old SAS macro did). Without label rates it equals PSI.
    if label_rates is None:
        return res["psi"]
    w = np.asarray(label_rates, dtype=float)
    w = np.abs(w - np.nanmean(w))
    w = w / (np.nansum(w) or 1.0)
    return float(np.nansum(res["contrib"] * (1 + w)))


def bin_event_rates(base_df, feat, edges_or_levels, is_cat):
    lab = spark_model_config.label_col
    if lab not in base_df:
        return None
    if is_cat:
        s = base_df[feat].fillna("NULL").astype(str)
        return [base_df.loc[s == lv, lab].mean() for lv in edges_or_levels]
    return None


def status(psi):
    if psi is None or (isinstance(psi, float) and math.isnan(psi)):
        return "NA"
    if psi < PSI_STABLE:
        return "STABLE"
    if psi < PSI_SHIFT:
        return "MINOR_SHIFT"
    return "MAJOR_SHIFT"


def bin_table(feat, res):
    return pd.DataFrame({
        "feature": feat,
        "bin": res["bins"],
        "base_pct": np.round(res["base_pct"], 6),
        "curr_pct": np.round(res["curr_pct"], 6),
        "contrib": np.round(res["contrib"], 6),
    })


def results_schema():
    return StructType([
        StructField("model_nm", StringType(), True),
        StructField("feature_nm", StringType(), True),
        StructField("psi", FloatType(), True),
        StructField("csi", DoubleType(), True),
        StructField("n_bins", LongType(), True),
        StructField("status", StringType(), True),
        StructField("base_run_date", StringType(), True),
        StructField("period", StringType(), True),
    ])


def plot_top(res_pdf, bins_pdf, path_prefix, top_n=6):
    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
    except ImportError:
        print("matplotlib not available, skipping plots")
        return []
    out = []
    top = res_pdf.sort_values("psi", ascending=False).head(top_n)["feature_nm"].tolist()
    for feat in top:
        b = bins_pdf[bins_pdf["feature"] == feat]
        fig, ax = plt.subplots(figsize=(9, 4))
        x = np.arange(len(b))
        ax.bar(x - 0.2, b["base_pct"], width=0.4, label="base")
        ax.bar(x + 0.2, b["curr_pct"], width=0.4, label="current")
        ax.set_xticks(x)
        ax.set_xticklabels(b["bin"], rotation=60, fontsize=6)
        ax.set_title("%s  PSI=%.4f" % (feat, res_pdf.loc[res_pdf.feature_nm == feat, "psi"].iloc[0]))
        ax.legend()
        fig.tight_layout()
        p = "%s_%s.png" % (path_prefix, feat)
        fig.savefig(p, dpi=100)
        plt.close(fig)
        out.append(p)
    return out


def segment_psi(b, c, feats, seg_col="segment_cd", n_bins=N_BINS, min_rows=2000):
    # PSI per segment for the numeric features; small segments skipped
    out = []
    if seg_col not in b:
        return pd.DataFrame()
    for seg in sorted(b[seg_col].dropna().unique()):
        bs = b[b[seg_col] == seg]
        cs = c[c[seg_col] == seg]
        if len(bs) < min_rows or len(cs) < min_rows:
            print("   segment %s too small (%s/%s)" % (seg, len(bs), len(cs)))
            continue
        for feat in feats:
            if feat in CATEGORICAL or bs[feat].dtype == object:
                continue
            r = numeric_psi(bs[feat], cs[feat], n_bins)
            if r is None:
                continue
            out.append({"segment_cd": seg, "feature_nm": feat, "psi": round(r["psi"], 6),
                        "rows_base": len(bs), "rows_curr": len(cs), "status": status(r["psi"])})
    return pd.DataFrame(out)


def characteristic_detail(b, c, feat, n_bins=N_BINS):
    """Mean of the label and of the feature by base-period bin, for the CSI write-up.

    Args:
        b (pandas.DataFrame): base period sample
        c (pandas.DataFrame): current period sample
        feat (str): numeric feature
        n_bins (int): bins

    Returns:
        pandas.DataFrame: one row per bin with counts, shares and label rates for both periods
    """
    lab = spark_model_config.label_col
    edges = quantile_edges(pd.to_numeric(b[feat], errors="coerce").dropna().values, n_bins)
    if edges is None:
        return pd.DataFrame()
    rows = []
    for nm, d in [("base", b), ("curr", c)]:
        x = pd.to_numeric(d[feat], errors="coerce")
        cut = pd.cut(x, bins=edges, include_lowest=True)
        g = d.assign(_bin=cut).groupby("_bin", observed=False).agg(
            n=(feat, "size"), feat_mean=(feat, "mean"), label_rate=(lab, "mean"))
        g["share"] = g["n"] / max(g["n"].sum(), 1)
        g["period"] = nm
        rows.append(g.reset_index())
    det = pd.concat(rows)
    det["feature"] = feat
    det["_bin"] = det["_bin"].astype(str)
    return det.pivot_table(index=["feature", "_bin"], columns="period",
                           values=["share", "label_rate", "feat_mean"]).reset_index()


def psi_history(out_dir=OUT_DIR):
    # PSI by feature for every earlier run in output/ (files written by this script)
    frames = []
    if not os.path.isdir(out_dir):
        return pd.DataFrame()
    for fn in sorted(os.listdir(out_dir)):
        if fn.startswith("psi_csi_") and not fn.startswith("psi_csi_bins_") and fn.endswith(".csv"):
            try:
                f = pd.read_csv(os.path.join(out_dir, fn))
            except Exception:
                continue
            f["run"] = fn[len("psi_csi_"):-4]
            frames.append(f[["run", "feature_nm", "psi"]])
    if not frames:
        return pd.DataFrame()
    return pd.concat(frames).pivot_table(index="feature_nm", columns="run", values="psi")


def alert_list(res_pdf, seg_pdf):
    alerts = []
    for _, r in res_pdf.iterrows():
        if r["psi"] >= mcfg.PSI_ALERT:
            alerts.append({"level": "ALERT", "feature_nm": r["feature_nm"], "segment_cd": "ALL", "psi": r["psi"]})
        elif r["psi"] >= mcfg.PSI_WARN:
            alerts.append({"level": "WARN", "feature_nm": r["feature_nm"], "segment_cd": "ALL", "psi": r["psi"]})
    if seg_pdf is not None and not seg_pdf.empty:
        for _, r in seg_pdf[seg_pdf["psi"] >= mcfg.PSI_ALERT].iterrows():
            alerts.append({"level": "ALERT", "feature_nm": r["feature_nm"], "segment_cd": r["segment_cd"],
                           "psi": r["psi"]})
    return alerts


# from scipy.stats import ks_2samp
# def ks_all(b, c, feats):
#     for f in feats:
#         print(f, ks_2samp(b[f].dropna(), c[f].dropna()))
#
# old monthly list used for the 2024 annual review
# REVIEW_RUN_DATES = ["2024-06-30", "2024-09-29", "2024-12-29", "2025-03-30"]


def parse_args():
    ap = argparse.ArgumentParser(description="PSI / CSI between two MODEL_INPUT periods (pandas)")
    ap.add_argument("--base_run_date", default=BASE_RUN_DATE)
    ap.add_argument("--curr_run_date", default=CURR_RUN_DATE)
    ap.add_argument("--bins", type=int, default=N_BINS)
    ap.add_argument("--features", default=None, help="comma separated; default all numeric features")
    ap.add_argument("--from_hive", action="store_true", help="read the Hive table instead of the parquet")
    ap.add_argument("--sample", type=int, default=SAMPLE_PER_PERIOD)
    ap.add_argument("--no_write", action="store_true", help="skip the sandbox parquet write")
    ap.add_argument("--plots", action="store_true")
    ap.add_argument("--segments", action="store_true", help="also PSI per segment_cd")
    ap.add_argument("--detail", default=None, help="comma separated features for the characteristic detail table")
    ap.add_argument("--history", action="store_true", help="pivot earlier runs found in output/")
    return ap.parse_args()


def main():
    args = parse_args()
    t0 = time.time()
    base_rd, curr_rd = args.base_run_date, args.curr_run_date
    base_p, curr_p = period_from_date(base_rd), period_from_date(curr_rd)
    print("base", base_rd, base_p, "current", curr_rd, curr_p)
    if base_p >= curr_p:
        print("base period must be before the current period")
        sys.exit(2)

    spark = generate_spark_instance(total_memory=60, total_vcpu=6, app_name="population_stability")

    frames = {}
    for label, rd in [("base", base_rd), ("curr", curr_rd)]:
        try:
            frames[label] = read_period(spark, rd, args.from_hive)
        except Exception as e:
            print("parquet read failed for", rd, "- falling back to Hive:", str(e)[:150])
            frames[label] = read_period(spark, rd, True)

    feats = None
    if args.features:
        feats = [f.strip() for f in args.features.split(",") if f.strip()]
    else:
        feats = [c for c, t in frames["base"].dtypes if c not in EXCLUDE]

    # make sure the feature exists in both periods
    for label, df in frames.items():
        missing = [c for c in feats if c not in df.columns]
        if missing:
            print(label, "is missing", missing)
            feats = [c for c in feats if c not in missing]
    print("features:", len(feats))

    base_df = frames["base"].select(*(feats + [spark_model_config.label_col])).withColumn("_p", F.lit("base"))
    curr_df = frames["curr"].select(*(feats + [spark_model_config.label_col])).withColumn("_p", F.lit("curr"))
    both = base_df.unionByName(curr_df)
    both = both.cache()
    counts = dict((r["_p"], r["count"]) for r in both.groupBy("_p").count().take(5))
    print("rows per period", counts)

    # sample down before pulling to pandas
    fracs = {k: min(1.0, args.sample / float(max(v, 1))) for k, v in counts.items()}
    print("sample fractions", fracs)
    pdf = both.sampleBy("_p", fractions=fracs, seed=mcfg.SEED).toPandas()
    both.unpersist()
    b = pdf[pdf["_p"] == "base"]
    c = pdf[pdf["_p"] == "curr"]
    print("pandas rows base=%s curr=%s" % (len(b), len(c)))

    res_rows = []
    bin_tabs = []
    for feat in feats:
        is_cat = feat in CATEGORICAL or b[feat].dtype == object
        try:
            r = categorical_psi(b[feat], c[feat]) if is_cat else numeric_psi(b[feat], c[feat], args.bins)
        except Exception as e:
            print("   failed on", feat, str(e)[:120])
            continue
        if r is None:
            print("   %-28s constant in base period, skipped" % feat)
            continue
        rates = bin_event_rates(b, feat, r["bins"], is_cat)
        csi = csi_weighted(r, rates)
        res_rows.append({
            "model_nm": spark_model_config.model_nm,
            "feature_nm": feat,
            "psi": round(r["psi"], 6),
            "csi": round(csi, 6),
            "n_bins": r["n_bins"],
            "status": status(r["psi"]),
            "base_run_date": base_rd,
            "period": curr_p,
        })
        bin_tabs.append(bin_table(feat, r))
        print("   %-28s psi=%.4f csi=%.4f %s" % (feat, r["psi"], csi, status(r["psi"])))

    res_pdf = pd.DataFrame(res_rows).sort_values("psi", ascending=False)
    bins_pdf = pd.concat(bin_tabs) if bin_tabs else pd.DataFrame()

    # population PSI on the proxy column
    if POP_PROXY in b:
        pop = numeric_psi(b[POP_PROXY], c[POP_PROXY], args.bins)
        print("\npopulation PSI (%s): %.4f %s" % (POP_PROXY, pop["psi"], status(pop["psi"])))

    print("\nsummary")
    print(res_pdf["status"].value_counts().to_string())
    print(res_pdf.head(20).to_string(index=False))

    os.makedirs(OUT_DIR, exist_ok=True)
    p = os.path.join(OUT_DIR, "psi_csi_%s_vs_%s.csv" % (curr_rd, base_rd))
    res_pdf.to_csv(p, index=False)
    bins_pdf.to_csv(os.path.join(OUT_DIR, "psi_csi_bins_%s_vs_%s.csv" % (curr_rd, base_rd)), index=False)
    print("wrote", p)

    seg_pdf = None
    if args.segments:
        if "segment_cd" not in b:
            # segment_cd may have been dropped by --features
            print("segment_cd not in the sample, skipping segment PSI")
        else:
            seg_pdf = segment_psi(b, c, [f for f in feats if f != "segment_cd"], n_bins=args.bins)
            print("\nsegment PSI, worst 20")
            print(seg_pdf.sort_values("psi", ascending=False).head(20).to_string(index=False))
            seg_pdf.to_csv(os.path.join(OUT_DIR, "psi_segments_%s_vs_%s.csv" % (curr_rd, base_rd)), index=False)

    if args.detail:
        for feat in [x.strip() for x in args.detail.split(",") if x.strip()]:
            if feat not in b:
                print("no such feature", feat)
                continue
            det = characteristic_detail(b, c, feat, args.bins)
            print("\ncharacteristic detail", feat)
            print(det.round(4).to_string(index=False))
            det.to_csv(os.path.join(OUT_DIR, "csi_detail_%s_%s.csv" % (feat, curr_rd)), index=False)

    alerts = alert_list(res_pdf, seg_pdf)
    with open(os.path.join(OUT_DIR, "psi_alerts_%s.json" % curr_rd), "w") as fh:
        json.dump({"base_run_date": base_rd, "curr_run_date": curr_rd, "alerts": alerts}, fh, indent=2, default=str)
    print("alerts:", len(alerts))

    if args.history:
        hist = psi_history()
        if not hist.empty:
            print(hist.round(4).to_string())

    if args.plots:
        os.makedirs(os.path.join(OUT_DIR, "plots"), exist_ok=True)
        plot_top(res_pdf, bins_pdf, os.path.join(OUT_DIR, "plots", "psi_%s" % curr_rd))

    if not args.no_write and len(res_pdf):
        res_df = spark.createDataFrame(res_pdf[[f.name for f in results_schema().fields]], schema=results_schema())
        # Coalesce to reduce small files on HDFS write
        res_df.coalesce(1).write.mode("overwrite").partitionBy("period").parquet(SANDBOX_PATH)
        print("wrote", SANDBOX_PATH, "period=" + curr_p)

    # res_df.write.mode("append").saveAsTable("synth_sandbox.psi_csi_adhoc")   # sandbox db got dropped

    print("done %.1fs" % (time.time() - t0))
    spark.stop()


if __name__ == "__main__":
    main()
