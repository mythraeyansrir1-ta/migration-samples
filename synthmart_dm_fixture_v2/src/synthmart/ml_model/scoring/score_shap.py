"""SHAP reason codes for the attrition scores.

Explains the HIGH and MEDIUM band customers with the sklearn RF (models/attrition_rf_v3.pkl) because
TreeExplainer can not read the Spark model. Writes the top features per customer to
SYNTH_MART.mart_shap_explanations and the SHAP parquet.
"""
import os
import sys
import time
import pickle
from collections import defaultdict

import numpy as np
import pandas as pd

from pyspark import SparkContext
from pyspark.sql import DataFrame as DF, SparkSession, Row
import pyspark.sql.functions as F

from synthmart.ml_model import config
from synthmart.ml_model.config import spark_model_config
from synthmart.ml_model.Utils.session_init import session_init
from synthmart.ml_model.Utils.dates import to_period
from lakeio.io import invalidate_impala

try:
    import shap
except ImportError:  # shap is only on the GPU edge node image
    shap = None


# Creating variables
cfg = spark_model_config
data_mart_name = config.data_mart_name
SHAP_TABLE = "SYNTH_MART.mart_shap_explanations"
MODEL_FILE = cfg.sklearn_model_file
FEATURES = list(cfg.sklearn_feature_cols)
TOP_N = 5
BANDS_TO_EXPLAIN = ("HIGH", "MEDIUM")
MAX_CUSTOMERS = 400000       # collect() limit, the driver dies above ~600k
CHUNK = 20000

# reason code text shown to the RMs
REASON_TEXT = {
    "total_bal": "Total balances changed",
    "product_cnt": "Number of products held",
    "bureau_score": "Credit bureau score",
    "utilization_pct": "Card utilisation",
    "bal_trend_3m": "3 month balance trend",
    "total_rev_12m": "Relationship revenue",
    "digital_flag": "Digital engagement",
    "total_bal_d1": "Balance drop last month",
    "product_cnt_d1": "Product closed last month",
    "utilization_pct_d1": "Utilisation change last month",
}


def model_input_path(run_date, period):
    return "/tables/" + str(data_mart_name) + "/MODEL_INPUT/FD_MODEL_INPUT_" + str(run_date) + "/" + str(period) + ".parquet"


def shap_path(run_date, period):
    return "/tables/" + str(data_mart_name) + "/SHAP/FD_SHAP_" + str(run_date) + "/" + str(period) + ".parquet"


def load_sklearn_model(path=MODEL_FILE):
    with open(path, "rb") as fh:
        model = pickle.load(fh)
    feats_file = path.replace(".pkl", "_features.pkl")
    feats = FEATURES
    if os.path.exists(feats_file):
        with open(feats_file, "rb") as fh:
            feats = pickle.load(fh)
    print("loaded", type(model).__name__, "with", len(feats), "features")
    return model, feats


def customers_to_explain(spark, run_date):
    bands = ", ".join(["'%s'" % b for b in BANDS_TO_EXPLAIN])
    q = (
        "SELECT cust_id, score, score_band FROM SYNTH_MART.mart_attrition_scores "
        "WHERE run_date = '" + run_date + "' AND model_nm = '" + cfg.model_nm + "' AND score_band IN (" + bands + ")"
    )
    return spark.sql(q)


def delta_wide(spark, period):
    return spark.sql(f"""
        SELECT cust_id,
               max(CASE WHEN feature_nm = 'total_bal' THEN delta_abs END) AS total_bal_d1,
               max(CASE WHEN feature_nm = 'product_cnt' THEN delta_abs END) AS product_cnt_d1,
               max(CASE WHEN feature_nm = 'utilization_pct' THEN delta_abs END) AS utilization_pct_d1
        FROM SYNTH_FEATURES.ftr_delta_features
        WHERE period = '{period}'
        GROUP BY cust_id
    """)


def build_explain_frame(spark, run_date, period, feats):
    custs = customers_to_explain(spark, run_date)
    mi = session_init().read.parquet(model_input_path(run_date, period)).where(F.col("period") == period)
    df = custs.join(mi, "cust_id", "inner").join(delta_wide(spark, period), "cust_id", "left")
    sel = ["cust_id", "score"] + [F.col(c).cast("double").alias(c) for c in feats if c in df.columns]
    df = df.select(*sel)
    # highest scores first so the limit keeps the riskiest customers
    df = df.orderBy(F.col("score").desc()).limit(MAX_CUSTOMERS)
    return df.cache()


def frame_to_pandas(df, feats):
    # whole frame to the driver as Row objects
    rows = df.collect()
    print("collected", len(rows), "rows")
    pdf = pd.DataFrame([r.asDict() for r in rows])
    for c in feats:
        if c not in pdf.columns:
            pdf[c] = 0.0
    pdf[feats] = pdf[feats].fillna(pdf[feats].median())
    return pdf


def explain_tree(model, X):
    """Returns the SHAP values for class 1.

    Args:
        model: Fitted sklearn tree ensemble.
        X (numpy.ndarray): Feature matrix.

    Returns:
        numpy.ndarray: n_rows x n_features SHAP values.
    """
    if shap is None:
        return None
    explainer = shap.TreeExplainer(model)
    out = []
    for start in range(0, X.shape[0], CHUNK):
        sv = explainer.shap_values(X[start:start + CHUNK])
        sv = sv[1] if isinstance(sv, list) else sv
        out.append(sv)
        print("shap chunk", start, "done")
    return np.vstack(out) if out else np.zeros((0, X.shape[1]))


def approx_contributions(model, X):
    # fallback when shap is not installed: importance * standardised deviation from the mean
    imp = getattr(model, "feature_importances_", np.ones(X.shape[1]) / X.shape[1])
    mu = X.mean(axis=0)
    sd = X.std(axis=0)
    sd[sd == 0] = 1.0
    return ((X - mu) / sd) * imp


def top_n_reasons(cust_ids, values, feats, n=TOP_N):
    rows = []
    for i, cid in enumerate(cust_ids):
        v = values[i]
        # only features that push the score up count as reasons
        order = np.argsort(-v)[:n]
        rank = 1
        for j in order:
            if v[j] <= 0:
                continue
            rows.append((cid, feats[j], float(v[j]), rank))
            rank += 1
    return rows


def reason_summary(rows):
    counts = defaultdict(int)
    for _, f, _, r in rows:
        if r == 1:
            counts[f] += 1
    total = float(sum(counts.values())) or 1.0
    for f, c in sorted(counts.items(), key=lambda kv: -kv[1]):
        print("top reason %-22s %6d (%.1f%%)  %s" % (f, c, 100 * c / total, REASON_TEXT.get(f, "")))
    return counts


def rows_to_spark(spark, rows, run_date):
    sc = SparkContext.getOrCreate()
    rdd = sc.parallelize([Row(cust_id=r[0], feature_nm=r[1], shap_value=r[2], feature_rank=r[3]) for r in rows], 200)
    sdf = spark.createDataFrame(rdd)
    return (sdf.withColumn("model_nm", F.lit(cfg.model_nm))
               .withColumn("feature_rank", F.col("feature_rank").cast("tinyint"))
               .withColumn("run_date", F.lit(run_date)))


def write_shap(spark, sdf, run_date, period):
    sdf.createOrReplaceTempView("shap_rows")
    spark.sql(f"""
        INSERT OVERWRITE TABLE {SHAP_TABLE} PARTITION (run_date = '{run_date}')
        SELECT cust_id, model_nm, feature_nm, shap_value, feature_rank
        FROM shap_rows
    """)
    path = shap_path(run_date, period)
    sdf.withColumn("period", F.lit(period)).write.mode("overwrite").parquet(path)
    print("shap parquet ->", path)
    invalidate_impala(SHAP_TABLE)
    return path


def additivity_check(model, X, values, n=2000, tol=0.02):
    # shap values + expected value should give back predict_proba (only with real shap)
    if shap is None or len(X) == 0:
        return None
    explainer = shap.TreeExplainer(model)
    ev = explainer.expected_value
    ev = ev[1] if isinstance(ev, (list, np.ndarray)) and np.size(ev) > 1 else ev
    idx = np.arange(min(n, len(X)))
    recon = values[idx].sum(axis=1) + ev
    proba = model.predict_proba(X[idx])[:, 1]
    err = np.abs(recon - proba)
    print("additivity: mean abs err %.5f, max %.5f" % (err.mean(), err.max()))
    if err.max() > tol:
        print("WARN shap values do not add up to the model output")
    return float(err.max())


def shap_summary_plot(values, X, feats, out_path="output/plots/shap_summary.png"):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    if shap is not None:
        plt.figure()
        shap.summary_plot(values, X, feature_names=feats, show=False, max_display=len(feats))
        plt.tight_layout()
        plt.savefig(out_path, dpi=110)
        plt.close()
        return out_path
    # simple mean |value| bar chart when shap is missing
    mean_abs = np.abs(values).mean(axis=0)
    order = np.argsort(mean_abs)
    fig, ax = plt.subplots(figsize=(7, 4))
    ax.barh([feats[i] for i in order], mean_abs[order], color="#c44e52")
    ax.set_xlabel("mean |contribution|")
    ax.set_title("approximate contributions (shap not installed)")
    d = os.path.dirname(out_path)
    if d and not os.path.exists(d):
        os.makedirs(d)
    fig.tight_layout()
    fig.savefig(out_path, dpi=110)
    plt.close(fig)
    return out_path


def dependence_plots(values, X, feats, top_k=3, out_dir="output/plots"):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    mean_abs = np.abs(values).mean(axis=0)
    paths = []
    for j in np.argsort(-mean_abs)[:top_k]:
        fig, ax = plt.subplots(figsize=(6, 4))
        sample = np.random.RandomState(config.SEED).choice(len(X), min(20000, len(X)), replace=False)
        ax.scatter(X[sample, j], values[sample, j], s=2, alpha=0.3)
        ax.axhline(0, color="grey", linewidth=0.5)
        ax.set_xlabel(feats[j])
        ax.set_ylabel("contribution")
        p = os.path.join(out_dir, "shap_dependence_%s.png" % feats[j])
        fig.savefig(p, dpi=110)
        plt.close(fig)
        paths.append(p)
    return paths


def reason_mix_by_band(spark, sdf, run_date):
    # which reasons drive HIGH vs MEDIUM, from the rows just built
    sdf.where(F.col("feature_rank") == 1).createOrReplaceTempView("shap_rank1")
    mix = spark.sql(f"""
        SELECT s.score_band, r.feature_nm, count(*) AS n
        FROM shap_rank1 r
        JOIN SYNTH_MART.mart_attrition_scores s
          ON s.cust_id = r.cust_id AND s.run_date = '{run_date}'
        GROUP BY s.score_band, r.feature_nm
        ORDER BY s.score_band, n DESC
    """)
    mix.show(40, False)
    return mix


def write_reason_text(counts, out_path="output/scoring/reason_codes.csv"):
    d = os.path.dirname(out_path)
    if d and not os.path.exists(d):
        os.makedirs(d)
    pdf = pd.DataFrame([(f, REASON_TEXT.get(f, f), c) for f, c in counts.items()],
                       columns=["feature_nm", "reason_text", "rank1_cnt"]).sort_values("rank1_cnt", ascending=False)
    pdf.to_csv(out_path, index=False)
    return out_path


# LIME was tried first (2024-02), far too slow for 300k customers
# from lime.lime_tabular import LimeTabularExplainer
# lime_exp = LimeTabularExplainer(X_train, feature_names=feats, class_names=["retained", "attrited"])
# for i in range(len(X)):
#     e = lime_exp.explain_instance(X[i], model.predict_proba, num_features=TOP_N)
#     rows.extend([(cust_ids[i], f, w, k + 1) for k, (f, w) in enumerate(e.as_list())])


def reason_stability(spark, sdf, run_date):
    # how many customers kept the same rank-1 reason as in the previous run
    prev_all = spark.table("SYNTH_MART.mart_shap_explanations").where(
        (F.col("model_nm") == cfg.model_nm) & (F.col("run_date") < run_date) & (F.col("feature_rank") == 1))
    prev_rd = prev_all.agg(F.max("run_date")).first()[0]
    if prev_rd is None:
        print("no previous shap run")
        return None
    prev = prev_all.where(F.col("run_date") == prev_rd).select("cust_id", F.col("feature_nm").alias("prev_feature"))
    curr = sdf.where(F.col("feature_rank") == 1).select("cust_id", "feature_nm")
    j = curr.join(prev, "cust_id", "inner")
    r = j.agg(F.count(F.lit(1)).alias("n"),
              F.sum(F.when(F.col("feature_nm") == F.col("prev_feature"), 1).otherwise(0)).alias("same")).first()
    share = float(r["same"] or 0) / r["n"] if r["n"] else 0.0
    print("rank-1 reason unchanged vs %s for %.1f%% of %s customers" % (prev_rd, 100 * share, r["n"]))
    return share


def global_importance(values, feats, out_path="output/scoring/shap_global_importance.csv"):
    mean_abs = np.abs(values).mean(axis=0)
    mean_pos = np.where(values > 0, values, 0).mean(axis=0)
    pdf = pd.DataFrame({"feature_nm": feats, "mean_abs": mean_abs, "mean_pos": mean_pos,
                        "reason_text": [REASON_TEXT.get(f, f) for f in feats]})
    pdf = pdf.sort_values("mean_abs", ascending=False)
    d = os.path.dirname(out_path)
    if d and not os.path.exists(d):
        os.makedirs(d)
    pdf.to_csv(out_path, index=False)
    print(pdf)
    return pdf


def validate_rows(rows, n_customers):
    # every explained customer should have at least one reason, ranks 1..TOP_N without gaps
    by_cust = defaultdict(list)
    for cid, _, _, rank in rows:
        by_cust[cid].append(rank)
    no_reason = n_customers - len(by_cust)
    gaps = sum(1 for ranks in by_cust.values() if sorted(ranks) != list(range(1, len(ranks) + 1)))
    print("customers without a positive reason: %d, rank gaps: %d" % (no_reason, gaps))
    return no_reason, gaps


def explain_one(model, x, feats):
    # notebook helper: explanation for a single customer row (dict of feature -> value)
    X = np.array([[float(x.get(f, 0.0) or 0.0) for f in feats]])
    v = explain_tree(model, X)
    if v is None:
        v = approx_contributions(model, X)
    out = sorted(zip(feats, v[0]), key=lambda kv: -kv[1])
    for f, val in out:
        print("%-22s %+.4f  %s" % (f, val, REASON_TEXT.get(f, "")))
    return out


# KernelExplainer on the Spark model through a predict wrapper (2024-01) - 9 hours for 10k rows
# def spark_predict(X):
#     pdf = pd.DataFrame(X, columns=feats)
#     return pipe.transform(spark.createDataFrame(pdf)).select("probability").toPandas()...
# explainer = shap.KernelExplainer(spark_predict, shap.sample(X, 100))


def check_model_features(model, feats):
    # the pickle and the feature list must agree, otherwise the reasons point at the wrong columns
    n_model = getattr(model, "n_features_", None) or getattr(model, "n_features_in_", None)
    if n_model is not None and n_model != len(feats):
        raise ValueError("model expects %s features, feature list has %d" % (n_model, len(feats)))
    missing_text = [f for f in feats if f not in REASON_TEXT]
    if missing_text:
        print("WARN no reason text for:", missing_text)
    return True


def reason_text_rows(rows):
    # adds the RM facing text, used by the csv extract the insights team asked for
    out = []
    for cid, f, v, rank in rows:
        out.append({"cust_id": cid, "feature_nm": f, "shap_value": round(v, 6), "feature_rank": rank,
                    "reason_text": REASON_TEXT.get(f, f)})
    return out


def write_sample_extract(rows, n=5000, out_path="output/scoring/shap_sample.csv"):
    d = os.path.dirname(out_path)
    if d and not os.path.exists(d):
        os.makedirs(d)
    pdf = pd.DataFrame(reason_text_rows(rows[:n]))
    pdf.to_csv(out_path, index=False)
    print("sample extract ->", out_path, len(pdf))
    return out_path


def shap_by_segment(pdf, values, feats, seg_col="segment_cd"):
    # mean |contribution| per segment, only when the segment column came through
    if seg_col not in pdf:
        return None
    frame = pd.DataFrame(np.abs(values), columns=feats)
    frame[seg_col] = pdf[seg_col].values
    out = frame.groupby(seg_col).mean()
    print(out.round(4))
    return out


def negative_reasons(cust_ids, values, feats, n=3):
    # features pulling the score DOWN (protective factors) - kept for the RM screen v2, not written yet
    rows = []
    for i, cid in enumerate(cust_ids):
        v = values[i]
        for rank, j in enumerate(np.argsort(v)[:n], start=1):
            if v[j] >= 0:
                break
            rows.append((cid, feats[j], float(v[j]), rank))
    return rows


def reason_concentration(counts):
    # Herfindahl index of the rank-1 reasons; close to 1 means one feature explains everybody
    total = float(sum(counts.values())) or 1.0
    hhi = sum((c / total) ** 2 for c in counts.values())
    print("rank-1 reason concentration (HHI) %.3f over %d features" % (hhi, len(counts)))
    if hhi > 0.5:
        print("WARN one feature dominates the reasons, check the model / input")
    return hhi


def reason_sentence(feature_rows, max_reasons=3):
    """Turns the top reasons of one customer into the sentence shown on the RM screen.

    Args:
        feature_rows (list): (feature_nm, shap_value) tuples, highest first.
        max_reasons (int): How many reasons to mention.

    Returns:
        str: e.g. "Main drivers: Balance drop last month, Credit bureau score."
    """
    texts = []
    for f, v in feature_rows[:max_reasons]:
        if v <= 0:
            continue
        texts.append(REASON_TEXT.get(f, f.replace("_", " ")))
    if not texts:
        return "No single driver stands out."
    return "Main drivers: " + ", ".join(texts) + "."


def timing_line(t0, n_rows):
    secs = time.time() - t0
    rate = n_rows / secs if secs else 0.0
    return "explained %d customers in %.1f min (%.0f rows/s)" % (n_rows, secs / 60.0, rate)


def main(spark: SparkSession, run_date=None):

    run_date = run_date or cfg.scoring_date
    period = to_period(run_date)

    t0 = time.time()
    model, feats = load_sklearn_model()
    check_model_features(model, feats)

    df = build_explain_frame(spark, run_date, period, feats)
    print("customers to explain:", df.count())

    pdf = frame_to_pandas(df, feats)
    df.unpersist()

    X = pdf[feats].values.astype(np.float64)

    values = explain_tree(model, X)
    if values is None:
        print("eeeee shap not installed, using approximate contributions")
        values = approx_contributions(model, X)

    else:
        additivity_check(model, X, values)

    try:
        shap_summary_plot(values, X, feats)
        dependence_plots(values, X, feats)
    except Exception as e:
        print("shap plots failed:", e)

    rows = top_n_reasons(pdf["cust_id"].values, values, feats)
    global_importance(values, feats)

    print("reason rows:", len(rows))
    print(timing_line(t0, len(pdf)))
    if len(rows):
        print("example:", reason_sentence([(r[1], r[2]) for r in rows[:TOP_N]]))
    counts = reason_summary(rows)
    validate_rows(rows, len(pdf))
    write_sample_extract(rows)
    shap_by_segment(pdf, values, feats)

    write_reason_text(counts)
    reason_concentration(counts)

    sdf = rows_to_spark(spark, rows, run_date).cache()
    print(sdf.count())

    write_shap(spark, sdf, run_date, period)
    reason_mix_by_band(spark, sdf, run_date)
    try:
        reason_stability(spark, sdf, run_date)
    except Exception as e:
        print("reason stability failed:", e)
    sdf.unpersist()

    print("score_shap done in %.1f min" % ((time.time() - t0) / 60))
    return sdf


if __name__ == "__main__":
    spark = session_init()
    main(spark, sys.argv[1] if len(sys.argv) > 1 else None)
    spark.stop()
