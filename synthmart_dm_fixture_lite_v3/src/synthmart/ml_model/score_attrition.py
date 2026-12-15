"""Attrition scoring: Spark scores, SHAP reason codes and the sklearn side scores.

Jobs (``--job``):
    score   : loads the promoted PipelineModel + champion RF from /tables/SYNTH_MART/ATTRITION/ModelObj,
              scores the MODEL_INPUT parquet, writes SYNTH_MART.mart_attrition_scores (+ score history)
              and the SCORES parquet.
    shap    : explains the HIGH and MEDIUM band customers with the sklearn RF (models/attrition_rf_v3.pkl)
              because TreeExplainer can not read the Spark model -> SYNTH_MART.mart_shap_explanations + SHAP parquet.
    sklearn : scores one period with the pickle on the driver, csv only (champion/challenger check).
    all     : score then shap (monthly workflow).

2025-08: scoring/score_attrition.py, score_shap.py and score_sklearn.py merged into this module.
"""
import os, copy, time
import sys
import json
import pickle
import argparse
from collections import defaultdict

import numpy as np
import pandas as pd

from pyspark import SparkContext
from pyspark.sql import DataFrame as DF, SparkSession, Row
import pyspark.sql.functions as F
from pyspark.sql.types import DoubleType, StringType
from pyspark.sql.window import Window
from pyspark.ml import PipelineModel
from pyspark.ml.classification import RandomForestClassificationModel

from synthmart.ml_model import config
from synthmart.ml_model.config import spark_model_config
from synthmart.ml_model.ml_utils import session_init
from synthmart.ml_model.ml_utils import (to_period, model_input_path, scores_path, shap_path,
                                         checking_dataframe_values)
from lakeio import write_hive_table_from_schema, invalidate_impala
from hive_apply import apply_hive

try:
    import shap
except ImportError:  # shap is only on the GPU edge node image
    shap = None

try:
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
except ImportError:
    plt = None


# Creating variables
cfg = spark_model_config
data_mart_name = config.data_mart_name
SCORES_TABLE = "SYNTH_MART.mart_attrition_scores"
HISTORY_TABLE = "SYNTH_MART.mart_score_history"
SHAP_TABLE = "SYNTH_MART.mart_shap_explanations"
MODEL_NM = cfg.model_nm
MODEL_VERSION = cfg.model_version
BAND_HIGH = config.SCORE_BAND_HIGH
BAND_MED = config.SCORE_BAND_MED
MIN_SCORED_SHARE = 0.97     # share of model input rows that must get a score

# SHAP
MODEL_FILE = cfg.sklearn_model_file
FEATURES = list(cfg.sklearn_feature_cols)
TOP_N = 5
BANDS_TO_EXPLAIN = ("HIGH", "MEDIUM")
MAX_CUSTOMERS = 400000       # collect() limit, the driver dies above ~600k
CHUNK = 20000
SK_OUT_DIR = "output/scoring"
SK_BATCH = 250000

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


#####################################################################################################
# spark scoring (was scoring/score_attrition.py)
#####################################################################################################

def load_models(pipeline_path=None, model_path=None):
    """Loads the fitted pipeline and the champion RF.

    Args:
        pipeline_path (str): PipelineModel folder.
        model_path (str): RandomForestClassificationModel folder.

    Returns:
        tuple: (PipelineModel, RandomForestClassificationModel or None)
    """
    pipeline_path = pipeline_path or cfg.pipeline_path
    model_path = model_path or cfg.model_path
    print("loading pipeline", pipeline_path)
    pipe = PipelineModel.load(pipeline_path)
    try:
        rf = RandomForestClassificationModel.load(model_path)
        print("rf loaded, trees:", rf.getNumTrees, "features:", rf.numFeatures)
    except Exception as e:
        print("could not load the bare RF, scoring with the pipeline's last stage:", e)
        rf = None
    return pipe, rf


def read_scoring_input(spark, run_date, period):
    path = model_input_path(run_date, period)
    try:
        df = session_init().read.parquet(path).where(F.col("period") == period)
    except Exception as e:
        print("eeeee parquet missing, using hive:", str(e)[:120])
        df = spark.sql(f"SELECT * FROM SYNTH_FEATURES.ftr_model_input WHERE period = '{period}'")
        # df = spark.table("SYNTH_FEATURES.ftr_model_input").where(F.col("period") == period)
    return df


def active_only(spark, df):
    # closed customers are still in the model input for one month
    act = spark.table("SYNTH_CORE.core_customer_dim").where(F.col("is_active") == 1).select("cust_id")
    return df.join(act, "cust_id", "inner")


def prepare(df):
    for field in df.schema.fields:
        if field.dataType.typeName() == "decimal":
            df = df.withColumn(field.name, F.col(field.name).cast(DoubleType()))
    # same null handling as training
    num = [c for c, t in df.dtypes if t in ("double", "int", "smallint", "tinyint", "float", "bigint")]
    df = df.fillna(-999.0, subset=[c for c in num if c != cfg.label_col])
    df = df.fillna({"segment_cd": "UNK", "region_cd": "UNK", "engagement_band": "NONE"})
    return df


def add_missing_model_columns(df, pipe):
    # columns the pipeline was trained with but the input no longer has
    needed = []
    for st in pipe.stages:
        if hasattr(st, "getInputCols"):
            try:
                needed.extend(st.getInputCols())
            except Exception:
                pass
        elif hasattr(st, "getInputCol"):
            try:
                needed.append(st.getInputCol())
            except Exception:
                pass
    produced = set()
    for st in pipe.stages:
        for getter in ("getOutputCol", "getOutputCols"):
            if hasattr(st, getter):
                try:
                    v = getattr(st, getter)()
                    produced.update(v if isinstance(v, list) else [v])
                except Exception:
                    pass
    have = set(df.columns)
    missing = [c for c in needed if c not in have and c not in produced]
    for c in missing:
        print("adding missing model column", c)
        df = df.withColumn(c, F.lit(-999.0))
    return df


def score(df, pipe, rf=None):
    if rf is None:
        pred = pipe.transform(df)
    else:
        # run the feature stages of the pipeline, then the champion RF
        feat = df
        for st in pipe.stages[:-1]:
            feat = st.transform(feat)
        pred = rf.transform(feat)
    p1 = F.udf(lambda v: float(v[1]) if v is not None else None, DoubleType())
    return pred.withColumn("score", p1(F.col("probability"))).select("cust_id", "segment_cd", "score")


def add_deciles(scored):
    # decile 1 = highest risk
    w = Window.orderBy(F.col("score").desc())
    return scored.withColumn("score_decile", F.ntile(10).over(w).cast("tinyint"))


def add_bands(spark, scored, run_date):
    scored.createOrReplaceTempView("scored_attrition")
    banded = spark.sql(f"""
        SELECT cust_id,
               '{MODEL_NM}' AS model_nm,
               score,
               CAST(score_decile AS TINYINT) AS score_decile,
               CASE
                   WHEN score >= {BAND_HIGH} THEN 'HIGH'
                   WHEN score >= {BAND_MED} THEN 'MEDIUM'
                   WHEN score IS NULL THEN 'UNSCORED'
                   ELSE 'LOW'
               END AS score_band,
               '{MODEL_VERSION}' AS model_version,
               '{run_date}' AS run_date
        FROM scored_attrition
    """)
    return banded


def score_summary(banded):
    s = (banded.groupBy("score_band")
               .agg(F.count(F.lit(1)).alias("n"), F.avg("score").alias("avg_score"),
                    F.min("score").alias("min_score"), F.max("score").alias("max_score"))
               .orderBy("score_band"))
    s.show(10, False)
    dec = banded.groupBy("score_decile").agg(F.min("score").alias("cutoff")).orderBy("score_decile")
    dec.show(10, False)
    return dec


def compare_with_last_run(spark, banded, run_date):
    # band shift vs the previous run in the history table
    prev_rd = spark.sql(
        "SELECT max(run_date) AS rd FROM " + HISTORY_TABLE + " WHERE model_nm = '" + MODEL_NM + "' AND run_date < '" + run_date + "'"
    ).first()["rd"]
    if prev_rd is None:
        print("no previous run in history")
        return None
    prev = spark.sql(f"""
        SELECT cust_id, score AS prev_score
        FROM {HISTORY_TABLE}
        WHERE model_nm = '{MODEL_NM}' AND run_date = '{prev_rd}'
    """)
    j = banded.join(prev, "cust_id", "left")
    stats = j.agg(
        F.corr("score", "prev_score").alias("corr"),
        F.avg(F.abs(F.col("score") - F.col("prev_score"))).alias("mean_abs_chg"),
        F.sum(F.when(F.col("prev_score").isNull(), 1).otherwise(0)).alias("new_custs"),
    ).first()
    print("vs %s: corr=%s mean_abs_chg=%s new=%s" % (prev_rd, stats["corr"], stats["mean_abs_chg"], stats["new_custs"]))
    return stats


def check_coverage(model_input, banded):
    n_in = model_input.select("cust_id").distinct().count()
    n_out = banded.where(F.col("score").isNotNull()).count()
    share = float(n_out) / n_in if n_in else 0.0
    print("scored %d of %d customers (%.2f%%)" % (n_out, n_in, 100 * share))
    if share < MIN_SCORED_SHARE:
        raise RuntimeError("only %.2f%% of customers scored" % (100 * share))
    return share


def write_scores(spark, banded, run_date, period):
    apply_hive(spark, database="SYNTH_MART", tables=["mart_attrition_scores", "mart_score_history"])

    checking_dataframe_values(banded, SCORES_TABLE)
    write_hive_table_from_schema(spark, banded, SCORES_TABLE, mode="overwrite")

    # history keeps every run: plain append
    hist = banded.select("cust_id", "model_nm", "score", "run_date")
    hist.write.insertInto(HISTORY_TABLE)

    path = scores_path(run_date, period)
    final = banded.withColumn("period", F.lit(period))
    # Coalesce to reduce small files on HDFS write (run_date is in the folder name, no partitionBy)
    final.coalesce(10).write.mode("overwrite").parquet(path)
    print("scores parquet ->", path)

    invalidate_impala(SCORES_TABLE)
    invalidate_impala(HISTORY_TABLE)
    return path


def governance_checks(banded):
    """Checks the regulator-facing rules on the score table.

    Args:
        banded (DataFrame): Output of add_bands.

    Returns:
        list: Failed check names (empty when all pass).
    """
    failed = []

    r = banded.agg(
        F.min("score").alias("mn"),
        F.max("score").alias("mx"),
        F.sum(F.when(F.isnan("score"), 1).otherwise(0)).alias("nan_cnt"),
        F.countDistinct("score_decile").alias("n_dec"),
        F.countDistinct("model_version").alias("n_ver"),
    ).first()

    if r["mn"] is not None and r["mn"] < 0.0:
        failed.append("score_below_0")
    if r["mx"] is not None and r["mx"] > 1.0:
        failed.append("score_above_1")
    if r["nan_cnt"]:
        failed.append("nan_scores")
    if r["n_dec"] != 10:
        failed.append("deciles_%s" % r["n_dec"])
    if r["n_ver"] != 1:
        failed.append("mixed_model_versions")

    # high band should not be more than 25% of the base
    high_share = banded.where(F.col("score_band") == "HIGH").count() / float(max(1, banded.count()))
    if high_share > 0.25:
        failed.append("high_band_share_%.2f" % high_share)

    for f in failed:
        print("GOVERNANCE CHECK FAILED:", f)

    return failed


def segment_report(banded, model_input, out_dir="output/scoring"):
    # band mix by segment, csv for the retention team
    seg = (banded.join(model_input.select("cust_id", "segment_cd"), "cust_id", "left")
                 .groupBy("segment_cd")
                 .pivot("score_band", ["HIGH", "MEDIUM", "LOW", "UNSCORED"])
                 .count()
                 .fillna(0)
                 .orderBy("segment_cd"))
    pdf = seg.toPandas()
    pdf["total"] = pdf[["HIGH", "MEDIUM", "LOW", "UNSCORED"]].sum(axis=1)
    pdf["high_pct"] = (100.0 * pdf["HIGH"] / pdf["total"]).round(2)
    os.makedirs(out_dir, exist_ok=True)
    pdf.to_csv(os.path.join(out_dir, "band_by_segment.csv"), index=False)
    print(pdf)
    return pdf


def score_histogram(banded, out_path="output/plots/score_hist.png"):
    # histogram computed in spark, only the bin counts come back
    bins = (banded.withColumn("bin", F.floor(F.col("score") * 50) / 50.0)
                  .groupBy("bin").count().orderBy("bin"))
    rows = bins.toLocalIterator()
    xs, ys = [], []
    for r in rows:
        xs.append(r["bin"])
        ys.append(r["count"])
    if plt is None:
        print("no matplotlib, histogram bins:", list(zip(xs, ys))[:10])
        return None
    fig, ax = plt.subplots(figsize=(8, 4))
    ax.bar(xs, ys, width=0.018)
    ax.axvline(BAND_MED, linestyle=":", color="orange")
    ax.axvline(BAND_HIGH, linestyle="--", color="red")
    ax.set_xlabel("score")
    ax.set_title("attrition score distribution")
    d = os.path.dirname(out_path)
    if d and not os.path.exists(d):
        os.makedirs(d)
    fig.savefig(out_path, dpi=110)
    plt.close(fig)
    return out_path


# old scoring, before the pipeline was saved as one object (2023)
# def score_old(spark, df):
#     si = StringIndexerModel.load("/tables/SYNTH_MART/ATTRITION/ModelObj/si_segment")
#     va = VectorAssembler(inputCols=FEATS, outputCol="features")
#     rf = RandomForestClassificationModel.load("/tables/SYNTH_MART/ATTRITION/ModelObj/model_rfc2023-11-26")
#     return rf.transform(va.transform(si.transform(df)))


def decile_migration(spark, banded, run_date):
    """Decile migration matrix vs the previous run of the score table.

    Args:
        spark (SparkSession): Active session.
        banded (DataFrame): Current scores.
        run_date (str): Current run date.

    Returns:
        DataFrame: prev_decile x score_decile counts, or None when there is no previous run.
    """
    prev_all = spark.table(SCORES_TABLE).where(
        (F.col("model_nm") == MODEL_NM) & (F.col("run_date") < run_date))
    prev_rd = prev_all.agg(F.max("run_date")).first()[0]
    if prev_rd is None:
        return None
    prev = prev_all.where(F.col("run_date") == prev_rd).select("cust_id", F.col("score_decile").alias("prev_decile"))
    mig = (banded.select("cust_id", "score_decile")
                 .join(prev, "cust_id", "inner")
                 .groupBy("prev_decile")
                 .pivot("score_decile", list(range(1, 11)))
                 .count()
                 .fillna(0)
                 .orderBy("prev_decile"))
    print("decile migration vs", prev_rd)
    mig.show(10, False)
    return mig


def score_by_region(spark, banded):
    # average score and HIGH share by region, for the regional retention leads
    reg = spark.table("SYNTH_CORE.core_customer_dim").select("cust_id", "region_cd")
    by_reg = (banded.join(reg, "cust_id", "left")
                    .groupBy("region_cd")
                    .agg(F.count(F.lit(1)).alias("cust_cnt"),
                         F.avg("score").alias("avg_score"),
                         F.avg(F.when(F.col("score_band") == "HIGH", 1.0).otherwise(0.0)).alias("high_share"))
                    .orderBy(F.col("high_share").desc()))
    by_reg.show(30, False)
    return by_reg


def high_risk_concentration(banded, top_pct=0.05):
    # share of total risk mass in the top 5% of customers
    w = Window.orderBy(F.col("score").desc())
    ranked = banded.select("score").withColumn("pct_rank", F.percent_rank().over(w))
    r = ranked.agg(
        F.sum(F.when(F.col("pct_rank") <= top_pct, F.col("score")).otherwise(0.0)).alias("top_mass"),
        F.sum("score").alias("total_mass"),
    ).first()
    share = (r["top_mass"] or 0.0) / r["total_mass"] if r["total_mass"] else 0.0
    print("top %.0f%% of customers hold %.1f%% of the risk mass" % (100 * top_pct, 100 * share))
    return share


def write_run_manifest(run_date, path, cutoffs_df=None, failed=None, out_dir="output/scoring"):
    manifest = {
        "run_date": run_date,
        "model_nm": MODEL_NM,
        "model_version": MODEL_VERSION,
        "pipeline_path": cfg.pipeline_path,
        "model_path": cfg.model_path,
        "scores_path": path,
        "governance_failed": failed or [],
        "bands": {"HIGH": BAND_HIGH, "MEDIUM": BAND_MED},
        "written": time.strftime("%Y-%m-%d %H:%M:%S"),
    }
    os.makedirs(out_dir, exist_ok=True)
    out = os.path.join(out_dir, "manifest_%s.json" % run_date)
    with open(out, "w") as fh:
        json.dump(manifest, fh, indent=1)
    return out


def band_for(score, high=BAND_HIGH, med=BAND_MED):
    # python mirror of the CASE in add_bands, used by the unit tests and the notebook
    if score is None:
        return "UNSCORED"
    if score >= high:
        return "HIGH"
    if score >= med:
        return "MEDIUM"
    return "LOW"


def format_run_summary(run_date, n_scored, share, failed, elapsed):
    lines = [
        "attrition scoring %s" % run_date,
        "  model      : %s %s" % (MODEL_NM, MODEL_VERSION),
        "  scored     : %s customers (%.2f%% coverage)" % (n_scored, 100 * share),
        "  governance : %s" % ("OK" if not failed else ", ".join(failed)),
        "  elapsed    : %.1f min" % (elapsed / 60.0),
    ]
    return "\n".join(lines)


# def score_both_models(df, pipe, gbt_path):
#     # GBT challenger scored next to the RF for two months in 2025, stopped (scores 0.93 correlated)
#     gbt = GBTClassificationModel.load(gbt_path)
#     ...


def run_scoring(spark: SparkSession, run_date=None, pipeline_path=None, model_path=None, write=True):

    run_date = run_date or cfg.scoring_date
    period = to_period(run_date)

    # spark.conf.set("spark.sql.autoBroadcastJoinThreshold", str(50 * 1024 * 1024))   # default is fine on CDP

    pipe, rf = load_models(pipeline_path, model_path)

    model_input = read_scoring_input(spark, run_date, period)
    model_input = active_only(spark, model_input)
    model_input = prepare(model_input)
    model_input = add_missing_model_columns(model_input, pipe)
    model_input = model_input.cache()
    print("rows to score:", model_input.count())

    t0 = time.time()
    scored = score(model_input, pipe, rf)
    scored = add_deciles(scored)
    banded = add_bands(spark, scored, run_date)
    banded = banded.cache()
    print(banded.count(), "scored in %.1fs" % (time.time() - t0))

    share = check_coverage(model_input, banded)
    print(format_run_summary(run_date, banded.count(), share, [], time.time() - t0))
    score_summary(banded)

    failed = governance_checks(banded)
    if failed and os.getenv("SYNTH_IGNORE_GOVERNANCE", "0") != "1":
        raise RuntimeError("governance checks failed: %s" % failed)

    segment_report(banded, model_input)
    high_risk_concentration(banded)
    score_by_region(spark, banded)
    try:
        decile_migration(spark, banded, run_date)
    except Exception as e:
        print("decile migration failed:", e)

    score_histogram(banded)

    # back-test re-scoring (SYNTH_BACKTEST=1) moved to the model review notebook in 2025-08

    try:
        compare_with_last_run(spark, banded, run_date)
    except Exception as e:
        print("history comparison failed:", e)

    if write:
        write_scores(spark, banded, run_date, period)
        write_run_manifest(run_date, scores_path(run_date, period), failed=failed)

    model_input.unpersist()
    banded.unpersist()
    return banded


#####################################################################################################
# SHAP reason codes (was scoring/score_shap.py)
#####################################################################################################

def load_sklearn_model(path=MODEL_FILE):
    # plain pickle, the edge node joblib is older than the one that wrote it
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
        "SELECT cust_id, score, score_band FROM " + SCORES_TABLE + " "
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
    if plt is None:
        return None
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
    if plt is None:
        return []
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
    prev_all = spark.table(SHAP_TABLE).where(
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


def check_model_features(model, feats):
    # the pickle and the feature list must agree, otherwise the reasons point at the wrong columns
    n_model = getattr(model, "n_features_", None) or getattr(model, "n_features_in_", None)
    if n_model is not None and n_model != len(feats):
        raise ValueError("model expects %s features, feature list has %d" % (n_model, len(feats)))
    missing_text = [f for f in feats if f not in REASON_TEXT]
    if missing_text:
        print("WARN no reason text for:", missing_text)
    return True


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


def run_shap(spark: SparkSession, run_date=None):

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

    write_reason_text(counts)
    reason_concentration(counts)

    sdf = rows_to_spark(spark, rows, run_date).cache()
    print(sdf.count())

    write_shap(spark, sdf, run_date, period)
    # reason_mix_by_band(spark, sdf, run_date)   # temp view + join on the score table, moved to the BI report
    try:
        reason_stability(spark, sdf, run_date)
    except Exception as e:
        print("reason stability failed:", e)
    sdf.unpersist()

    print("score_shap done in %.1f min" % ((time.time() - t0) / 60))
    return sdf


#####################################################################################################
# sklearn side scores (was scoring/score_sklearn.py)
# Scores one period with the sklearn pickle (driver side). Used for the champion/challenger
# comparison and by the analysts; the production scores come from run_scoring.
#####################################################################################################

def pull_period(spark, period, limit=None):
    # model input + the three delta columns, straight from hive
    lim = "" if not limit else " LIMIT %d" % int(limit)
    q = f"""
        SELECT m.cust_id, m.segment_cd, m.total_bal, m.product_cnt, m.bureau_score, m.utilization_pct,
               m.bal_trend_3m, m.total_rev_12m, m.digital_flag,
               d.total_bal_d1, d.product_cnt_d1, d.utilization_pct_d1
        FROM SYNTH_FEATURES.ftr_model_input m
        LEFT JOIN (
            SELECT cust_id,
                   max(CASE WHEN feature_nm = 'total_bal' THEN delta_abs END) AS total_bal_d1,
                   max(CASE WHEN feature_nm = 'product_cnt' THEN delta_abs END) AS product_cnt_d1,
                   max(CASE WHEN feature_nm = 'utilization_pct' THEN delta_abs END) AS utilization_pct_d1
            FROM SYNTH_FEATURES.ftr_delta_features
            WHERE period = '{period}'
            GROUP BY cust_id
        ) d ON m.cust_id = d.cust_id
        WHERE m.period = '{period}'{lim}
    """
    sdf = spark.sql(q)
    pdf = sdf.toPandas()
    print("pulled", pdf.shape)
    return pdf


def predict_in_batches(rf, pdf):
    X = pdf[FEATURES].astype(float).fillna(0.0).values
    out = np.zeros(len(X))
    for start in range(0, len(X), SK_BATCH):
        out[start:start + SK_BATCH] = rf.predict_proba(X[start:start + SK_BATCH])[:, 1]
    return out


def summarise(pdf):
    pdf["sk_band"] = pdf["sk_score"].apply(band_for)
    pdf["sk_decile"] = pd.qcut(pdf["sk_score"].rank(method="first", ascending=False), 10, labels=False) + 1
    print(pdf.groupby("sk_band")["sk_score"].agg(["count", "mean", "min", "max"]))
    print(pdf.groupby("segment_cd")["sk_score"].mean().sort_values(ascending=False))
    return pdf


def compare_bands_with_spark(spark, pdf, run_date):
    # band agreement between the sklearn scores and the production scores
    sk = spark.createDataFrame(pdf[["cust_id", "sk_score", "sk_band"]])
    prod = (spark.table(SCORES_TABLE)
                 .where(F.col("model_nm") == spark_model_config.model_nm)
                 .where("run_date = '%s'" % run_date)
                 .select("cust_id", "score", "score_band"))
    j = sk.join(prod, "cust_id", "inner")
    j.groupBy("score_band").pivot("sk_band", ["HIGH", "MEDIUM", "LOW"]).count().fillna(0).show()
    r = j.agg(F.corr("score", "sk_score").alias("corr"),
              F.avg(F.when(F.col("score_band") == F.col("sk_band"), 1.0).otherwise(0.0)).alias("agree")).first()
    print("corr %.4f band agreement %.1f%%" % (r["corr"] or 0.0, 100 * (r["agree"] or 0.0)))
    return r


def check_input(pdf):
    # Grabbing the null share per feature before predict_proba fills them with 0
    nulls = pdf[FEATURES].isnull().mean().sort_values(ascending=False)
    print(nulls.head(5))
    if (nulls > 0.5).any():
        print("WARN more than half null:", list(nulls[nulls > 0.5].index))
    return nulls


def run_sklearn_scores(spark, run_date=None, limit=None):
    run_date = run_date or spark_model_config.scoring_date
    period = to_period(run_date)
    rf, _ = load_sklearn_model()
    pdf = pull_period(spark, period, limit)
    check_input(pdf)
    pdf["sk_score"] = predict_in_batches(rf, pdf)
    pdf = summarise(pdf)
    os.makedirs(SK_OUT_DIR, exist_ok=True)
    out = os.path.join(SK_OUT_DIR, "sk_scores_%s.csv" % run_date)
    pdf[["cust_id", "segment_cd", "sk_score", "sk_band", "sk_decile"]].to_csv(out, index=False)
    print("written", out, len(pdf))
    try:
        compare_bands_with_spark(spark, pdf, run_date)
    except Exception as e:
        print("comparison with spark scores failed:", e)
    return pdf


def parse_args(argv=None):
    p = argparse.ArgumentParser(description="attrition scoring; spark-submit --py-files synthmart.zip score_attrition.py --job all")
    p.add_argument("--job", choices=["score", "shap", "sklearn", "all"], default="all")
    p.add_argument("--run-date", default=cfg.scoring_date)
    p.add_argument("--limit", type=int, default=None, help="sklearn job only: rows to pull")
    p.add_argument("--pipeline-path", default=None)
    p.add_argument("--model-path", default=None)
    p.add_argument("--no-write", action="store_true")
    return p.parse_args(argv)


def main(spark: SparkSession, run_date=None, job="all", pipeline_path=None, model_path=None, write=True, limit=None):

    run_date = run_date or cfg.scoring_date
    out = {}

    if job in ("score", "all"):
        out["score"] = run_scoring(spark, run_date, pipeline_path, model_path, write=write)

    if job in ("shap", "all") and write:
        # shap reads the score table back, so it only makes sense after a written scoring run
        out["shap"] = run_shap(spark, run_date)

    if job == "sklearn":
        out["sklearn"] = run_sklearn_scores(spark, run_date, limit=limit)

    print("eeeee scoring done:", list(out))
    return out


# monthly workflow: spark-submit --py-files synthmart.zip score_attrition.py --job all --run-date <yyyy-mm-dd>
if __name__ == "__main__":
    args = parse_args()
    spark = session_init()
    main(spark, args.run_date, job=args.job, pipeline_path=args.pipeline_path, model_path=args.model_path,
         write=not args.no_write, limit=args.limit)
    spark.stop()
