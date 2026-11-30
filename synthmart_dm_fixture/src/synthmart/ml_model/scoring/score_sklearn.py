# Scores one period with the sklearn pickle (driver side). Used for the champion/challenger
# comparison and by the analysts; the production scores come from score_attrition.
import os
import sys
import pickle

import numpy as np
import pandas as pd
import pyspark.sql.functions as F

from synthmart.ml_model.config import *
from synthmart.ml_model.Utils.session_init import session_init
from synthmart.ml_model.Utils.dates import to_period

# Creating variables
MODEL_FILE = "models/attrition_rf_v3.pkl"
OUT_DIR = "output/scoring"
FEATS = spark_model_config.sklearn_feature_cols
BATCH = 250000


def load_model(path=MODEL_FILE):
    with open(path, "rb") as fh:
        rf = pickle.load(fh)
    print("model:", rf)
    return rf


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
    X = pdf[FEATS].astype(float).fillna(0.0).values
    out = np.zeros(len(X))
    for start in range(0, len(X), BATCH):
        out[start:start + BATCH] = rf.predict_proba(X[start:start + BATCH])[:, 1]
    return out


def band(p):
    if p >= SCORE_BAND_HIGH:
        return "HIGH"
    if p >= SCORE_BAND_MED:
        return "MEDIUM"
    return "LOW"


def summarise(pdf):
    pdf["sk_band"] = pdf["sk_score"].apply(band)
    pdf["sk_decile"] = pd.qcut(pdf["sk_score"].rank(method="first", ascending=False), 10, labels=False) + 1
    print(pdf.groupby("sk_band")["sk_score"].agg(["count", "mean", "min", "max"]))
    print(pdf.groupby("segment_cd")["sk_score"].mean().sort_values(ascending=False))
    return pdf


def compare_bands_with_spark(spark, pdf, run_date):
    # band agreement between the sklearn scores and the production scores
    sk = spark.createDataFrame(pdf[["cust_id", "sk_score", "sk_band"]])
    prod = (spark.table("SYNTH_MART.mart_attrition_scores")
                 .where(F.col("model_nm") == spark_model_config.model_nm)
                 .where("run_date = '%s'" % run_date)
                 .select("cust_id", "score", "score_band"))
    j = sk.join(prod, "cust_id", "inner")
    j.groupBy("score_band").pivot("sk_band", ["HIGH", "MEDIUM", "LOW"]).count().fillna(0).show()
    r = j.agg(F.corr("score", "sk_score").alias("corr"),
              F.avg(F.when(F.col("score_band") == F.col("sk_band"), 1.0).otherwise(0.0)).alias("agree")).first()
    print("corr %.4f band agreement %.1f%%" % (r["corr"] or 0.0, 100 * (r["agree"] or 0.0)))
    return r


def psi_vs_spark(pdf_scores, spark_scores, bins=10):
    # quick PSI between the two score distributions (both pandas series)
    edges = np.quantile(spark_scores, np.linspace(0, 1, bins + 1))
    edges[0], edges[-1] = -np.inf, np.inf
    e = np.histogram(spark_scores, edges)[0] / float(len(spark_scores))
    a = np.histogram(pdf_scores, edges)[0] / float(len(pdf_scores))
    e = np.clip(e, 1e-4, None)
    a = np.clip(a, 1e-4, None)
    return float(np.sum((a - e) * np.log(a / e)))


def check_input(pdf):
    # Grabbing the null share per feature before predict_proba fills them with 0
    nulls = pdf[FEATS].isnull().mean().sort_values(ascending=False)
    print(nulls.head(5))
    if (nulls > 0.5).any():
        print("WARN more than half null:", list(nulls[nulls > 0.5].index))
    return nulls


def main(spark, run_date=None, limit=None):
    run_date = run_date or spark_model_config.scoring_date
    period = to_period(run_date)
    rf = load_model()
    pdf = pull_period(spark, period, limit)
    check_input(pdf)
    pdf["sk_score"] = predict_in_batches(rf, pdf)
    pdf = summarise(pdf)
    os.makedirs(OUT_DIR, exist_ok=True)
    out = os.path.join(OUT_DIR, "sk_scores_%s.csv" % run_date)
    pdf[["cust_id", "segment_cd", "sk_score", "sk_band", "sk_decile"]].to_csv(out, index=False)
    print("written", out, len(pdf))
    try:
        compare_bands_with_spark(spark, pdf, run_date)
    except Exception as e:
        print("comparison with spark scores failed:", e)
    return pdf


if __name__ == "__main__":
    spark = session_init()
    main(spark, limit=int(sys.argv[1]) if len(sys.argv) > 1 else None)
    spark.stop()
