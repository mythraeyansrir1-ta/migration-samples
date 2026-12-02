"""Population (PSI) and characteristic (CSI) stability for the attrition model.

PSI compares the score distribution of the current run with the baseline (last training date).
CSI does the same per feature, with bins fixed on the baseline. Output: SYNTH_AUDIT.aud_psi_csi.
"""
import os
import sys
import math

import numpy as np

from pyspark.sql import SparkSession
import pyspark.sql.functions as F

from synthmart.ml_model import config
from synthmart.ml_model.config import spark_model_config
from synthmart.ml_model.Utils.session_init import session_init
from synthmart.ml_model.Utils.dates import to_period
from synthmart.ml_model.Utils.metrics import psi as psi_from_pct
from synthmart.ml_model.Utils.plotting import save_psi_bars
from lakeio.io import write_hive_table_from_schema

# Creating variables
cfg = spark_model_config
PSI_TABLE = "SYNTH_AUDIT.aud_psi_csi"
N_BINS = cfg.psi_bins
UDF_JAR = "hdfs://synthns/user/hive/udfs/synth-stats-udf-1.4.jar"
EPS = 1e-4


def register_udfs(spark):
    # psi_term(actual_pct, expected_pct) from the platform UDF jar; python fallback below if it fails
    try:
        spark.sql("CREATE TEMPORARY FUNCTION psi_term AS 'com.synthcorp.hive.udf.PsiTerm' USING JAR '" + UDF_JAR + "'")
        return True
    except Exception as e:
        print("UDF registration failed, using python PSI:", str(e)[:100])
        return False


def model_input_path(run_date):
    p = to_period(run_date)
    return "/tables/" + str(cfg.data_mart_name) + "/MODEL_INPUT/FD_MODEL_INPUT_" + str(run_date) + "/" + str(p) + ".parquet"


def baseline_edges(base_df, col_nm, n_bins=N_BINS):
    qs = [i / float(n_bins) for i in range(1, n_bins)]
    edges = base_df.approxQuantile(col_nm, qs, 0.001)
    edges = sorted(set([e for e in edges if e is not None]))
    return [-float("inf")] + edges + [float("inf")]


def bin_shares(df, col_nm, edges):
    # bin index from the edges (same as Bucketizer, nulls go to the last bin)
    bin_col = F.lit(len(edges) - 2)
    for i in reversed(range(len(edges) - 2)):
        bin_col = F.when(F.col(col_nm) < edges[i + 1], F.lit(i)).otherwise(bin_col)
    counts = df.select(F.col(col_nm).cast("double").alias(col_nm)).withColumn("bin", bin_col).groupBy("bin").count()
    rows = {int(r["bin"]): r["count"] for r in counts.collect()}
    total = float(sum(rows.values())) or 1.0
    return [rows.get(i, 0) / total for i in range(len(edges) - 1)]


def score_psi(spark, base_rd, curr_rd):
    q = f"""
        SELECT run_date, score
        FROM SYNTH_MART.mart_score_history
        WHERE model_nm = '{cfg.model_nm}' AND run_date IN ('{base_rd}', '{curr_rd}')
    """
    s = spark.sql(q).cache()
    base = s.where(F.col("run_date") == base_rd)
    curr = s.where(F.col("run_date") == curr_rd)
    edges = baseline_edges(base, "score")
    e = bin_shares(base, "score", edges)
    a = bin_shares(curr, "score", edges)
    val = psi_from_pct(e, a, EPS)
    s.unpersist()
    print("score PSI %s vs %s = %.4f" % (curr_rd, base_rd, val))
    return val, len(edges) - 1


def csi_by_feature(spark, base_rd, curr_rd, features):
    base = session_init().read.parquet(model_input_path(base_rd))
    curr = session_init().read.parquet(model_input_path(curr_rd))
    out = []
    for f in features:
        try:
            edges = baseline_edges(base, f)
        except Exception as e:
            print("skip", f, e)
            continue
        e_pct = bin_shares(base, f, edges)
        a_pct = bin_shares(curr, f, edges)
        csi = psi_from_pct(e_pct, a_pct, EPS)
        out.append((f, csi, len(edges) - 1))
        print("CSI %-20s %.4f" % (f, csi))
    return out


def psi_in_sql(spark, base_rd, curr_rd):
    # same score PSI with the UDF, used to cross check the python value
    return spark.sql(f"""
        WITH b AS (
            SELECT floor(score * 10) AS bin, count(*) AS n
            FROM SYNTH_MART.mart_score_history
            WHERE model_nm = '{cfg.model_nm}' AND run_date = '{base_rd}'
            GROUP BY floor(score * 10)
        ), c AS (
            SELECT floor(score * 10) AS bin, count(*) AS n
            FROM SYNTH_MART.mart_score_history
            WHERE model_nm = '{cfg.model_nm}' AND run_date = '{curr_rd}'
            GROUP BY floor(score * 10)
        )
        SELECT sum(psi_term(c.n / sum(c.n) OVER (), b.n / sum(b.n) OVER ())) AS psi
        FROM b JOIN c ON b.bin = c.bin
    """).first()["psi"]


def contribution_table(name, edges, e_pct, a_pct):
    """Per-bin PSI contributions, to see which part of the distribution moved.

    Args:
        name (str): Feature or 'score'.
        edges (list): Bin edges.
        e_pct (list): Baseline shares.
        a_pct (list): Current shares.

    Returns:
        list: (name, bin, lower, upper, expected, actual, contribution) tuples.
    """
    rows = []
    for i in range(len(e_pct)):
        e = max(e_pct[i], EPS)
        a = max(a_pct[i], EPS)
        rows.append((name, i, edges[i], edges[i + 1], e_pct[i], a_pct[i], (a - e) * np.log(a / e)))
    rows.sort(key=lambda r: -abs(r[6]))
    for r in rows[:3]:
        print("  %s bin %d [%.3f, %.3f) expected %.3f actual %.3f contrib %.4f" % r)
    return rows


def psi_history(spark, n=6):
    # last n periods of score PSI from the audit table, for the trend line in the pack
    hist = (spark.table(PSI_TABLE)
                 .where((F.col("model_nm") == cfg.model_nm) & (F.col("feature_nm") == "__score__"))
                 .select("period", "psi_val")
                 .orderBy(F.col("period").desc())
                 .limit(n))
    hist.show(n, False)
    return hist


def kolmogorov_check(base_vals, curr_vals):
    # two sample KS from scipy on small samples, a second opinion on the PSI
    try:
        from scipy.stats import ks_2samp
    except ImportError:
        return None
    stat, pval = ks_2samp(base_vals, curr_vals)
    print("KS 2-sample stat=%.4f p=%.4g" % (stat, pval))
    return stat, pval


# CSI used to be computed with fixed equal-width bins (0-1 scaled), dropped in 2024 because the
# balance features are so skewed that 9 of 10 bins were empty
# def equal_width_edges(lo, hi, n=N_BINS):
#     step = (hi - lo) / float(n)
#     return [-float("inf")] + [lo + i * step for i in range(1, n)] + [float("inf")]


def stability_summary(score_val, csi_rows):
    # one line for the run log / email
    worst = sorted(csi_rows, key=lambda r: -r[1])[:3]
    txt = "score PSI %.3f (%s); worst CSI: %s" % (
        score_val, status(score_val), ", ".join("%s=%.3f" % (f, v) for f, v, _ in worst) or "none")
    print(txt)
    return txt


def edges_to_labels(edges, fmt="%.2f"):
    # human readable bin labels for the contribution table / plots
    labels = []
    for lo, hi in zip(edges[:-1], edges[1:]):
        lo_s = "-inf" if lo == -float("inf") else fmt % lo
        hi_s = "inf" if hi == float("inf") else fmt % hi
        labels.append("[%s, %s)" % (lo_s, hi_s))
    return labels


def status(v):
    if v is None or (isinstance(v, float) and math.isnan(v)):
        return "NA"
    if v >= config.PSI_ALERT:
        return "ALERT"
    if v >= config.PSI_WARN:
        return "WARN"
    return "OK"


def main(spark: SparkSession, run_date=None, base_run_date=None):

    run_date = run_date or config.run_date
    base_run_date = base_run_date or cfg.training_dates[-1]
    period = to_period(run_date)

    has_udf = register_udfs(spark)

    score_val, score_bins = score_psi(spark, base_run_date, run_date)

    if has_udf:
        try:
            print("PSI via UDF:", psi_in_sql(spark, base_run_date, run_date))
        except Exception as e:
            print("UDF PSI failed", e)

    csi_rows = csi_by_feature(spark, base_run_date, run_date, cfg.monitored_features)

    rows = [(cfg.model_nm, "__score__", float(score_val), None, score_bins, period)]
    for f, csi, nb in csi_rows:
        rows.append((cfg.model_nm, f, None, float(csi), nb, period))

    out = spark.createDataFrame(rows, "model_nm string, feature_nm string, psi_val double, csi_val double, bin_cnt int, period string")
    out = out.withColumn("bin_cnt", F.col("bin_cnt").cast("tinyint"))
    out.show(50, False)

    write_hive_table_from_schema(spark, out, PSI_TABLE, mode="overwrite")
    try:
        psi_history(spark)
    except Exception as e:
        print("psi history failed:", e)

    names = ["score"] + [r[0] for r in csi_rows]
    vals = [score_val] + [r[1] for r in csi_rows]
    save_psi_bars(names, vals, os.path.join(cfg.plot_dir, "psi_csi_%s.png" % run_date), config.PSI_WARN, config.PSI_ALERT)

    for n, v in zip(names, vals):
        print("%-20s %.4f %s" % (n, v, status(v)))
    stability_summary(score_val, csi_rows)

    return out


if __name__ == "__main__":
    spark = session_init()
    main(spark, *(sys.argv[1:3]))
    spark.stop()
