# Attrition model monitoring - one module, three jobs (--job):
#   performance : scores from 3 months ago vs the attrition that actually happened -> SYNTH_AUDIT.aud_model_metrics
#                 + /tables/SYNTH_MART/MONITOR/FD_MONITOR_<run_date>/<period>.parquet
#   stability   : score PSI and feature CSI vs the last training month -> SYNTH_AUDIT.aud_psi_csi
#   drift       : per feature profiles of the model input -> SYNTH_AUDIT.aud_drift_profiles, compared with the baseline
# whylogs is used for the drift profiles when it is installed (edge node image >= 2025.03); otherwise the stats
# are computed with mapPartitions and merged by ProfileCollector (plain python, NOT a Spark object).
# 2025-08: monitoring/monthly_monitoring.py, monitoring/stability.py and drift/*.py merged into this module.
import os
import sys
import time
import json
import math
import argparse
from datetime import datetime

import numpy as np
import pandas as pd

from pyspark.sql import DataFrame as DF, SparkSession
import pyspark.sql.functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

from synthmart.ml_model import config
from synthmart.ml_model.config import spark_model_config
from synthmart.ml_model.ml_utils import session_init
from synthmart.ml_model.ml_utils import to_period, prior_period, last_sunday, model_input_path, monitor_path
from synthmart.ml_model.ml_utils import save_lift_chart, save_psi_bars
from synthmart.ml_model.ml_utils import psi as psi_from_pct
from synthmart.ml_model.build_model_input import build_labels
from synthmart.data_engineering.utils import get_sql_server_properties
from lakeio import write_hive_table_from_schema, invalidate_impala

try:
    import whylogs as why
except ImportError:
    why = None

# Creating variables
cfg = spark_model_config
data_mart_name = config.data_mart_name
METRICS_TABLE = "SYNTH_AUDIT.aud_model_metrics"
OUTCOME_LAG_MONTHS = 3          # scores are judged against attrition 3 months later
AUC_ALERT = 0.70
KS_ALERT = 0.25
home_path = config.home_path
environment = os.getenv("SQL_ENVIRONMENT", "dev")

# stability
PSI_TABLE = "SYNTH_AUDIT.aud_psi_csi"
N_BINS = cfg.psi_bins
UDF_JAR = "/user/hive/udfs/synth-stats-udf-1.4.jar"      # default FS is the synthns nameservice
# UDF_JAR = "/user/hive/udfs/synth-stats-udf-1.2.jar"
EPS = 1e-4

# drift profiles (was drift/drift_constants.py)
DRIFT_TABLE = "SYNTH_AUDIT.aud_drift_profiles"
MODEL_NM = "attrition_rfc"

PROFILE_VERSION = 2
# PROFILE_VERSION = 1   # v1 had no null counts

LOCAL_PROFILE_DIR = "output/drift"

# feature groups profiled separately (one json per group)
FEATURE_GROUPS = {
    "balances": ["total_bal", "bal_trend_3m"],
    "credit": ["bureau_score", "utilization_pct"],
    "relationship": ["product_cnt", "total_rev_12m", "digital_flag"],
}

# thresholds for profile_compare
MEAN_SHIFT_WARN = 0.10       # relative
MEAN_SHIFT_ALERT = 0.25
STD_RATIO_WARN = 1.30
NULL_RATE_ALERT = 0.05       # absolute increase

STAT_KEYS = ("count", "nulls", "sum", "sumsq", "min", "max")


# features never profiled (ids, flags with one level)
EXCLUDED = ("cust_id", "period", "attrition_flag")

# segments reported separately in the monitoring pack
MONITOR_SEGMENTS = ["MASS", "AFFLUENT", "PB", "SB", "CB", "WM"]


#####################################################################################################
# performance (was monitoring/monthly_monitoring.py)
#####################################################################################################

def scored_run_date(run_date):
    # the run whose outcome window has just closed
    p = prior_period(to_period(run_date), OUTCOME_LAG_MONTHS)
    return last_sunday(p)


def read_scores(spark, scored_rd):
    df = spark.sql(f"""
        SELECT h.cust_id, h.score, s.score_decile, s.score_band, s.model_version
        FROM SYNTH_MART.mart_score_history h
        LEFT JOIN SYNTH_MART.mart_attrition_scores s
          ON s.cust_id = h.cust_id AND s.run_date = h.run_date AND s.model_nm = h.model_nm
        WHERE h.run_date = '{scored_rd}' AND h.model_nm = '{cfg.model_nm}'
    """)
    return df


def campaign_outcomes(spark, scored_rd):
    # customers the retention team contacted are excluded (treatment effect); list lives in SQL Server
    if os.getenv("DRY_RUN", "1") != "0":
        print("DRY_RUN: skipping campaign outcome read from SQL Server")
        schema = StructType([StructField("cust_id", StringType()), StructField("contacted_flag", DoubleType())])
        return spark.createDataFrame([], schema)
    url, props = get_sql_server_properties(environment, home_path)
    query = "(SELECT cust_id, 1.0 AS contacted_flag FROM dbo.IQ_RetentionCampaign WHERE score_run_date = '%s') q" % scored_rd
    return (spark.read.format("jdbc")
                 .option("url", url)
                 .option("driver", props["driver"])
                 .option("dbtable", query)
                 .option("user", props["user"])
                 .option("password", props["password"])
                 .load())


def join_actuals(spark, scores, scored_rd):
    labels = build_labels(spark, scored_rd).select("cust_id", F.col("attrition_flag").alias("actual"))
    contacted = campaign_outcomes(spark, scored_rd)
    j = (scores.join(labels, "cust_id", "inner")
               .join(contacted, "cust_id", "left")
               .where(F.col("contacted_flag").isNull())
               .drop("contacted_flag"))
    return j


def auc_rank_sum(df):
    """AUC from the Mann-Whitney rank sum, computed in Spark (no driver pull).

    Args:
        df (DataFrame): Columns score, actual.

    Returns:
        float: AUC.
    """
    w = Window.orderBy("score")
    ranked = df.select("score", "actual").withColumn("rnk", F.row_number().over(w))
    r = ranked.agg(
        F.sum(F.when(F.col("actual") == 1, F.col("rnk")).otherwise(0)).alias("rank_sum"),
        F.sum(F.col("actual")).alias("n_pos"),
        F.count(F.lit(1)).alias("n"),
    ).first()
    n_pos = float(r["n_pos"] or 0)
    n_neg = float(r["n"] - n_pos)
    if n_pos == 0 or n_neg == 0:
        return None
    return (float(r["rank_sum"]) - n_pos * (n_pos + 1) / 2.0) / (n_pos * n_neg)


def ks_spark(df):
    w = Window.orderBy(F.col("score").desc()).rowsBetween(Window.unboundedPreceding, 0)
    tot = df.agg(F.sum("actual").alias("p"), F.count(F.lit(1)).alias("n")).first()
    pos, n = float(tot["p"] or 0), float(tot["n"])
    if pos == 0 or pos == n:
        return None
    k = (df.withColumn("cum_pos", F.sum("actual").over(w))
           .withColumn("cum_n", F.count(F.lit(1)).over(w))
           .withColumn("ks", F.abs(F.col("cum_pos") / pos - (F.col("cum_n") - F.col("cum_pos")) / (n - pos)))
           .agg(F.max("ks")).first()[0])
    return float(k)


def lift_by_decile(spark, df):
    df.createOrReplaceTempView("monitor_scored")
    return spark.sql("""
        WITH d AS (
            SELECT cust_id, score, actual,
                   ntile(10) OVER (ORDER BY score DESC) AS decile
            FROM monitor_scored
        ), base AS (
            SELECT avg(actual) AS base_rate FROM monitor_scored
        )
        SELECT d.decile,
               count(*) AS cust_cnt,
               sum(d.actual) AS attr_cnt,
               avg(d.actual) AS attr_rate,
               avg(d.actual) / max(b.base_rate) AS lift,
               min(d.score) AS min_score,
               max(d.score) AS max_score
        FROM d CROSS JOIN base b
        GROUP BY d.decile
        ORDER BY d.decile
    """)


def metrics_rows(metrics, model_version, run_date):
    rows = []
    for k, v in metrics.items():
        if v is None:
            continue
        rows.append((cfg.model_nm, model_version, k, float(v), run_date))
    return rows


def alerts(metrics):
    out = []
    if metrics.get("auc") is not None and metrics["auc"] < AUC_ALERT:
        out.append("AUC %.3f below %.2f" % (metrics["auc"], AUC_ALERT))
    if metrics.get("ks") is not None and metrics["ks"] < KS_ALERT:
        out.append("KS %.3f below %.2f" % (metrics["ks"], KS_ALERT))
    if metrics.get("top_decile_lift") is not None and metrics["top_decile_lift"] < 2.0:
        out.append("top decile lift %.2f below 2.0" % metrics["top_decile_lift"])
    for a in out:
        print("ALERT:", a)
    return out


def segment_metrics(spark, df):
    # AUC / base rate per customer segment (segment from the core dimension)
    seg = spark.table("SYNTH_CORE.core_customer_dim").select("cust_id", "segment_cd")
    sdf = df.join(seg, "cust_id", "left").cache()
    out = {}
    for s in MONITOR_SEGMENTS:
        part = sdf.where(F.col("segment_cd") == s)
        n = part.count()
        if n < 5000:
            print("segment %s too small (%d)" % (s, n))
            continue
        out[s] = {"n": n, "auc": auc_rank_sum(part), "base_rate": part.agg(F.avg("actual")).first()[0]}
        print("segment %-9s n=%-8d auc=%s" % (s, n, out[s]["auc"]))
    sdf.unpersist()
    return out


def write_monitor_report(metrics, alert_list, seg, run_date, out_dir="output/monitoring"):
    if not os.path.exists(out_dir):
        os.makedirs(out_dir)
    path = os.path.join(out_dir, "monitoring_%s.json" % run_date)
    with open(path, "w") as fh:
        json.dump({"run_date": run_date, "metrics": metrics, "alerts": alert_list, "segments": seg,
                   "created": datetime.now().isoformat()}, fh, indent=1, default=str)
    print("monitoring report ->", path)
    return path


# old version computed AUC with the mllib BinaryClassificationMetrics on an RDD of (score, label)
# metrics = BinaryClassificationMetrics(df.select("score", "actual").rdd.map(lambda r: (r[0], float(r[1]))))
# print(metrics.areaUnderROC)
# -> removed with the move off the RDD API


# ---- notes from the 2025-04 model review -------------------------------------------------------
# * the outcome window is 3 months, so a run on 2025-07-27 judges the 2025-04-27 scores
# * contacted customers are removed because the retention call changes the outcome; the list comes
#   from the campaign table in SQL Server (empty in DRY_RUN, so dev numbers include them)
# * AUC is computed with the rank-sum formula on the cluster; the old driver-side sklearn version
#   gave the same value to 4 decimals but needed 30g of driver memory
# * lift by decile uses ntile over the whole population (ties broken arbitrarily)


def run_performance(spark: SparkSession, run_date=None):

    run_date = run_date or config.run_date
    period = to_period(run_date)
    scored_rd = scored_run_date(run_date)

    # spark.conf.set("spark.sql.shuffle.partitions", "200")
    print("monitoring run", run_date, "judging scores from", scored_rd)

    scores = read_scores(spark, scored_rd)
    df = join_actuals(spark, scores, scored_rd).cache()
    n = df.count()
    print("customers with outcome:", n)
    if n == 0:
        print("eeeee nothing to monitor")
        return None

    versions = df.agg(F.collect_set("model_version").alias("v")).first()["v"]
    model_version = versions[0] if len(versions) == 1 else ",".join(sorted([str(v) for v in versions]))

    metrics = {}
    metrics["auc"] = auc_rank_sum(df)
    metrics["gini"] = None if metrics["auc"] is None else 2 * metrics["auc"] - 1
    metrics["ks"] = ks_spark(df)
    metrics["base_rate"] = df.agg(F.avg("actual")).first()[0]
    metrics["n_customers"] = float(n)
    # share of actual attriters that were in the top 3 deciles at scoring time
    cap = df.agg(F.sum(F.when((F.col("score_decile") <= 3) & (F.col("actual") == 1), 1).otherwise(0)).alias("hit"),
                 F.sum(F.col("actual")).alias("pos")).first()
    metrics["capture_top3"] = float(cap["hit"] or 0) / cap["pos"] if cap["pos"] else None
    metrics["precision_high"] = df.where(F.col("score_band") == "HIGH").agg(F.avg("actual")).first()[0]

    lift = lift_by_decile(spark, df)
    lift_pdf = lift.toPandas()
    print(lift_pdf)
    metrics["top_decile_lift"] = float(lift_pdf.loc[lift_pdf["decile"] == 1, "lift"].iloc[0]) if len(lift_pdf) else None
    for _, r in lift_pdf.iterrows():
        metrics["lift_d%02d" % int(r["decile"])] = float(r["lift"])
    save_lift_chart(lift_pdf, os.path.join(cfg.plot_dir, "monitor_lift_%s.png" % run_date), "Lift - scores of " + scored_rd)

    seg = segment_metrics(spark, df)
    for s, m in seg.items():
        if m.get("auc") is not None:
            metrics["auc_" + s.lower()] = m["auc"]

    print(json.dumps(metrics, indent=1, default=str))
    alerts(metrics)
    write_monitor_report(metrics, alerts(metrics), seg, run_date)
    # write_email_body(alert_email_body(...))   # the Oozie email action builds the body from the json now

    rows = metrics_rows(metrics, model_version, run_date)
    schema = StructType([
        StructField("model_nm", StringType()),
        StructField("model_version", StringType()),
        StructField("metric_nm", StringType()),
        StructField("metric_val", DoubleType()),
        StructField("run_date", StringType()),
    ])
    out = spark.createDataFrame(rows, schema)

    write_hive_table_from_schema(spark, out, METRICS_TABLE, mode="overwrite")
    invalidate_impala(METRICS_TABLE)

    final = out.withColumn("period", F.lit(period))
    # Coalesce to reduce small files on HDFS write
    final.coalesce(10).write.mode("overwrite").partitionBy("run_date").parquet(monitor_path(run_date, period))

    df.unpersist()
    return metrics


#####################################################################################################
# stability (was monitoring/stability.py)
# PSI compares the score distribution of the current run with the baseline (last training date).
# CSI does the same per feature, with bins fixed on the baseline.
#####################################################################################################

def register_udfs(spark):
    # psi_term(actual_pct, expected_pct) from the platform UDF jar; python fallback below if it fails
    try:
        spark.sql("CREATE TEMPORARY FUNCTION psi_term AS 'com.synthcorp.hive.udf.PsiTerm' USING JAR '" + UDF_JAR + "'")
        return True
    except Exception as e:
        print("UDF registration failed, using python PSI:", str(e)[:100])
        return False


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
    # base = spark.table("SYNTH_FEATURES.ftr_model_input").where(F.col("period") == to_period(base_rd))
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


# CSI used to be computed with fixed equal-width bins (0-1 scaled), dropped in 2024 (skewed balances)


def status(v):
    if v is None or (isinstance(v, float) and math.isnan(v)):
        return "NA"
    if v >= config.PSI_ALERT:
        return "ALERT"
    if v >= config.PSI_WARN:
        return "WARN"
    return "OK"


def run_stability(spark: SparkSession, run_date=None, base_run_date=None):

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

    names = ["score"] + [r[0] for r in csi_rows]
    vals = [score_val] + [r[1] for r in csi_rows]
    save_psi_bars(names, vals, os.path.join(cfg.plot_dir, "psi_csi_%s.png" % run_date), config.PSI_WARN, config.PSI_ALERT)

    for n, v in zip(names, vals):
        print("%-20s %.4f %s" % (n, v, status(v)))
    worst = sorted(csi_rows, key=lambda r: -r[1])[:3]
    print("score PSI %.3f (%s); worst CSI: %s" % (score_val, status(score_val), worst))

    return out


#####################################################################################################
# drift profiles (was drift/profile_writer.py + drift/profile_compare.py)
#####################################################################################################

class ProfileCollector(object):
    """Merges partial per-feature stats coming back from the executors.

    collect() and persist() here are plain python methods: collect() folds partial dicts into
    the running totals, persist() writes the merged profile to a local json file.
    """

    def __init__(self, group, features):
        self.group = group
        self.features = list(features)
        self.stats = {f: {"count": 0, "nulls": 0, "sum": 0.0, "sumsq": 0.0, "min": None, "max": None}
                      for f in self.features}
        self.n_parts = 0

    def collect(self, partials):
        for part in partials:
            self.n_parts += 1
            for f, s in part.items():
                t = self.stats.setdefault(f, {"count": 0, "nulls": 0, "sum": 0.0, "sumsq": 0.0, "min": None, "max": None})
                t["count"] += s["count"]
                t["nulls"] += s["nulls"]
                t["sum"] += s["sum"]
                t["sumsq"] += s["sumsq"]
                if s["min"] is not None:
                    t["min"] = s["min"] if t["min"] is None else min(t["min"], s["min"])
                if s["max"] is not None:
                    t["max"] = s["max"] if t["max"] is None else max(t["max"], s["max"])
        return self

    def profile(self, f):
        s = self.stats[f]
        n = s["count"]
        mean = s["sum"] / n if n else None
        var = (s["sumsq"] / n - mean * mean) if n else None
        return {
            "version": PROFILE_VERSION,
            "count": n,
            "null_rate": s["nulls"] / float(n + s["nulls"]) if (n + s["nulls"]) else None,
            "mean": mean,
            "std": math.sqrt(var) if var is not None and var > 0 else 0.0,
            "min": s["min"],
            "max": s["max"],
        }

    def persist(self, out_dir=LOCAL_PROFILE_DIR, run_date=None):
        if not os.path.exists(out_dir):
            os.makedirs(out_dir)
        path = os.path.join(out_dir, "profile_%s_%s.json" % (self.group, run_date or "latest"))
        with open(path, "w") as fh:
            json.dump({f: self.profile(f) for f in self.features}, fh, indent=1)
        return path


def partition_stats(features):
    # returns a function for mapPartitions; runs on the executors
    def _fn(rows):
        acc = {f: {"count": 0, "nulls": 0, "sum": 0.0, "sumsq": 0.0, "min": None, "max": None} for f in features}
        for r in rows:
            for f in features:
                v = r[f]
                s = acc[f]
                if v is None:
                    s["nulls"] += 1
                    continue
                v = float(v)
                s["count"] += 1
                s["sum"] += v
                s["sumsq"] += v * v
                s["min"] = v if s["min"] is None else min(s["min"], v)
                s["max"] = v if s["max"] is None else max(s["max"], v)
        yield acc
    return _fn


def read_input(spark, period):
    cols = sorted(set(sum(FEATURE_GROUPS.values(), [])))
    q = "SELECT " + ", ".join(cols) + " FROM SYNTH_FEATURES.ftr_model_input WHERE period = '" + period + "'"
    return spark.sql(q)


def whylogs_profile(df, features):
    # whylogs works on pandas; only a sample is profiled
    pdf = df.select(*features).sample(False, 0.05, seed=config.SEED).toPandas()
    res = why.log(pdf).view().to_pandas()
    out = {}
    for f in features:
        if f in res.index:
            out[f] = {k: (None if v != v else v) for k, v in res.loc[f].to_dict().items()}
    return out


def run_drift_profiles(spark: SparkSession, run_date=None):

    run_date = run_date or config.run_date
    period = to_period(run_date)
    t0 = time.time()

    df = read_input(spark, period)
    print("rows profiled:", df.count())

    out_rows = []
    group_stats = []
    for group, feats in FEATURE_GROUPS.items():
        if why is not None:
            profiles = whylogs_profile(df, feats)
        else:
            partials = df.select(*feats).rdd.mapPartitions(partition_stats(feats)).collect()
            collector = ProfileCollector(group, feats)
            collector.collect(partials)
            local = collector.persist(run_date=run_date)
            print("local profile ->", local)
            profiles = {f: collector.profile(f) for f in feats}
            group_stats.append(collector.stats)
        # quantile sketch ("q" in the v2 profiles) dropped 2025-08, approxQuantile per group was the slowest step
        for f, prof in profiles.items():
            out_rows.append((MODEL_NM, f, json.dumps(prof, default=str), run_date))

    # one combined collector for the run log (all groups together)
    everything = ProfileCollector("all", [f for feats in FEATURE_GROUPS.values() for f in feats])
    everything.collect(group_stats)
    print("features in combined profile:", len(everything.stats), "partials merged:", everything.n_parts)

    out = spark.createDataFrame(out_rows, "model_nm string, feature_nm string, profile_json string, run_date string")
    write_hive_table_from_schema(spark, out, DRIFT_TABLE, mode="overwrite")
    print("profiles written:", len(out_rows), "in %.1fs" % (time.time() - t0))
    return out


def load_profiles(spark, run_date):
    rows = spark.sql(f"""
        SELECT feature_nm, profile_json
        FROM {DRIFT_TABLE}
        WHERE model_nm = '{MODEL_NM}' AND run_date = '{run_date}'
    """).collect()
    return {r["feature_nm"]: json.loads(r["profile_json"]) for r in rows}


def rel_change(a, b):
    if a is None or b is None:
        return None
    if a == 0:
        return None if b == 0 else float("inf")
    return (b - a) / abs(a)


def compare(base, curr):
    out = []
    for f in sorted(set(base) | set(curr)):
        b = base.get(f, {})
        c = curr.get(f, {})
        mean_chg = rel_change(b.get("mean"), c.get("mean"))
        std_ratio = (c.get("std") / b.get("std")) if b.get("std") and c.get("std") is not None else None
        null_chg = None
        if b.get("null_rate") is not None and c.get("null_rate") is not None:
            null_chg = c["null_rate"] - b["null_rate"]
        status = "OK"
        if mean_chg is not None and abs(mean_chg) >= MEAN_SHIFT_ALERT:
            status = "ALERT"
        elif mean_chg is not None and abs(mean_chg) >= MEAN_SHIFT_WARN:
            status = "WARN"
        if std_ratio is not None and (std_ratio > STD_RATIO_WARN or std_ratio < 1 / STD_RATIO_WARN):
            status = "WARN" if status == "OK" else status
        if null_chg is not None and null_chg > NULL_RATE_ALERT:
            status = "ALERT"
        out.append({"feature_nm": f, "mean_chg": mean_chg, "std_ratio": std_ratio, "null_chg": null_chg,
                    "status": status, "missing": "base" if not b else ("curr" if not c else "")})
    return pd.DataFrame(out)


def run_drift_compare(spark, run_date=None, base_run_date=None):
    run_date = run_date or config.run_date
    base_run_date = base_run_date or spark_model_config.training_dates[-1]
    base = load_profiles(spark, base_run_date)
    curr = load_profiles(spark, run_date)
    if not base or not curr:
        print("eeeee missing profiles: base=%d curr=%d" % (len(base), len(curr)))
        return None
    res = compare(base, curr)
    pd.set_option("display.width", 160)
    print(res)
    alerts = res[res["status"] == "ALERT"]
    if len(alerts):
        print("drift alerts on:", list(alerts["feature_nm"]))
    os.makedirs(LOCAL_PROFILE_DIR, exist_ok=True)
    res.to_csv("%s/compare_%s_vs_%s.csv" % (LOCAL_PROFILE_DIR, run_date, base_run_date), index=False)
    return res


#####################################################################################################
# entry point
#####################################################################################################

def parse_args(argv=None):
    p = argparse.ArgumentParser(description="attrition model monitoring")
    p.add_argument("--job", choices=["performance", "stability", "drift", "all"], default="all")
    p.add_argument("--run-date", default=config.run_date)
    p.add_argument("--base-run-date", default=None, help="baseline run date for PSI / drift (default: last training date)")
    return p.parse_args(argv)


def main(spark: SparkSession, run_date=None, job="all", base_run_date=None):

    run_date = run_date or config.run_date
    out = {}

    if job in ("performance", "all"):
        out["performance"] = run_performance(spark, run_date)

    if job in ("stability", "all"):
        out["stability"] = run_stability(spark, run_date, base_run_date)

    if job in ("drift", "all"):
        out["drift"] = run_drift_profiles(spark, run_date)
        try:
            out["drift_compare"] = run_drift_compare(spark, run_date, base_run_date)
        except Exception as e:
            print("drift compare failed:", e)

    print("eeeee monitoring done:", list(out))
    return out


if __name__ == "__main__":
    args = parse_args()
    spark = session_init()
    main(spark, args.run_date, job=args.job, base_run_date=args.base_run_date)
    spark.stop()
