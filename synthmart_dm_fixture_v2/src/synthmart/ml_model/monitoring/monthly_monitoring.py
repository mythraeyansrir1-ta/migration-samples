import os
import sys
import time
import json
from datetime import datetime

from pyspark.sql import DataFrame as DF, SparkSession
import pyspark.sql.functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

from synthmart.ml_model import config
from synthmart.ml_model.config import spark_model_config
from synthmart.ml_model.Utils.session_init import session_init
from synthmart.ml_model.Utils.dates import to_period, prior_period, last_sunday
from synthmart.ml_model.Utils.plotting import save_lift_chart, save_metric_trend
from synthmart.ml_model.features.label_builder import build_labels
from synthmart.data_engineering.utils import get_sql_server_properties
from lakeio.io import write_hive_table_from_schema, invalidate_impala

# Creating variables
cfg = spark_model_config
data_mart_name = config.data_mart_name
METRICS_TABLE = "SYNTH_AUDIT.aud_model_metrics"
OUTCOME_LAG_MONTHS = 3          # scores are judged against attrition 3 months later
AUC_ALERT = 0.70
KS_ALERT = 0.25
home_path = config.home_path
environment = os.getenv("SQL_ENVIRONMENT", "dev")


def monitor_path(run_date, period):
    return "/tables/" + str(data_mart_name) + "/MONITOR/FD_MONITOR_" + str(run_date) + "/" + str(period) + ".parquet"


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


def band_accuracy(df):
    # observed attrition per band, HIGH should be at least 2x LOW
    return (df.groupBy("score_band")
              .agg(F.count(F.lit(1)).alias("n"), F.avg("actual").alias("attr_rate"))
              .orderBy(F.col("attr_rate").desc()))


def metrics_rows(metrics, model_version, run_date):
    rows = []
    for k, v in metrics.items():
        if v is None:
            continue
        rows.append((cfg.model_nm, model_version, k, float(v), run_date))
    return rows


def metric_trend(spark, run_date, metric_nm="auc", n=12):
    q = (
        "SELECT run_date, metric_val FROM " + METRICS_TABLE + " "
        "WHERE model_nm = '" + cfg.model_nm + "' AND metric_nm = '" + metric_nm + "' "
        "AND run_date <= '" + run_date + "' ORDER BY run_date DESC LIMIT " + str(n)
    )
    rows = spark.sql(q).collect()
    rows = sorted([(r["run_date"], r["metric_val"]) for r in rows])
    if rows:
        save_metric_trend([r[0] for r in rows], [r[1] for r in rows],
                          os.path.join(cfg.plot_dir, "monitor_%s_trend.png" % metric_nm), metric_nm)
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


# segments reported separately in the monitoring pack
MONITOR_SEGMENTS = ["MASS", "AFFLUENT", "PB", "SB", "CB", "WM"]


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


def calibration_check(df):
    # mean score vs observed attrition per decile; the model over-predicts if ratio < 1
    w = Window.orderBy(F.col("score").desc())
    cal = (df.withColumn("decile", F.ntile(10).over(w))
             .groupBy("decile")
             .agg(F.avg("score").alias("mean_score"), F.avg("actual").alias("obs_rate"))
             .withColumn("ratio", F.col("obs_rate") / F.col("mean_score"))
             .orderBy("decile"))
    cal.show(10, False)
    return cal


def previous_metrics(spark, run_date):
    prev = (spark.table(METRICS_TABLE)
                 .where((F.col("model_nm") == cfg.model_nm) & (F.col("run_date") < run_date)))
    prev_rd = prev.agg(F.max("run_date")).first()[0]
    if prev_rd is None:
        return {}, None
    wide = (prev.where(F.col("run_date") == prev_rd)
                .groupBy()
                .pivot("metric_nm", ["auc", "ks", "top_decile_lift", "base_rate"])
                .agg(F.first("metric_val"))
                .first())
    return (wide.asDict() if wide is not None else {}), prev_rd


def compare_to_previous(metrics, prev, prev_rd):
    if not prev:
        print("no previous monitoring run")
        return []
    changes = []
    for k in ("auc", "ks", "top_decile_lift", "base_rate"):
        a, b = prev.get(k), metrics.get(k)
        if a is None or b is None:
            continue
        changes.append((k, a, b, b - a))
        print("%-16s %s=%.4f now=%.4f chg=%+.4f" % (k, prev_rd, a, b, b - a))
    return changes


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


def capture_rate(df, top_deciles=3):
    # share of actual attriters that were in the top N deciles at scoring time
    r = df.agg(
        F.sum(F.when((F.col("score_decile") <= top_deciles) & (F.col("actual") == 1), 1).otherwise(0)).alias("hit"),
        F.sum(F.col("actual")).alias("pos"),
    ).first()
    rate = float(r["hit"] or 0) / r["pos"] if r["pos"] else None
    print("top %d deciles captured %s of attriters" % (top_deciles, "n/a" if rate is None else "%.1f%%" % (100 * rate)))
    return rate


def precision_at_band(df, band="HIGH"):
    r = df.where(F.col("score_band") == band).agg(F.avg("actual").alias("p"), F.count(F.lit(1)).alias("n")).first()
    print("precision in %s band: %s (n=%s)" % (band, r["p"], r["n"]))
    return r["p"]


def brier_score(df):
    # mean squared error of the probability, lower is better
    return df.agg(F.avg(F.pow(F.col("score") - F.col("actual"), 2))).first()[0]


def alert_email_body(metrics, alert_list, run_date, scored_rd):
    """Builds the text of the monitoring email (sent by the Oozie email action, not from here).

    Args:
        metrics (dict): Metric name -> value.
        alert_list (list): Alert strings from alerts().
        run_date (str): Monitoring run date.
        scored_rd (str): Run date of the scores being judged.

    Returns:
        str: Plain text body.
    """
    lines = ["Attrition model monitoring - %s" % run_date,
             "Scores judged: %s (outcome window %d months)" % (scored_rd, OUTCOME_LAG_MONTHS),
             ""]
    for k in ("auc", "gini", "ks", "top_decile_lift", "capture_top3", "precision_high", "brier", "base_rate"):
        v = metrics.get(k)
        lines.append("%-18s %s" % (k, "n/a" if v is None else "%.4f" % v))
    lines.append("")
    if alert_list:
        lines.append("ALERTS:")
        lines.extend(["  - " + a for a in alert_list])
    else:
        lines.append("No alerts.")
    body = "\n".join(lines)
    print(body)
    return body


def write_email_body(body, run_date, out_dir="output/monitoring"):
    if not os.path.exists(out_dir):
        os.makedirs(out_dir)
    path = os.path.join(out_dir, "email_%s.txt" % run_date)
    with open(path, "w") as fh:
        fh.write(body)
    return path


def traffic_light(metric_nm, value):
    # RAG status used in the monitoring pack; thresholds agreed with MRM in 2024-10
    limits = {
        "auc": (0.72, 0.70),
        "ks": (0.28, 0.25),
        "top_decile_lift": (2.5, 2.0),
        "capture_top3": (0.50, 0.40),
    }
    if value is None or metric_nm not in limits:
        return "GREY"
    green, amber = limits[metric_nm]
    if value >= green:
        return "GREEN"
    if value >= amber:
        return "AMBER"
    return "RED"


def rag_table(metrics):
    rows = []
    for k in ("auc", "ks", "top_decile_lift", "capture_top3"):
        rows.append((k, metrics.get(k), traffic_light(k, metrics.get(k))))
    for k, v, s in rows:
        print("%-16s %-10s %s" % (k, "n/a" if v is None else "%.4f" % v, s))
    return rows


# ---- notes from the 2025-04 model review -------------------------------------------------------
# * the outcome window is 3 months, so a run on 2025-07-27 judges the 2025-04-27 scores
# * contacted customers are removed because the retention call changes the outcome; the list comes
#   from the campaign table in SQL Server (empty in DRY_RUN, so dev numbers include them)
# * AUC is computed with the rank-sum formula on the cluster; the old driver-side sklearn version
#   gave the same value to 4 decimals but needed 30g of driver memory
# * lift by decile uses ntile over the whole population (ties broken arbitrarily)


def main(spark: SparkSession, run_date=None):

    run_date = run_date or config.run_date
    period = to_period(run_date)
    scored_rd = scored_run_date(run_date)

    spark.conf.set("spark.sql.shuffle.partitions", "200")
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
    metrics["capture_top3"] = capture_rate(df)
    metrics["precision_high"] = precision_at_band(df)
    metrics["brier"] = brier_score(df)

    lift = lift_by_decile(spark, df).cache()
    lift_pdf = lift.toPandas()
    print(lift_pdf)
    metrics["top_decile_lift"] = float(lift_pdf.loc[lift_pdf["decile"] == 1, "lift"].iloc[0]) if len(lift_pdf) else None
    for _, r in lift_pdf.iterrows():
        metrics["lift_d%02d" % int(r["decile"])] = float(r["lift"])
    save_lift_chart(lift_pdf, os.path.join(cfg.plot_dir, "monitor_lift_%s.png" % run_date), "Lift - scores of " + scored_rd)

    band_accuracy(df).show(10, False)
    calibration_check(df)
    seg = segment_metrics(spark, df)
    for s, m in seg.items():
        if m.get("auc") is not None:
            metrics["auc_" + s.lower()] = m["auc"]
    prev, prev_rd = previous_metrics(spark, run_date)

    print(json.dumps(metrics, indent=1, default=str))
    alerts(metrics)
    compare_to_previous(metrics, prev, prev_rd)
    rag_table(metrics)
    write_monitor_report(metrics, alerts(metrics), seg, run_date)
    write_email_body(alert_email_body(metrics, alerts(metrics), run_date, scored_rd), run_date)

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

    metric_trend(spark, run_date, "auc")
    metric_trend(spark, run_date, "ks")

    lift.unpersist()
    df.unpersist()
    return metrics


if __name__ == "__main__":
    spark = session_init()
    main(spark, sys.argv[1] if len(sys.argv) > 1 else None)
    spark.stop()
