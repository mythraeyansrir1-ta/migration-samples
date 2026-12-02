import os, sys, time
import math
import pickle

import numpy as np
import pandas as pd

from pyspark.ml.classification import OneVsRestModel
import pyspark.sql.functions as F
from pyspark.sql.types import ArrayType, DoubleType, StructType, StructField, StringType

from sparkprofile import generate_spark_instance
from lakeio.io import write_hive_table_from_schema, invalidate_impala
from synthmart.channel_model_consumer import config
from synthmart.channel_model_consumer.constants import CHANNELS, IDX_TO_CHANNEL, UNK, MIN_EVENTS
from synthmart.channel_model_consumer.build_features import model_frame, COUNT_COLS
from synthmart.channel_model_consumer.train import make_assembler
from synthmart.channel_model_consumer.legacy_rules import legacy_pref


def _softmax(v):
    # rawPrediction from one-vs-rest is a margin per class, turn it into something that sums to 1
    xs = [float(x) for x in v.toArray()]
    mx = max(xs)
    ex = [math.exp(x - mx) for x in xs]
    s = sum(ex)
    return [e / s for e in ex]


softmax_udf = F.udf(_softmax, ArrayType(DoubleType()))


def load_ovr(path=None):
    path = path or config.ovr_model_path
    print("loading", path)
    return OneVsRestModel.load(path)


def spark_probs(model, df):
    vec = make_assembler().transform(df)
    pred = model.transform(vec)
    return pred.withColumn("probs", softmax_udf(F.col("rawPrediction"))).select("cust_id", "probs")


def rf_blend(df_probs, feat_df, path=None):
    # blend the sklearn forest in with mapInPandas; skipped when the pickle is not there
    path = path or config.rf_pickle_path
    if not os.path.exists(path) or config.blend_weight_rf <= 0:
        print("no rf blend (%s)" % path)
        return df_probs
    with open(path, "rb") as fh:
        bundle = pickle.load(fh)
    rf, feats, w = bundle["model"], bundle["features"], config.blend_weight_rf
    classes = [int(c) for c in rf.classes_]

    def _apply(it):
        for pdf in it:
            p_rf = rf.predict_proba(pdf[feats].fillna(0).values)
            full = np.zeros((len(pdf), len(CHANNELS)))
            for j, c in enumerate(classes):
                full[:, c] = p_rf[:, j]
            base = np.vstack(pdf["probs"].values)
            pdf["probs"] = list((1 - w) * base + w * full)
            yield pdf[["cust_id", "probs"]]

    joined = df_probs.join(feat_df.select("cust_id", *feats), "cust_id")
    schema = StructType([StructField("cust_id", StringType()), StructField("probs", ArrayType(DoubleType()))])
    return joined.mapInPandas(_apply, schema=schema)


def top_two(df):
    names = F.array(*[F.lit(IDX_TO_CHANNEL[i]) for i in range(len(CHANNELS))])
    zipped = F.arrays_zip(F.col("probs").alias("p"), names.alias("ch"))
    srt = F.sort_array(F.transform(zipped, lambda x: F.struct(x["p"].alias("p"), x["ch"].alias("ch"))), asc=False)
    return (
        df.withColumn("_s", srt)
        .withColumn("pref_channel", F.col("_s")[0]["ch"])
        .withColumn("pref_prob", F.col("_s")[0]["p"])
        .withColumn("second_channel", F.col("_s")[1]["ch"])
        .drop("_s", "probs")
    )


legacy_udf = F.udf(lambda m, w, a, b, c: legacy_pref(m, w, a, b, c), StringType())


def apply_fallback(scored, feat_df):
    # thin customers or low confidence -> the legacy heuristic, when it has an answer
    f = feat_df.select("cust_id", *COUNT_COLS)
    total = sum(F.col(c) for c in COUNT_COLS)
    j = scored.join(f, "cust_id", "left").withColumn("legacy", legacy_udf(*[F.col(c) for c in COUNT_COLS]))
    use_legacy = ((total < MIN_EVENTS) | (F.col("pref_prob") < config.min_confidence)) & (F.col("legacy") != UNK)
    return (
        j.withColumn("second_channel", F.when(use_legacy & (F.col("legacy") != F.col("pref_channel")),
                                              F.col("pref_channel")).otherwise(F.col("second_channel")))
        .withColumn("pref_channel", F.when(use_legacy, F.col("legacy")).otherwise(F.col("pref_channel")))
        .withColumn("fallback", use_legacy)
        .drop("legacy", *COUNT_COLS)
    )


def summarize(spark, scored, period):
    scored.createOrReplaceTempView("v_cons_scored")
    spark.sql(f"""
        SELECT pref_channel, fallback, count(*) AS n, round(avg(pref_prob), 3) AS avg_prob,
               '{period}' AS period
        FROM v_cons_scored
        GROUP BY pref_channel, fallback
        ORDER BY n DESC
    """).show(30, False)


def mix_vs_last_month(spark, scored, period):
    """Preferred channel mix now vs the previous scoring run.

    Args:
        spark (SparkSession): Active session.
        scored (DataFrame): This run's scores.
        period (str): yyyymm.

    Returns:
        pandas.DataFrame: channel, share_now, share_prev, diff.
    """
    y, m = int(period[:4]), int(period[4:])
    prev = "%04d%02d" % ((y - 1, 12) if m == 1 else (y, m - 1))
    now = scored.groupBy("pref_channel").count().take(10)
    old = spark.table(config.score_table).where(F.col("period") == prev).groupBy("pref_channel").count().take(10)
    n_now = float(sum(r["count"] for r in now) or 1)
    n_old = float(sum(r["count"] for r in old) or 1)
    a = {r["pref_channel"]: r["count"] / n_now for r in now}
    b = {r["pref_channel"]: r["count"] / n_old for r in old}
    rows = [(ch, a.get(ch, 0.0), b.get(ch, 0.0), a.get(ch, 0.0) - b.get(ch, 0.0)) for ch in CHANNELS + [UNK]]
    pdf = pd.DataFrame(rows, columns=["channel", "share_now", "share_prev", "diff"])
    print(pdf.round(4).to_string(index=False))
    if (pdf["diff"].abs() > 0.10).any():
        print("WARNING: a channel moved more than 10 points since", prev)
    return pdf


def confidence_profile(scored):
    q = scored.approxQuantile("pref_prob", [0.1, 0.25, 0.5, 0.75, 0.9], 0.01)
    low = scored.where(F.col("pref_prob") < config.min_confidence).count()
    print("pref_prob quantiles", [round(x, 3) for x in q], "below floor:", low)
    return q


def main(spark, period=None, model_path=None):
    period = period or config.period
    t0 = time.time()

    feat = model_frame(spark, period).cache()
    print("customers", feat.count())

    model = load_ovr(model_path)
    probs = spark_probs(model, feat)
    probs = rf_blend(probs, feat)
    scored = apply_fallback(top_two(probs), feat).withColumn("period", F.lit(period))

    scored = scored.persist()
    summarize(spark, scored, period)
    confidence_profile(scored)
    mix_vs_last_month(spark, scored, period)
    out = scored.select("cust_id", "pref_channel", "pref_prob", "second_channel", "period")
    write_hive_table_from_schema(spark, out, "SYNTH_MART.mart_channel_pref_consumer", mode="overwrite")
    invalidate_impala(config.score_table)
    feat.unpersist()
    scored.unpersist()
    print("consumer scoring %s done in %.1fs" % (period, time.time() - t0))


if __name__ == "__main__":
    spark = generate_spark_instance(total_memory=config.memory, total_vcpu=config.vcpu, app_name="channel_cons_score")
    main(spark, sys.argv[1] if len(sys.argv) > 1 else None)
    spark.stop()
