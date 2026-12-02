import os, sys, time
import pickle

import numpy as np
import pandas as pd

from pyspark.sql import DataFrame as DF, SparkSession
import pyspark.sql.functions as F
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

from sparkprofile.create_spark_instance import generate_spark_instance
from lakeio.io import write_hive_table_from_schema, invalidate_impala
from synthmart.channel_model_commercial.config import cfg, DEBUG
from synthmart.channel_model_commercial.constants import PREF_UNKNOWN, DISPLAY_NAMES
from synthmart.channel_model_commercial.build_features import model_frame
from synthmart.channel_model_commercial.train import HybridChannelModel  # noqa: F401  (needed to unpickle)
from synthmart.channel_model_commercial.utils import checking_dataframe_values, align_columns


# scores every commercial customer for the period -> SYNTH_MART.mart_channel_pref_commercial
SCORE_TABLE = "SYNTH_MART.mart_channel_pref_commercial"
CHUNK_ROWS = 200000          # predict in chunks so the driver does not run out of memory

RESULT_SCHEMA = StructType([
    StructField("cust_id", StringType()),
    StructField("pref_channel", StringType()),
    StructField("pref_prob", DoubleType()),
    StructField("pref_source", StringType()),
])


def load_model(spark: SparkSession, path: str = None):
    path = path or cfg.model_path
    print("loading model from", path)
    blobs = spark.sparkContext.pickleFile(path).collect()
    if not blobs:
        raise RuntimeError("no model found at " + path)
    model = pickle.loads(blobs[0])
    print("model trained on", model.trained_on, "rows, classes", model.classes_)
    return model


def score_frame(spark: SparkSession, period: str) -> DF:
    df = model_frame(spark, period)
    df = align_columns(df, ["cust_id"] + list(cfg.feature_cols))
    return df


def predict_chunks(model, pdf: pd.DataFrame) -> pd.DataFrame:
    out = []
    for start in range(0, len(pdf), CHUNK_ROWS):
        part = pdf.iloc[start:start + CHUNK_ROWS]
        preds = model.predict(part)
        res = pd.DataFrame(preds, columns=["pref_channel", "pref_prob", "pref_source"])
        res.insert(0, "cust_id", part["cust_id"].values)
        out.append(res)
        print("scored rows", start, "-", start + len(part))
    if not out:
        return pd.DataFrame(columns=["cust_id", "pref_channel", "pref_prob", "pref_source"])
    return pd.concat(out, ignore_index=True)


def attach_rm(scores: DF, frame: DF) -> DF:
    # a_user_id = primary RM; customers without one keep a null RM (IQ shows them in the pool)
    return scores.join(frame.select("cust_id", F.col("primary_rm").alias("a_user_id")), "cust_id", "left")


def score_summary(spark: SparkSession, scored: DF, period: str) -> None:
    scored.createOrReplaceTempView("v_comm_scored")
    spark.sql(f"""
        SELECT pref_channel, pref_source,
               count(*) AS cust_cnt,
               round(avg(pref_prob), 4) AS avg_prob,
               sum(CASE WHEN a_user_id IS NULL THEN 1 ELSE 0 END) AS no_rm
        FROM v_comm_scored
        WHERE period = '{period}'
        GROUP BY pref_channel, pref_source
        ORDER BY cust_cnt DESC
    """).show(50, False)


def compare_with_last_month(spark: SparkSession, scored: DF, period: str) -> None:
    y, m = int(period[:4]), int(period[4:])
    prev = "%04d%02d" % ((y - 1, 12) if m == 1 else (y, m - 1))
    old = spark.sql(
        "SELECT cust_id, pref_channel AS prev_channel FROM SYNTH_MART.mart_channel_pref_commercial "
        "WHERE period = '" + prev + "'"
    )
    j = scored.join(old, "cust_id", "inner")
    n = j.count()
    if n == 0:
        print("nothing to compare for", prev)
        return
    same = j.where(F.col("pref_channel") == F.col("prev_channel")).count()
    print("channel stable vs %s for %.1f%% of %s customers" % (prev, 100.0 * same / n, n))


def source_by_rm(scored: DF) -> DF:
    # share of rule-based answers per RM, RMs with mostly RULE customers have thin data
    return (
        scored.groupBy("a_user_id")
        .agg(F.count("*").alias("n"),
             F.avg(F.when(F.col("pref_source") == "RULE", 1.0).otherwise(0.0)).alias("rule_share"))
        .orderBy(F.desc("rule_share"))
    )


def checks(scored: DF) -> None:
    checking_dataframe_values(scored, SCORE_TABLE)
    bad = scored.where((F.col("pref_prob") < 0) | (F.col("pref_prob") > 1)).count()
    unk = scored.where(F.col("pref_channel") == PREF_UNKNOWN).count()
    dup = scored.count() - scored.select("cust_id").distinct().count()
    print("bad prob", bad, "unknown", unk, "dupes", dup)
    assert bad == 0 and dup == 0


def top_reasons(model, pdf: pd.DataFrame, n: int = 3) -> pd.Series:
    """Very rough per-customer reasons: importance x standardized value, top n feature names.

    Args:
        model (HybridChannelModel): Unpickled model.
        pdf (pandas.DataFrame): Feature rows (same columns as model.feature_cols).
        n (int): Number of reasons to keep.

    Returns:
        pandas.Series: comma separated feature names per row.
    """
    X = pdf[model.feature_cols].fillna(0).astype(float)
    z = (X - X.mean()) / X.std(ddof=0).replace(0, 1.0)
    contrib = z.abs() * np.asarray(model.gbt.feature_importances_)
    idx = np.argsort(-contrib.values, axis=1)[:, :n]
    names = np.asarray(model.feature_cols)
    return pd.Series([",".join(names[row]) for row in idx], index=pdf.index)


def missing_customers(spark: SparkSession, frame: DF, period: str) -> DF:
    # COMM customers in the 360 that did not make it into the feature table get UNK with prob 0
    comm = spark.sql(f"""
        SELECT cust_id FROM SYNTH_FEATURES.ftr_customer_360
        WHERE period = '{period}' AND segment_cd = 'COMM'
    """)
    miss = comm.join(frame.select("cust_id"), "cust_id", "left_anti")
    return (
        miss.withColumn("pref_channel", F.lit(PREF_UNKNOWN))
        .withColumn("pref_prob", F.lit(0.0))
        .withColumn("pref_source", F.lit("MISSING"))
    )


def backtest_last_month(spark: SparkSession, period: str) -> dict:
    # last month's predictions vs the channel we actually observed this month
    y, m = int(period[:4]), int(period[4:])
    prev = "%04d%02d" % ((y - 1, 12) if m == 1 else (y, m - 1))
    j = spark.sql(f"""
        SELECT s.cust_id, s.pref_channel AS predicted, s.pref_prob, f.pref_channel AS observed
        FROM {SCORE_TABLE} s
        JOIN {cfg.feature_table} f ON s.cust_id = f.cust_id AND f.period = '{period}'
        WHERE s.period = '{prev}' AND f.pref_channel != 'UNK'
    """)
    j = j.withColumn("hit", (F.col("predicted") == F.col("observed")).cast("double"))
    by_dec = (
        j.withColumn("prob_bin", F.floor(F.col("pref_prob") * 10) / 10)
        .groupBy("prob_bin").agg(F.count("*").alias("n"), F.avg("hit").alias("hit_rate"))
        .orderBy("prob_bin")
    )
    by_dec.show(20, False)
    tot = j.agg(F.count("*").alias("n"), F.avg("hit").alias("hit_rate")).first()
    res = {"period": prev, "n": tot["n"], "hit_rate": tot["hit_rate"]}
    print("backtest", res)
    return res


def save_sample(res: pd.DataFrame, period: str, n: int = 5000) -> str:
    # a sample for the business review deck
    out_dir = os.path.join("output", "channel_comm")
    if not os.path.exists(out_dir):
        os.makedirs(out_dir)
    path = os.path.join(out_dir, "scores_sample_" + period + ".csv")
    res.sample(min(n, len(res)), random_state=1).to_csv(path, index=False)
    return path


# periods = ["202504", "202505", "202506"]
# for p in periods:
#     main(spark, p)


def main(spark: SparkSession, period: str = None, model_path: str = None):
    period = period or cfg.period
    t0 = time.time()

    model = load_model(spark, model_path)
    frame = score_frame(spark, period)
    frame = frame.cache()
    print("customers to score", frame.count())

    cols = ["cust_id"] + [c for c in model.feature_cols if c != "cust_id"]
    pdf = frame.select(*cols).toPandas()
    res = predict_chunks(model, pdf)
    print(res["pref_source"].value_counts())

    if DEBUG:
        res["reasons"] = top_reasons(model, pdf)
        print(res.head(20).to_string())
        print("sample ->", save_sample(res, period))
        res = res.drop(columns=["reasons"])

    scores = spark.createDataFrame(res, schema=RESULT_SCHEMA)
    scores = scores.unionByName(missing_customers(spark, frame, period))
    scored = attach_rm(scores, frame).withColumn("period", F.lit(period))
    if DEBUG:
        scored.withColumn("display", F.create_map(*[x for k, v in DISPLAY_NAMES.items()
                                                    for x in (F.lit(k), F.lit(v))])[F.col("pref_channel")]).show(10)

    checks(scored)
    if DEBUG:
        source_by_rm(scored).show(20, False)
    score_summary(spark, scored, period)
    compare_with_last_month(spark, scored, period)
    if os.getenv("COMM_BACKTEST", "1") == "1":
        backtest_last_month(spark, period)

    out = scored.select("cust_id", "a_user_id", "pref_channel", "pref_prob", "period")
    write_hive_table_from_schema(spark, out, SCORE_TABLE, mode="overwrite")
    invalidate_impala(SCORE_TABLE)
    frame.unpersist()
    print("commercial scoring done for %s in %.1fs" % (period, time.time() - t0))


if __name__ == "__main__":
    spark = generate_spark_instance(total_memory=120, total_vcpu=4, app_name="channel_comm_score")
    main(spark, sys.argv[1] if len(sys.argv) > 1 else None)
    spark.stop()
