import os, sys, time

from pyspark import StorageLevel
from pyspark.sql import DataFrame as DF, SparkSession
from pyspark.sql import Window
import pyspark.sql.functions as F

from sparkprofile.create_spark_instance import generate_spark_instance
from synthmart.data_engineering.utils import write_data_to_db_env, execute_stored_proc_env
from synthmart.iq_pipelines.schema_constants import MART_SHAP_EXPLANATIONS, IQ_SHAP_COLS, IQ_TABLE_MAP


# SHAP explanations -> IQ_ShapExplanations
#
# Mart is long (cust, model, feature, shap_value, feature_rank). IQ wants the top 3
# features per customer side by side: feature_1, shap_1, feature_2, shap_2, ...
# Feature names are mapped to the business wording in FEATURE_LABELS.

TOP_K = 3
MODEL_NM = "attrition_gbt"
FEATURE_LABELS = {
    "total_bal": "Total balance",
    "bal_trend_3m": "Balance trend (3m)",
    "product_cnt": "Number of products",
    "bureau_score": "Credit score",
    "utilization_pct": "Credit utilisation",
    "digital_flag": "Digital banking use",
    "total_rev_12m": "Revenue (12m)",
}


def long_top_k(spark: SparkSession, run_date: str) -> DF:
    df = spark.sql(f"""
        SELECT cust_id, model_nm, feature_nm, shap_value, run_date,
               row_number() OVER (PARTITION BY cust_id ORDER BY abs(shap_value) DESC, feature_nm) AS k
        FROM SYNTH_MART.mart_shap_explanations
        WHERE run_date = '{run_date}' AND model_nm = '{MODEL_NM}'
    """)
    return df.where(F.col("k") <= TOP_K)


def label_features(df: DF) -> DF:
    m = F.create_map(*[x for k, v in FEATURE_LABELS.items() for x in (F.lit(k), F.lit(v))])
    return df.withColumn("feature_nm", F.coalesce(m[F.col("feature_nm")], F.initcap(F.regexp_replace("feature_nm", "_", " "))))


def to_wide(df: DF) -> DF:
    aggs = []
    for k in range(1, TOP_K + 1):
        aggs.append(F.max(F.when(F.col("k") == k, F.col("feature_nm"))).alias("feature_%d" % k))
        aggs.append(F.max(F.when(F.col("k") == k, F.round(F.col("shap_value"), 5))).alias("shap_%d" % k))
    return df.groupBy("cust_id", "model_nm", "run_date").agg(*aggs)


def wide_checks(wide: DF) -> None:
    # every feature_/shap_ column should be filled for most customers
    total = wide.count()
    for c in wide.columns:
        if not (c.startswith("feature_") or c.startswith("shap_")):
            continue
        print(c, wide.schema[c].dataType.simpleString(), "nulls:", wide.where(F.col(c).isNull()).count(), "/", total)


def top_feature_frequency(wide: DF, n: int = 15) -> DF:
    """How often each feature is the number one driver.

    Args:
        wide (DataFrame): Wide SHAP extract.
        n (int): Rows to print.

    Returns:
        DataFrame: feature_1, cust_cnt, share.
    """
    total = wide.count() or 1
    freq = (
        wide.groupBy("feature_1").agg(F.count("cust_id").alias("cust_cnt"))
        .withColumn("share", F.round(F.col("cust_cnt") / F.lit(total), 4))
        .orderBy(F.col("cust_cnt").desc())
    )
    freq.show(n, False)
    return freq


def unlabeled_features(top: DF) -> list:
    # features without a business label show up as initcap'd column names in the app
    names = [r[0] for r in top.select("feature_nm").distinct().take(500)]
    missing = sorted(n for n in names if n not in FEATURE_LABELS)
    if missing:
        print("features without a label (%d): %s" % (len(missing), missing[:20]))
    return missing


def sign_mix(top: DF) -> None:
    # share of positive (risk increasing) contributions per rank
    top.groupBy("k").agg(
        F.round(F.avg(F.when(F.col("shap_value") > 0, 1.0).otherwise(0.0)), 3).alias("pos_share"),
        F.round(F.avg(F.abs("shap_value")), 5).alias("mean_abs"),
    ).orderBy("k").show()


# ---- first cut sent all features long format; the app could not page it ----
# def main_long(spark, run_date):
#     df = spark.table(MART_SHAP_EXPLANATIONS).where(F.col("run_date") == run_date)
#     write_data_to_db_env(df, "IQ_ShapExplanationsLong", "dev", "/home/workbench")


def main(spark: SparkSession, run_date: str = None):
    home_path = "/home/workbench"
    environment = os.getenv("SQL_ENVIRONMENT", "dev")
    iq_table, proc = IQ_TABLE_MAP[MART_SHAP_EXPLANATIONS]

    run_date = run_date or spark.table(MART_SHAP_EXPLANATIONS).agg(F.max("run_date")).first()[0]
    print("shap run_date", run_date)

    top = long_top_k(spark, run_date).persist(StorageLevel.MEMORY_AND_DISK)
    print("top-k rows:", top.count())

    unlabeled_features(top)
    wide = to_wide(label_features(top))
    wide_checks(wide)
    sign_mix(top)
    top_feature_frequency(wide)

    # print(wide.where("feature_1 is null").count())

    t0 = time.time()
    write_data_to_db_env(wide.select(*IQ_SHAP_COLS), iq_table, environment, home_path)
    execute_stored_proc_env(proc, environment, home_path, params=[run_date])
    print("shap load %.1fs" % (time.time() - t0))
    top.unpersist()


if __name__ == "__main__":
    spark = generate_spark_instance(total_memory=120, total_vcpu=4)
    main(spark, sys.argv[1] if len(sys.argv) > 1 else None)
    spark.stop()
