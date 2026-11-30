"""Loads the latest attrition scores into IQ_AttritionScores.

The mart table keeps every model and run; IQ only shows the newest run of the
production model, re-deciled over the customers that are still active.
"""
import os
import sys
import argparse
import time

from pyspark.sql import DataFrame as DF, SparkSession
import pyspark.sql.functions as F

from sparkprofile import generate_spark_instance
from synthmart.data_engineering.utils import write_data_to_db_env, execute_stored_proc_env
from synthmart.iq_pipelines.schema_constants import (
    MART_ATTRITION_SCORES,
    IQ_TABLE_MAP,
    IQ_ATTRITION_COLS,
    IQ_ATTRITION_SCHEMA,
    HOME_PATH,
)
from synthmart.iq_pipelines.iq_utils import schema_check


PROD_MODEL = "attrition_gbt"
BANDS = [(0.80, "VERY HIGH"), (0.60, "HIGH"), (0.40, "MEDIUM"), (0.20, "LOW")]


def parse_args(argv=None):
    p = argparse.ArgumentParser(description="Load attrition scores to IQ")
    p.add_argument("--run-date", default=None, help="score run_date yyyy-mm-dd (default: latest)")
    p.add_argument("--model", default=PROD_MODEL, help="model_nm to load")
    p.add_argument("--dry", action="store_true", help="build and validate, do not load")
    return p.parse_args(argv)


def latest_run_date(spark: SparkSession, model_nm: str) -> str:
    r = spark.sql(f"""
        SELECT max(run_date) AS rd FROM SYNTH_MART.mart_attrition_scores WHERE model_nm = '{model_nm}'
    """).first()
    return r["rd"]


def band_case(col: str = "score") -> str:
    # CASE expression built from BANDS so the thresholds live in one place
    parts = ["WHEN %s >= %s THEN '%s'" % (col, t, b) for t, b in BANDS]
    return "CASE " + " ".join(parts) + " ELSE 'VERY LOW' END"


def decile_and_band(spark: SparkSession, run_date: str, model_nm: str) -> DF:
    spark.table(MART_ATTRITION_SCORES)  # make sure the table resolves before the SQL below
    df = spark.sql("""
        SELECT s.cust_id,
               s.model_nm,
               s.score,
               CAST(11 - ntile(10) OVER (ORDER BY s.score DESC) AS TINYINT) AS score_decile_desc,
               {band} AS score_band,
               s.model_version,
               s.run_date
        FROM {tbl} s
        JOIN SYNTH_CORE.core_customer_dim d ON s.cust_id = d.cust_id AND d.is_active = 1
        WHERE s.run_date = '{rd}' AND s.model_nm = '{m}'
    """.format(band=band_case("s.score"), tbl=MART_ATTRITION_SCORES, rd=run_date, m=model_nm))
    # decile 10 = highest risk (the app sorts descending)
    df = df.withColumnRenamed("score_decile_desc", "score_decile")
    return df


def validate(df: DF, iq_table: str) -> None:
    schema_check(df, IQ_ATTRITION_COLS, iq_table)
    deciles = [r["score_decile"] for r in df.select("score_decile").distinct().take(20)]
    print("deciles present:", sorted(deciles))
    assert len(deciles) == 10 or df.count() < 10, "expected 10 deciles"
    # band order must follow score order
    mono = df.groupBy("score_band").agg(F.min("score").alias("lo"), F.max("score").alias("hi")).orderBy("lo")
    mono.show()


def decile_lift(df: DF) -> None:
    # mean score per decile; should rise steadily from 1 to 10
    lift = df.groupBy("score_decile").agg(
        F.count("*").alias("n"),
        F.round(F.avg("score"), 4).alias("mean_score"),
        F.round(F.min("score"), 4).alias("min_score"),
    ).orderBy("score_decile")
    lift.show(10, False)


def model_versions(spark: SparkSession, run_date: str) -> list:
    # which model versions scored on this run_date (more than one = a parallel run)
    rows = (spark.table(MART_ATTRITION_SCORES)
            .where(F.col("run_date") == run_date)
            .select("model_nm", "model_version").distinct().take(20))
    vers = [(r["model_nm"], r["model_version"]) for r in rows]
    print("models on", run_date, ":", vers)
    return vers


# def main_all_models(spark, run_date):
#     for m in ["attrition_gbt", "attrition_rfc"]:
#         main(spark, run_date, m)


def main(spark: SparkSession, run_date: str = None, model_nm: str = PROD_MODEL, dry: bool = False):
    home_path = HOME_PATH
    environment = os.getenv("SQL_ENVIRONMENT", "dev")
    iq_table, proc = IQ_TABLE_MAP[MART_ATTRITION_SCORES]

    run_date = run_date or latest_run_date(spark, model_nm)
    print("attrition scores run_date", run_date, "model", model_nm)

    model_versions(spark, run_date)
    df = decile_and_band(spark, run_date, model_nm)
    validate(df, iq_table)
    decile_lift(df)

    # conform to the explicit schema (tinyint decile, non-null cust_id) before the bulk insert
    typed = spark.createDataFrame(df.select(*IQ_ATTRITION_COLS).rdd, IQ_ATTRITION_SCHEMA)

    if dry:
        typed.show(20, False)
        return typed

    t0 = time.time()
    write_data_to_db_env(typed, iq_table, environment, home_path)
    execute_stored_proc_env(proc, environment, home_path, params=[run_date, model_nm])
    print("loaded", iq_table, round(time.time() - t0, 1), "s")
    return typed


if __name__ == "__main__":
    args = parse_args()
    spark = generate_spark_instance(total_memory=100, total_vcpu=2)
    main(spark, args.run_date, args.model, args.dry)
    spark.stop()
