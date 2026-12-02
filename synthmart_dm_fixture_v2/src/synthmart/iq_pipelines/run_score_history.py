import os
import sys

from pyspark.sql import DataFrame as DF, SparkSession
import pyspark.sql.functions as F

from sparkprofile.create_spark_instance import generate_spark_instance
from synthmart.data_engineering.utils import write_data_to_db_env, execute_stored_proc_env, read_ms_sql_server
from synthmart.iq_pipelines.schema_constants import MART_SCORE_HISTORY, IQ_SCORE_HISTORY_COLS, IQ_TABLE_MAP


# score history is append-only in IQ: send the run_dates IQ doesn't have yet


def last_loaded_run_date(spark: SparkSession, environment: str, home_path: str) -> str:
    q = "SELECT max(run_date) AS mx FROM dbo.IQ_ScoreHistory"
    try:
        r = read_ms_sql_server(spark, q, environment, home_path).first()
        return r["mx"] or "1900-01-01"
    except Exception as e:
        print("could not read IQ_ScoreHistory, loading everything:", str(e)[:120])
        return "1900-01-01"


def score_range_check(df: DF) -> int:
    # scores are probabilities; anything else means a model wrote raw margins
    bad = df.where((F.col("score") < 0) | (F.col("score") > 1) | F.col("score").isNull()).count()
    print("out of range / null scores:", bad)
    return bad


def per_model_counts(df: DF) -> None:
    df.groupBy("model_nm", "run_date").count().orderBy("run_date", "model_nm").show(50, False)


# full reload used once after the IQ table was rebuilt (Mar 2025)
# def full_reload(spark):
#     df = spark.table(MART_SCORE_HISTORY)
#     write_data_to_db_env(df, "IQ_ScoreHistory", "prod", "/home/workbench", mode="overwrite")


def main(spark: SparkSession):
    home_path = "/home/workbench"
    environment = os.getenv("SQL_ENVIRONMENT", "dev")
    iq_table, proc = IQ_TABLE_MAP[MART_SCORE_HISTORY]

    last = last_loaded_run_date(spark, environment, home_path)
    print("IQ has score history up to", last)

    df = spark.sql(f"""
        SELECT cust_id, model_nm, round(score, 6) AS score, run_date
        FROM {MART_SCORE_HISTORY}
        WHERE run_date > '{last}'
    """).dropDuplicates(["cust_id", "model_nm", "run_date"])

    if df.rdd.isEmpty():
        print("nothing new to load")
        return 0

    new_dates = sorted(r[0] for r in df.select("run_date").distinct().take(100))
    print("new run_dates:", new_dates)
    if score_range_check(df):
        df = df.where(F.col("score").between(0, 1))
    per_model_counts(df)

    write_data_to_db_env(df.select(*IQ_SCORE_HISTORY_COLS), iq_table, environment, home_path, mode="append")
    execute_stored_proc_env(proc, environment, home_path)
    return len(new_dates)


if __name__ == "__main__":
    spark = generate_spark_instance(total_memory=60, total_vcpu=1)
    main(spark)
    spark.stop()
