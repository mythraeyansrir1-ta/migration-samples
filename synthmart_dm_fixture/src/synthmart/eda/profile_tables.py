import os, sys, time
import pandas as pd

from pyspark.sql import DataFrame as DF, SparkSession
import pyspark.sql.functions as F

from sparkprofile import generate_spark_instance
from synthmart.iq_pipelines.schema_constants import MART_INSIGHTS_FEED, MART_NBS_RECOMMENDATIONS


# quick profile of the downstream marts (row counts, partitions, describe())
# run by hand from the workbench, output goes to output/eda/

TABLES = [
    MART_INSIGHTS_FEED,
    MART_NBS_RECOMMENDATIONS,
    "SYNTH_MART.mart_deposit_trends",
]
OUT_DIR = "output/eda"
SAMPLE_FRACTION = 0.05


def profile(spark: SparkSession, tables: list = None) -> pd.DataFrame:
    tables = tables or TABLES
    rows = []
    for t in tables:
        df = spark.table(t).sample(False, SAMPLE_FRACTION, seed=7).cache()
        print(t, "columns:", len(df.columns))
        df.printSchema()
        n = df.count()
        parts = df.rdd.getNumPartitions()
        ncust = spark.sql(f"SELECT count(DISTINCT cust_id) AS n FROM {t}").first()["n"]
        rows.append({"table": t, "sample_rows": n, "partitions": parts, "distinct_cust": ncust})
        df.unpersist()
    return pd.DataFrame(rows)


def describe_numeric(spark: SparkSession, table: str) -> pd.DataFrame:
    df = spark.table(table)
    num = [c for c, t in df.dtypes if t in ("double", "float", "int", "smallint", "tinyint", "bigint")
           or t.startswith("decimal")]
    pdf = df.select(*num).describe().toPandas()
    return pdf


def partition_counts(spark: SparkSession, table: str, part_col: str = "business_date") -> None:
    # rows per partition, newest first (spot missing days)
    (spark.table(table).groupBy(part_col).count()
     .orderBy(F.col(part_col).desc())
     .show(15, False))


# TABLES_OLD = ["SYNTH_MART.mart_customer_summary", "SYNTH_MART.mart_rm_book"]
# SAMPLE_FRACTION = 0.20   # too slow on the insight feed


def main(spark: SparkSession):
    if not os.path.exists(OUT_DIR):
        os.makedirs(OUT_DIR)
    summary = profile(spark)
    print(summary.to_string(index=False))
    summary.to_csv(os.path.join(OUT_DIR, "table_profile.csv"), index=False)
    for t in TABLES:
        d = describe_numeric(spark, t)
        d.to_csv(os.path.join(OUT_DIR, t.replace(".", "__") + "_describe.csv"), index=False)
    partition_counts(spark, MART_INSIGHTS_FEED)
    partition_counts(spark, MART_NBS_RECOMMENDATIONS, "run_date")
    # print("eeeee")


if __name__ == "__main__":
    spark = generate_spark_instance(total_memory=20, total_vcpu=2)
    main(spark)
    spark.stop()
