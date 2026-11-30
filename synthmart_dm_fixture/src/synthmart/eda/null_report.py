import os, sys

from pyspark.sql import DataFrame as DF, SparkSession
import pyspark.sql.functions as F
from pyspark.sql.types import NumericType

from sparkprofile import generate_spark_instance


# null / NaN rates per column for one table partition
DEFAULT_TABLE = "SYNTH_MART.mart_nbs_recommendations"
WARN_RATE = 0.05


def null_counts(df: DF) -> dict:
    exprs = []
    for c in df.columns:
        cond = F.col(c).isNull()
        if isinstance(df.schema[c].dataType, NumericType):
            cond = cond | F.isnan(F.col(c))
        exprs.append(F.sum(F.when(cond, 1).otherwise(0)).alias(c))
    row = df.agg(*exprs).collect()[0]
    return row.asDict()


def null_rates(df: DF) -> dict:
    total = df.count()
    if total == 0:
        return {}
    return {c: round(float(n) / total, 4) for c, n in null_counts(df).items()}


def worst_columns(rates: dict, n: int = 5) -> list:
    # the n columns with the highest null rate
    return sorted(rates.items(), key=lambda kv: kv[1], reverse=True)[:n]


def save_report(rates: dict, path: str) -> str:
    import csv
    with open(path, "w") as fh:
        w = csv.writer(fh)
        w.writerow(["column", "null_rate"])
        for c, r in sorted(rates.items()):
            w.writerow([c, r])
    return path


def report(spark: SparkSession, table: str, part_col: str, part_val: str) -> dict:
    df = spark.sql(f"SELECT * FROM {table} WHERE {part_col} = '{part_val}'")
    rates = null_rates(df)
    for c, r in sorted(rates.items(), key=lambda kv: -kv[1]):
        flag = "  <-- WARN" if r > WARN_RATE else ""
        print("%-30s %.4f%s" % (c, r, flag))
    return rates


if __name__ == "__main__":
    spark = generate_spark_instance(total_memory=20, total_vcpu=2)
    tbl = sys.argv[1] if len(sys.argv) > 1 else DEFAULT_TABLE
    report(spark, tbl, "run_date", sys.argv[2] if len(sys.argv) > 2 else "2025-07-27")
    spark.stop()
