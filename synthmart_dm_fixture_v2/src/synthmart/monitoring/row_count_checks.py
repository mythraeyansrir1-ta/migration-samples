import os, sys

from pyspark.sql import SparkSession
import pyspark.sql.functions as F

from sparkprofile import generate_spark_instance
from synthmart.iq_pipelines.schema_constants import AUD_ROW_COUNTS, ROW_COUNT_TOLERANCE


# table -> (partition column, minimum rows)
CHECKS = {
    "SYNTH_MART.mart_insights_feed": ("business_date", 1000),
    "SYNTH_MART.mart_nbs_recommendations": ("run_date", 5000),
}


def previous_count(spark, table, part_val):
    # last count recorded by reconciliation for an earlier date
    row = (spark.table(AUD_ROW_COUNTS)
           .where((F.col("table_nm") == table) & (F.col("business_date") < part_val))
           .orderBy(F.col("business_date").desc()).limit(1).collect())
    return row[0]["row_cnt"] if row else None


def run_checks(spark: SparkSession, part_val: str) -> list:
    failures = []
    for table, (pcol, min_rows) in CHECKS.items():
        if pcol not in spark.table(table).columns:
            print("skip", table, "no column", pcol)
            continue
        n = spark.sql(f"SELECT count(*) AS n FROM {table} WHERE {pcol} = '{part_val}'").first()["n"]
        prev = previous_count(spark, table, part_val)
        print(table, part_val, n, "prev", prev)
        if n < min_rows:
            failures.append((table, "below minimum %s" % min_rows))
        elif prev and abs(n - prev) > ROW_COUNT_TOLERANCE * prev:
            failures.append((table, "moved more than %d%% vs previous" % int(ROW_COUNT_TOLERANCE * 100)))
    return failures


if __name__ == "__main__":
    spark = generate_spark_instance(total_memory=10, total_vcpu=1)
    bad = run_checks(spark, sys.argv[1] if len(sys.argv) > 1 else "2025-07-27")
    print("failures:", bad)
    spark.stop()
    sys.exit(1 if bad else 0)
