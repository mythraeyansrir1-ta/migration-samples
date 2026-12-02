# One-time cleanup: drop the retention scoring partition that was written with the
# stale model object (scored with model_rfc2025-05-25 instead of model_rfc2025-07-27).
# Ran once in prod, kept for audit.
#
# usage (edge node): spark-submit --master yarn --deploy-mode client run_delete_retention_scoring_partition_one_time.py prod
import sys
import os, time

from pyspark import SparkContext
from pyspark.sql import SQLContext


# Creating variables
ENV = sys.argv[1] if len(sys.argv) > 1 else "dev"
DRY_RUN = os.getenv("DRY_RUN", "1") != "0"

FINAL_TABLE = "synth_mart.cust_retention_scoring"
BAD_DATES = ["2025-06-30"]
# the shap rows for the same run were overwritten by the rerun, nothing to drop there
# SHAP_TABLE = "synth_mart.cust_retention_score_shap"


def drop_partitions(sqlContext, table, dates):
    dropped = 0
    for d in dates:
        stmt = f"ALTER TABLE {table} DROP IF EXISTS PARTITION (business_date='{d}') PURGE"
        print(stmt)
        if not DRY_RUN:
            sqlContext.sql(stmt)
        dropped += 1
    return dropped


def remaining(sqlContext, table):
    parts = sqlContext.sql("SHOW PARTITIONS " + table).take(5000)
    left = [p[0] for p in parts if any(d in p[0] for d in BAD_DATES)]
    print(table, "bad partitions remaining:", len(left))
    return left


if __name__ == "__main__":
    t0 = time.time()
    sc = SparkContext.getOrCreate()
    sqlContext = SQLContext(sc)
    print("env:", ENV, "dry run:", DRY_RUN)

    n = drop_partitions(sqlContext, FINAL_TABLE, BAD_DATES)
    print("dropped", n, "partitions from", FINAL_TABLE)
    remaining(sqlContext, FINAL_TABLE)

    print("eeeee done in %.0fs" % (time.time() - t0))
    sc.stop()
