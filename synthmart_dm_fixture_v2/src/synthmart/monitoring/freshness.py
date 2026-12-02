import sys

from sparkprofile import generate_spark_instance
from synthmart.iq_pipelines.schema_constants import (
    MART_INSIGHTS_FEED, MART_NBS_RECOMMENDATIONS, MART_GREENPRINT_EXTRACT, MART_DEPOSIT_TRENDS,
)

# newest partition per mart must be within MAX_LAG_DAYS of the business date
TABLES = [MART_INSIGHTS_FEED, MART_NBS_RECOMMENDATIONS, MART_GREENPRINT_EXTRACT, MART_DEPOSIT_TRENDS]
MAX_LAG_DAYS = 3


def newest_partition(spark, table):
    rows = spark.sql("SHOW PARTITIONS " + table).collect()
    # rows look like business_date=2025-07-27
    vals = sorted(r[0].split("=", 1)[1] for r in rows)
    return vals[-1] if vals else None


def check(spark, business_date):
    import datetime
    bd = datetime.datetime.strptime(business_date, "%Y-%m-%d")
    stale = []
    for t in TABLES:
        p = newest_partition(spark, t)
        if p is None or (bd - datetime.datetime.strptime(p, "%Y-%m-%d")).days > MAX_LAG_DAYS:
            stale.append((t, p))
    print("stale tables:", stale)
    return stale


if __name__ == "__main__":
    spark = generate_spark_instance(total_memory=8, total_vcpu=1)
    check(spark, sys.argv[1] if len(sys.argv) > 1 else "2025-07-27")
    spark.stop()
