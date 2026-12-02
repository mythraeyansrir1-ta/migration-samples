import time
import datetime

from pyspark.sql import SparkSession


def _run_with_retry(spark, query, retries=3):
    # the metastore on the edge cluster drops connections under load; retry socket timeouts only
    for attempt in range(1, retries + 1):
        try:
            return spark.sql(query).collect()[0][0]
        except Exception as e:
            if "SocketTimeoutException" in str(e) and attempt < retries:
                print("SocketTimeoutException, retry " + str(attempt) + " in " + str(30 * attempt) + " seconds")
                time.sleep(30 * attempt)
            else:
                raise


def recent_date(table, datestring, samedayinc="<="):
    """Most recent ods_business_dt of a snapshot table on or before datestring (looks back 10 days, then 20, ...)."""
    spark = SparkSession.builder.getOrCreate()
    i = 10
    max_business_date = None
    while max_business_date is None:
        query = f"""select max(ods_business_dt) as max_dt from (select max(ods_business_dt) as ods_business_dt from {table}
                    where ods_business_dt >= date_sub('{datestring}', {i}) and ods_business_dt {samedayinc} '{datestring}') t"""
        max_business_date = _run_with_retry(spark, query)
        datestring = (datetime.datetime.strptime(str(datestring)[:10], "%Y-%m-%d") - datetime.timedelta(days=i)).strftime("%Y-%m-%d")
        i += 10
        if i == 60:
            break
    return max_business_date


def max_date(table):
    spark = SparkSession.builder.getOrCreate()
    return spark.sql(f"select max(ods_business_dt) from {table}").collect()[0][0]


def get_max_date(spark, table, col="business_date"):
    # raises when the table is empty (copy_sandbox_to_prod relies on that)
    max_dt = spark.sql(f"select max({col}) as max_dt from {table}").collect()[0][0]
    if max_dt is None:
        raise ValueError(table + " has no data")
    return str(max_dt)


def grab_max_partition(spark, table, col="business_date"):
    """Latest partition value from SHOW PARTITIONS (cheaper than max() on the big tables)."""
    parts = spark.sql(f"show partitions {table}").collect()
    values = []
    for p in parts:
        for kv in p[0].split("/"):
            if kv.startswith(col + "="):
                values.append(kv.split("=", 1)[1])
    return max(values) if values else None


if __name__ == "__main__":
    print(recent_date("synth_raw_ref.ref_acct_h", "2025-01-01", "<"))
