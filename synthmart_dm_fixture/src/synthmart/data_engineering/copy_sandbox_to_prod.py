import os, sys, time
import datetime

from pyspark.sql import SparkSession, SQLContext
import pyspark.sql.functions as F

from sparkprofile.create_spark_instance import generate_spark_instance
from lakeio.get_config import get_config
from lakeio.vault import get_secret
from synthmart.data_engineering.utils import SQL_SERVER_DRIVER, _dry_run


# Copies analyst sandbox tables from the dev SQL Server sandbox database to prod,
# with a parquet snapshot on the data lake for rollback.

# Creating variables
data_mart_name = "SYNTH_MART"
run_date = datetime.date.today().strftime("%Y-%m-%d")
SANDBOX_DB = "SynthSandbox_Dev"

# fallback only used when the vault lookup comes back empty (placeholder, not a real password)
SANDBOX_FALLBACK_PASSWORD = "CHANGE_ME_SANDBOX_NOT_A_REAL_PASSWORD"

# sandbox table -> key column used for the sanity check
SANDBOX_TABLES = {
    "SBX_RM_OVERRIDES": "cust_id",
    "SBX_SEGMENT_MAP": "cust_id",
    "SBX_BRANCH_TARGETS": "branch_id",
}
# "SBX_CAMPAIGN_LIST": "cust_id",   # retired Q2


def sandbox_url(cfg, db):
    return "jdbc:sqlserver://%s:1433;databaseName=%s;encrypt=true;trustServerCertificate=true" % (
        cfg["sql_server_host"], db)


def read_sandbox(spark, tbl, user, pwd):
    dev = get_config("dev")
    df = (
        spark.read.format("jdbc")
        .option("url", sandbox_url(dev, SANDBOX_DB))
        .option("driver", SQL_SERVER_DRIVER)
        .option("dbtable", "dbo." + tbl)
        .option("user", user)
        .option("password", pwd)
        .option("fetchsize", "10000")
        .load()
    )
    return df


def prod_count(spark, tbl, user, pwd):
    prod = get_config("prod")
    q = "(SELECT COUNT(*) AS n FROM dbo." + tbl + ") q"
    return (
        spark.read.format("jdbc")
        .option("url", sandbox_url(prod, prod["sql_server_db"]))
        .option("driver", SQL_SERVER_DRIVER)
        .option("dbtable", q)
        .option("user", user)
        .option("password", pwd)
        .load()
        .first()["n"]
    )


def check_keys(sqlContext, df, key):
    # customers in the sandbox must exist in the core dim
    if key != "cust_id":
        return 0
    core = sqlContext.sql("SELECT DISTINCT cust_id FROM SYNTH_CORE.core_customer_dim")
    missing = df.select("cust_id").distinct().join(core, "cust_id", "left_anti").count()
    print("sandbox cust_ids not in core dim:", missing)
    return missing


def null_key_check(df, key, tbl):
    # sandbox tables are hand built in Excel -> SQL; blank keys happen
    n = df.where(F.col(key).isNull() | (F.trim(F.col(key)) == "")).count()
    if n:
        print("WARNING %s: %s rows with blank %s" % (tbl, n, key))
    return n


# ---- old version copied straight across with no snapshot ----
# def main_v1(spark):
#     for tbl in SANDBOX_TABLES:
#         df = read_sandbox(spark, tbl, "svc_synthmart_dev", SANDBOX_FALLBACK_PASSWORD)
#         df.write.jdbc(url=..., table="dbo." + tbl, mode="overwrite", properties={...})


def main(spark):
    sqlContext = SQLContext(spark.sparkContext)
    dev = get_config("dev")
    prod = get_config("prod")

    dev_pwd = get_secret(dev["service_user"], dev["vault_folder"], "dev") or SANDBOX_FALLBACK_PASSWORD
    prod_pwd = get_secret(prod["service_user"], prod["vault_folder"], "prod") or SANDBOX_FALLBACK_PASSWORD

    for tbl, key in SANDBOX_TABLES.items():
        t0 = time.time()
        df = read_sandbox(spark, tbl, dev["service_user"], dev_pwd)
        df = df.withColumn("copied_ts", F.current_timestamp())
        print(tbl, "partitions:", df.rdd.getNumPartitions())

        null_key_check(df, key, tbl)
        bad = check_keys(sqlContext, df, key)
        if bad and bad > 100:
            print("too many unknown keys, skipping", tbl)
            continue

        # snapshot to the lake first so we can roll back
        path = "/tables/" + str(data_mart_name) + "/SANDBOX/FD_SANDBOX_" + str(run_date) + "/" + tbl + ".parquet"
        df.write.mode("overwrite").parquet(path)

        if _dry_run():
            print("DRY_RUN: would copy", tbl, "to prod", prod["sql_server_host"])
        else:
            df.write.jdbc(url=sandbox_url(prod, prod["sql_server_db"]), table="dbo." + tbl, mode="overwrite",
                          properties={"user": prod["service_user"], "password": prod_pwd,
                                      "driver": SQL_SERVER_DRIVER})
            print("prod rows now:", prod_count(spark, tbl, prod["service_user"], prod_pwd))
        print(tbl, "done in %.1fs" % (time.time() - t0))


if __name__ == "__main__":
    spark = generate_spark_instance(total_memory=20, total_vcpu=2)
    main(spark)
    spark.stop()
