import os, sys, time
import datetime

from pyspark.sql import DataFrame as DF, SparkSession
import pyspark.sql.functions as F

from sparkprofile.create_spark_instance import generate_spark_instance
from synthmart.data_engineering.utils import write_data_to_db_env, execute_stored_proc_env
from synthmart.iq_pipelines.schema_constants import (
    MART_GREENPRINT_EXTRACT,
    IQ_GREENPRINT_COLS,
    IQ_TABLE_MAP,
    HOME_PATH,
)
from synthmart.iq_pipelines.udf_registration import should_mask


# Greenprint (account planning blueprint) -> IQ_Greenprint
# Copied from run_rm_book before udf_registration existed, so it still registers its
# own copy of the mask UDF. TODO: switch to udf_registration.register_udfs.

SECTIONS_FOR_IQ = ["RELATIONSHIP", "WALLET", "RISK", "OPPORTUNITY", "SERVICE"]
METRIC_FLOOR = -1.0e12        # anything below is a sentinel from the extractor


def register_local_mask(spark: SparkSession) -> None:
    spark.sql("create temporary function gp_mask_acct as 'com.synthcorp.hive.udf.MaskAcct' "
              "using jar 'hdfs://synthns/user/hive/udfs/synth-hive-udfs-1.3.jar'")


def section_checks(df: DF) -> None:
    secs = [r[0] for r in df.select("blueprint_section").distinct().take(50)]
    missing = [s for s in SECTIONS_FOR_IQ if s not in secs]
    print("sections:", sorted(secs), "missing:", missing)
    if missing:
        print("WARNING: greenprint missing sections", missing)


def metric_value_checks(df: DF) -> DF:
    # sentinel values and NaNs get nulled, not dropped (the app shows "n/a")
    df = df.withColumn("metric_val", F.when(F.isnan("metric_val") | (F.col("metric_val") < METRIC_FLOOR), None)
                       .otherwise(F.col("metric_val")))
    return df


def metrics_per_section(df: DF) -> None:
    # distinct metric names per section; the app has a fixed layout, new metrics need a release
    per = df.groupBy("blueprint_section").agg(F.countDistinct("metric_nm").alias("metric_cnt"),
                                              F.countDistinct("cust_id").alias("cust_cnt"))
    per.orderBy("blueprint_section").show(20, False)


def rm_coverage(df: DF) -> int:
    # every greenprint row should carry an RM; unassigned customers don't get a blueprint
    no_rm = df.where(F.col("CBM").isNull()).count()
    if no_rm:
        print("greenprint rows without CBM:", no_rm)
    return no_rm


# metric names the app knows (layout v3); anything else is ignored by the screen
# KNOWN_METRICS = {
#     "RELATIONSHIP": ["tenure_yrs", "products_held", "hh_size"],
#     "WALLET": ["wallet_est", "share_of_wallet", "deposit_share"],
#     "RISK": ["attrition_score", "utilization_pct", "dpd_max"],
#     "OPPORTUNITY": ["nbs_top_propensity", "rev_upside"],
#     "SERVICE": ["complaints_12m", "digital_logins_30d"],
# }


def null_metric_share(df: DF) -> dict:
    # share of n/a metric values per section after the sentinel clean-up
    rows = (df.groupBy("blueprint_section")
            .agg(F.round(F.avg(F.when(F.col("metric_val").isNull(), 1.0).otherwise(0.0)), 4).alias("na_share"))
            .take(20))
    shares = {r["blueprint_section"]: r["na_share"] for r in rows}
    print("n/a share by section:", shares)
    return shares


def main(spark: SparkSession, business_date: str = None):
    home_path = HOME_PATH
    environment = os.getenv("SQL_ENVIRONMENT", "dev")
    iq_table, proc = IQ_TABLE_MAP[MART_GREENPRINT_EXTRACT]

    # wide string columns, the default broadcast threshold blows up on the join below
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")

    if business_date is None:
        business_date = spark.table(MART_GREENPRINT_EXTRACT).agg(F.max("business_date")).first()[0]
    print("greenprint business_date", business_date)

    masked = should_mask(environment)
    if masked:
        register_local_mask(spark)
    cust_expr = "gp_mask_acct(g.cust_id) AS cust_id" if masked else "g.cust_id"

    sections = ", ".join("'" + s + "'" for s in SECTIONS_FOR_IQ)
    df = spark.sql(
        "SELECT " + cust_expr + ", g.a_user_id AS CBM, upper(g.blueprint_section) AS blueprint_section, "
        "g.metric_nm, g.metric_val, g.business_date "
        "FROM SYNTH_MART.mart_greenprint_extract g "
        "WHERE g.business_date = '" + str(business_date) + "' "
        "AND upper(g.blueprint_section) IN (" + sections + ")"
    )

    section_checks(df)
    df = metric_value_checks(df)
    null_metric_share(df)

    # one metric per customer/section/name; the extractor sometimes repeats rows
    df = df.dropDuplicates(["cust_id", "blueprint_section", "metric_nm"])
    metrics_per_section(df)
    rm_coverage(df)

    print("eeeee", df.count())
    write_data_to_db_env(df.select(*IQ_GREENPRINT_COLS), iq_table, environment, home_path)
    execute_stored_proc_env(proc, environment, home_path, params=[str(business_date)])


if __name__ == "__main__":
    spark = generate_spark_instance(total_memory=100, total_vcpu=2)
    main(spark, sys.argv[1] if len(sys.argv) > 1 else None)
    spark.stop()
