"""Build synth_core.fact_application from staged applications."""

from pyspark.sql import functions as F

from synthmart.common import table_names as tn
from synthmart.common.hive_utils import insert_overwrite
from synthmart.common.job_base import run_job

JOB_NAME = "build_fact_application"
INPUTS = [tn.STG_APPLICATIONS, tn.CORE_DIM_CUSTOMER, tn.CORE_DIM_PRODUCT]
OUTPUTS = [tn.CORE_FACT_APPLICATION]


def decision_hours(submitted_epoch, decided_epoch):
    if submitted_epoch is None or decided_epoch is None:
        return None
    return round((decided_epoch - submitted_epoch) / 3600.0, 2)


def transform(apps, customers, products):
    cust = customers.filter("is_current").select("customer_id", "customer_sk")
    prod = products.select("product_code", "product_sk")
    hours = (F.unix_timestamp("decision_ts") - F.unix_timestamp("submitted_ts")) / F.lit(3600.0)
    return (apps.join(cust, "customer_id", "left")
                .join(F.broadcast(prod), "product_code", "left")
                .withColumn("decision_hours", F.round(hours, 2))
                .withColumn("application_date", F.date_format("submitted_ts", "yyyy-MM-dd")))


def run(spark, run_date, dry_run=False):
    apps = spark.table(tn.STG_APPLICATIONS).where(F.col("load_date") == run_date)
    fact = transform(apps, spark.table(tn.CORE_DIM_CUSTOMER), spark.table(tn.CORE_DIM_PRODUCT))
    insert_overwrite(spark, fact, tn.CORE_FACT_APPLICATION, dry_run=dry_run)
    return None if dry_run else fact.count()


if __name__ == "__main__":
    run_job(JOB_NAME, run, __doc__)
