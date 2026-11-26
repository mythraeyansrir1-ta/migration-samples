"""Build synth_core.fact_interaction from staged interaction events."""

from pyspark.sql import functions as F

from synthmart.common import table_names as tn
from synthmart.common.hive_utils import insert_overwrite
from synthmart.common.job_base import run_job

JOB_NAME = "build_fact_interaction"
INPUTS = [tn.STG_INTERACTIONS, tn.CORE_DIM_CUSTOMER]
OUTPUTS = [tn.CORE_FACT_INTERACTION]


def transform(events, customers):
    cust = customers.filter("is_current").select("customer_id", "customer_sk")
    return (events.join(cust, "customer_id", "left")
                  .filter(F.col("customer_sk").isNotNull())
                  .drop("customer_id"))


def run(spark, run_date, dry_run=False):
    events = spark.table(tn.STG_INTERACTIONS).where(F.col("event_date") == run_date)
    fact = transform(events, spark.table(tn.CORE_DIM_CUSTOMER)).coalesce(8)
    insert_overwrite(spark, fact, tn.CORE_FACT_INTERACTION, dry_run=dry_run)
    return None if dry_run else fact.count()


if __name__ == "__main__":
    run_job(JOB_NAME, run, __doc__)
