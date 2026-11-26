"""Application history features over a 180-day lookback."""

from pyspark.sql import Window
from pyspark.sql import functions as F

from synthmart.common import table_names as tn
from synthmart.common.date_utils import lookback
from synthmart.common.hive_utils import insert_overwrite
from synthmart.common.job_base import run_job

JOB_NAME = "feat_application_profile"
INPUTS = [tn.CORE_FACT_APPLICATION]
OUTPUTS = [tn.FEAT_APPLICATION_PROFILE]

LOOKBACK_DAYS = 180


def transform(apps, run_date):
    start = lookback(run_date, LOOKBACK_DAYS - 1)
    recent = apps.filter(F.col("application_date").between(start, run_date))
    latest = Window.partitionBy("customer_sk").orderBy(F.col("application_date").desc(),
                                                       F.col("application_id").desc())
    last_channel = (recent.withColumn("rn", F.row_number().over(latest)).filter("rn = 1")
                    .select("customer_sk", F.col("channel").alias("last_application_channel")))
    agg = recent.groupBy("customer_sk").agg(
        F.count("*").cast("int").alias("applications_180d"),
        F.sum(F.when(F.col("decision") == "DECLINED", 1).otherwise(0)).cast("int").alias("declines_180d"),
        F.avg(F.col("requested_amount").cast("double")).alias("avg_requested_amount"),
    )
    return (agg.join(last_channel, "customer_sk", "left")
               .withColumn("feature_date", F.lit(run_date)))


def run(spark, run_date, dry_run=False):
    apps = spark.table(tn.CORE_FACT_APPLICATION)
    insert_overwrite(spark, transform(apps, run_date), tn.FEAT_APPLICATION_PROFILE, dry_run=dry_run)


if __name__ == "__main__":
    run_job(JOB_NAME, run, __doc__)
