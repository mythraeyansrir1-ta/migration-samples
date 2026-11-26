"""Account cohort study: share of each opening-month cohort still active.

Output is a small CSV under /data/curated/exports/cohorts used by the monthly pack.
"""

from pyspark.sql import functions as F

from synthmart.common import table_names as tn
from synthmart.common.date_utils import month_key
from synthmart.common.job_base import run_job
from synthmart.common.paths import export_path

JOB_NAME = "cohort_analysis"
INPUTS = [tn.CORE_DIM_ACCOUNT, tn.CORE_SNAP_ACCOUNT_DAILY]
OUTPUTS = ["/data/curated/exports/cohorts"]


def cohort_label(open_date):
    return month_key(open_date) if open_date else "UNKNOWN"


def retention_share(active, cohort_size):
    if not cohort_size:
        return 0.0
    return round(float(active) / cohort_size, 4)


def transform(dim_account, snapshot, run_date):
    cohorts = (dim_account.filter(F.col("is_current"))
               .withColumn("cohort_month", F.date_format("open_date", "yyyy-MM"))
               .select("account_sk", "cohort_month"))
    active = (snapshot.filter((F.col("snapshot_date") == run_date) & (F.col("status") == "ACTIVE"))
              .select("account_sk").withColumn("is_active", F.lit(1)))
    return (cohorts.join(active, "account_sk", "left")
            .groupBy("cohort_month")
            .agg(F.count(F.lit(1)).alias("cohort_size"),
                 F.sum(F.coalesce(F.col("is_active"), F.lit(0))).alias("active_accounts"))
            .withColumn("retention", F.round(F.col("active_accounts") / F.col("cohort_size"), 4))
            .withColumn("as_of_date", F.lit(run_date))
            .orderBy("cohort_month"))


def run(spark, run_date, dry_run=False):
    result = transform(spark.table(tn.CORE_DIM_ACCOUNT), spark.table(tn.CORE_SNAP_ACCOUNT_DAILY), run_date)
    if not dry_run:
        result.coalesce(1).write.mode("overwrite").option("header", "true").csv(export_path("cohorts", run_date))
    return None


if __name__ == "__main__":
    run_job(JOB_NAME, run, __doc__)
