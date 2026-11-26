"""Customer retention curves from the month-end customer snapshot."""

from pyspark.sql import functions as F

from synthmart.common import table_names as tn
from synthmart.common.date_utils import month_key
from synthmart.common.job_base import run_job
from synthmart.common.paths import export_path

JOB_NAME = "retention_curves"
INPUTS = [tn.CORE_SNAP_CUSTOMER_MONTHLY]
OUTPUTS = ["/data/curated/exports/retention_curves"]

MAX_MONTHS = 24


def survival_curve(active_counts):
    """[100, 80, 60] -> [1.0, 0.8, 0.6]; empty or zero start gives []."""
    if not active_counts or not active_counts[0]:
        return []
    start = float(active_counts[0])
    return [round(c / start, 4) for c in active_counts]


def churn_from_curve(curve):
    return [round(prev - cur, 4) for prev, cur in zip(curve, curve[1:])]


def transform(monthly, run_date, max_months=MAX_MONTHS):
    active = monthly.filter(F.col("active_accounts") > 0).select("customer_sk", "snapshot_month")
    first_seen = active.groupBy("customer_sk").agg(F.min("snapshot_month").alias("cohort_month"))
    to_month = lambda c: F.to_date(F.concat(F.col(c), F.lit("-01")))  # noqa: E731
    aged = (active.join(first_seen, "customer_sk")
            .withColumn("months_since_start",
                        F.months_between(to_month("snapshot_month"), to_month("cohort_month")).cast("int"))
            .filter((F.col("months_since_start") <= max_months) & (F.col("snapshot_month") <= month_key(run_date))))
    return (aged.groupBy("cohort_month", "months_since_start")
            .agg(F.countDistinct("customer_sk").alias("active_customers"))
            .orderBy("cohort_month", "months_since_start"))


def run(spark, run_date, dry_run=False):
    curves = transform(spark.table(tn.CORE_SNAP_CUSTOMER_MONTHLY), run_date).cache()
    try:
        if not dry_run:
            curves.coalesce(1).write.mode("overwrite").option("header", "true").csv(
                export_path("retention_curves", run_date))
        return curves.count()
    finally:
        curves.unpersist()


if __name__ == "__main__":
    run_job(JOB_NAME, run, __doc__)
