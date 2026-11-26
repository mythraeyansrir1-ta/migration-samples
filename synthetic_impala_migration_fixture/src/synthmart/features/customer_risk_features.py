"""Customer risk features: bureau score, risk flags and a sparse feature map.

Joins the latest bureau delivery (synth_stage.bureau_scores_stg) to the current
customer dimension and adds utilization from the daily account snapshot.
"""

from pyspark.sql import functions as F

from synthmart.common import table_names as tn
from synthmart.common.dataframe_utils import dedupe_latest
from synthmart.common.hive_utils import insert_overwrite
from synthmart.common.job_base import run_job

JOB_NAME = "feat_customer_risk"
INPUTS = [tn.STG_BUREAU_SCORES, tn.CORE_DIM_CUSTOMER, tn.CORE_SNAP_ACCOUNT_DAILY]
OUTPUTS = [tn.FEAT_CUSTOMER_RISK]

HIGH_UTILIZATION = 0.9


def tenure_months_expr(first_seen_col, run_date):
    return F.floor(F.months_between(F.lit(run_date), F.col(first_seen_col))).cast("int")


def transform(bureau, customers, snap, run_date):
    latest_bureau = dedupe_latest(bureau.filter(F.col("report_date") <= run_date), ["customer_id"], "report_date")
    tenure = customers.groupBy("customer_id").agg(F.min("effective_from").alias("first_seen"))
    current = customers.filter("is_current").select("customer_sk", "customer_id")
    util = (snap.filter(F.col("snapshot_date") == run_date)
            .groupBy("customer_sk")
            .agg((F.sum("balance") / F.sum("credit_limit")).cast("double").alias("utilization")))
    base = (current.join(F.broadcast(tenure), "customer_id")
            .join(latest_bureau, "customer_id", "left")
            .join(util, "customer_sk", "left"))
    flags = F.array_union(
        F.coalesce(F.col("delinquency_flags"), F.array().cast("array<string>")),
        F.array(*[F.when(cond, F.lit(name)) for name, cond in (
            ("HIGH_UTILIZATION", F.col("utilization") >= HIGH_UTILIZATION),
            ("MANY_INQUIRIES", F.col("inquiry_count_6m") >= 4),
            ("NO_BUREAU_RECORD", F.col("bureau_score").isNull()),
        )]))
    feature_vector = F.create_map(
        F.lit("bureau_score"), F.col("bureau_score").cast("double"),
        F.lit("inquiry_count_6m"), F.col("inquiry_count_6m").cast("double"),
        F.lit("utilization"), F.col("utilization"),
    )
    return base.select(
        "customer_sk", "bureau_score", "score_band",
        # array_except drops the NULL placeholders left by the un-matched WHEN branches
        F.array_except(flags, F.array(F.lit(None).cast("string"))).alias("risk_flags"),
        feature_vector.alias("feature_vector"),
        tenure_months_expr("first_seen", run_date).alias("tenure_months"),
        F.lit(run_date).alias("feature_date"),
    )


def run(spark, run_date, dry_run=False):
    out = transform(spark.table(tn.STG_BUREAU_SCORES), spark.table(tn.CORE_DIM_CUSTOMER),
                    spark.table(tn.CORE_SNAP_ACCOUNT_DAILY), run_date)
    insert_overwrite(spark, out, tn.FEAT_CUSTOMER_RISK, dry_run=dry_run)


if __name__ == "__main__":
    run_job(JOB_NAME, run, __doc__)
