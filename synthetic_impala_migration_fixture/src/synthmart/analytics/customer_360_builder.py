"""Rebuild synth_mart.customer_360 (one row per current customer).

Pulls together the current customer view, latest account snapshot, velocity
features, latest risk score and last interaction. The table is not
partitioned, so the whole table is overwritten each night.
"""

from pyspark.sql import Window
from pyspark.sql import functions as F

from synthmart.common import table_names as tn
from synthmart.common.date_utils import lookback
from synthmart.common.hive_utils import insert_overwrite
from synthmart.common.impala_utils import impala_shell_cmd, invalidate_metadata_statement, run_impala
from synthmart.common.job_base import run_job

JOB_NAME = "customer_360_builder"
INPUTS = [tn.CORE_VW_CUSTOMER_CURRENT, tn.CORE_SNAP_ACCOUNT_DAILY, tn.FEAT_TXN_VELOCITY,
          tn.FEAT_MODEL_SCORES, tn.CORE_FACT_INTERACTION, tn.CORE_DIM_PRODUCT,
          tn.CORE_BRIDGE_CUSTOMER_ACCOUNT]
OUTPUTS = [tn.MART_CUSTOMER_360]

RISK_MODEL = "risk_pd"


def latest_scores(scores, model_name=RISK_MODEL):
    w = Window.partitionBy("customer_sk").orderBy(F.col("score_date").desc(), F.col("scored_ts").desc())
    return (scores.filter(F.col("model_name") == model_name)
            .withColumn("_rn", F.row_number().over(w)).filter("_rn = 1")
            .select("customer_sk", F.col("score").alias("latest_risk_score"),
                    F.col("score_band").alias("risk_band")))


def transform(customers, snapshot, velocity, scores, interactions, products, bridge, run_date):
    snap = snapshot.filter(F.col("snapshot_date") == run_date)
    balances = (snap.groupBy("customer_sk")
                .agg(F.sum(F.when(F.col("status") == "ACTIVE", 1).otherwise(0)).cast("int").alias("active_accounts"),
                     F.sum("balance").cast("decimal(18,2)").alias("total_balance")))
    held = (bridge.filter(F.col("valid_to").isNull())
            .join(snap.select("account_sk", "product_sk"), "account_sk")
            .join(products.select("product_sk", "product_name"), "product_sk")
            .groupBy("customer_sk").agg(F.sort_array(F.collect_set("product_name")).alias("products_held")))
    vel = velocity.filter(F.col("feature_date") == run_date).select("customer_sk", "txn_count_30d")
    last_touch = (interactions.filter(F.col("event_date") >= lookback(run_date, 365))
                  .groupBy("customer_sk").agg(F.max("event_ts").alias("last_interaction_ts")))
    return (customers.select("customer_sk", "customer_id", "segment", "region")
            .join(balances, "customer_sk", "left")
            .join(vel, "customer_sk", "left")
            .join(latest_scores(scores), "customer_sk", "left")
            .join(last_touch, "customer_sk", "left")
            .join(held, "customer_sk", "left")
            .fillna({"active_accounts": 0, "txn_count_30d": 0}))


def run(spark, run_date, dry_run=False):
    snapshot = spark.table(tn.CORE_SNAP_ACCOUNT_DAILY).persist()
    try:
        result = transform(spark.table(tn.CORE_VW_CUSTOMER_CURRENT), snapshot,
                           spark.table(tn.FEAT_TXN_VELOCITY), spark.table(tn.FEAT_MODEL_SCORES),
                           spark.table(tn.CORE_FACT_INTERACTION), spark.table(tn.CORE_DIM_PRODUCT),
                           spark.table(tn.CORE_BRIDGE_CUSTOMER_ACCOUNT), run_date)
        written = insert_overwrite(spark, result.repartition(32, "customer_sk"), tn.MART_CUSTOMER_360,
                                   dry_run=dry_run)
    finally:
        snapshot.unpersist()
    run_impala(impala_shell_cmd(query=invalidate_metadata_statement(tn.MART_CUSTOMER_360)), dry_run=dry_run)
    return None if dry_run else written.count()


if __name__ == "__main__":
    run_job(JOB_NAME, run, __doc__)
