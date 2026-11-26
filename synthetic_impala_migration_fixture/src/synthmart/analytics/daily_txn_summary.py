"""Build synth_mart.agg_daily_txn_summary for one business date.

Aggregates the transaction fact by channel, transaction type and product family
and refreshes the partition in Impala afterwards.
"""

from pyspark.sql import functions as F

from synthmart.common import table_names as tn
from synthmart.common.hive_utils import insert_overwrite
from synthmart.common.impala_utils import impala_shell_cmd, refresh_statement, run_impala
from synthmart.common.job_base import run_job

JOB_NAME = "daily_txn_summary"
INPUTS = [tn.CORE_FACT_TRANSACTION, tn.CORE_DIM_ACCOUNT, tn.CORE_DIM_PRODUCT]
OUTPUTS = [tn.MART_AGG_DAILY_TXN_SUMMARY]

EXCLUDED_STATUSES = ("DECLINED", "CANCELLED")


def transform(fact, dim_account, dim_product, run_date):
    accounts = (dim_account.filter(F.col("is_current"))
                .select("account_sk", "product_code"))
    products = dim_product.select("product_code", "product_family")
    txns = (fact.filter(F.col("txn_date") == run_date)
            .filter(~F.col("status").isin(*EXCLUDED_STATUSES)))
    enriched = (txns.join(F.broadcast(accounts), "account_sk", "left")
                .join(F.broadcast(products), "product_code", "left")
                .withColumn("product_family", F.coalesce(F.col("product_family"), F.lit("UNKNOWN"))))
    return (enriched.groupBy("txn_date", "channel", "txn_type", "product_family")
            .agg(F.count(F.lit(1)).alias("txn_count"),
                 F.sum("amount_base").cast("decimal(22,2)").alias("amount_base_sum"),
                 F.countDistinct("customer_sk").alias("distinct_customers")))


def run(spark, run_date, dry_run=False):
    result = transform(spark.table(tn.CORE_FACT_TRANSACTION),
                       spark.table(tn.CORE_DIM_ACCOUNT),
                       spark.table(tn.CORE_DIM_PRODUCT),
                       run_date).coalesce(4)
    written = insert_overwrite(spark, result, tn.MART_AGG_DAILY_TXN_SUMMARY, dry_run=dry_run)
    stmt = refresh_statement(tn.MART_AGG_DAILY_TXN_SUMMARY, {"txn_date": run_date})
    run_impala(impala_shell_cmd(query=stmt), dry_run=dry_run)
    return None if dry_run else written.count()


if __name__ == "__main__":
    run_job(JOB_NAME, run, __doc__)
