"""Daily marts built in Spark, plus the monthly Impala mart file.

m_daily_channel_kpi and m_risk_bands are written here. On month end the Impala SQL in
sql/marts/mart_monthly_impala.sql rebuilds m_monthly_product, m_app_funnel and the
m_customer_summary CTAS. Impala metadata is refreshed afterwards.
"""

from pyspark.sql import Window
from pyspark.sql import functions as F

from minimart.common import tables as tn
from minimart.common.settings import month_id
from minimart.common.spark_utils import get_spark
from minimart.common.sql_io import (compute_stats_sql, impala_cmd, insert_overwrite, job_args, refresh_sql,
                                    run_cmd, run_job)

JOB_NAME = "marts"
INPUTS = [tn.CORE_F_TXN, tn.CORE_S_ACCOUNT_DAILY, tn.CORE_D_PRODUCT, tn.FT_SCORE_OUTPUT]
OUTPUTS = [tn.MART_DAILY_CHANNEL_KPI, tn.MART_RISK_BANDS]

MONTHLY_SQL = "sql/marts/mart_monthly_impala.sql"
REFRESH_TABLES = [tn.MART_DAILY_CHANNEL_KPI, tn.MART_RISK_BANDS]


def monthly_variables(run_dt):
    return {"month_id": month_id(run_dt), "run_dt": run_dt}


def is_month_end(run_dt):
    import calendar
    y, m, d = (int(x) for x in run_dt.split("-"))
    return d == calendar.monthrange(y, m)[1]


def daily_channel_kpi(spark, run_dt):
    txn = spark.table(tn.CORE_F_TXN).filter(F.col("txn_dt") == run_dt)
    return (txn.groupBy("txn_dt", "channel", "txn_kind")
               .agg(F.count("*").alias("txn_cnt"),
                    F.sum("amt_usd").cast("decimal(22,2)").alias("amt_usd"),
                    F.countDistinct("cust_key").alias("customers")))


def risk_bands(spark, run_dt):
    latest = Window.partitionBy("cust_key").orderBy(F.desc("score_dt"), F.desc("scored_at"))
    scores = (spark.table(tn.FT_SCORE_OUTPUT).filter(F.col("score_dt") <= run_dt)
              .withColumn("_r", F.row_number().over(latest)).filter("_r = 1").select("cust_key", "band"))
    snap = spark.table(tn.CORE_S_ACCOUNT_DAILY).filter(F.col("snap_dt") == run_dt)
    prod = F.broadcast(spark.table(tn.CORE_D_PRODUCT).select("product_key", "family"))
    return (snap.join(prod, "product_key", "left").join(scores, "cust_key", "left")
                .fillna({"band": "UNSCORED", "family": "UNKNOWN"})
                .groupBy("family", "band")
                .agg(F.count("*").alias("accts"),
                     F.sum("balance_amt").cast("decimal(22,2)").alias("exposure"),
                     F.avg("utilisation").alias("avg_util"),
                     F.sum(F.when(F.col("dpd") >= 30, 1).otherwise(0)).cast("bigint").alias("dpd30_cnt"))
                .withColumn("snap_dt", F.lit(run_dt)))


def impala_followups(run_dt, dry_run=True):
    cmds = []
    if is_month_end(run_dt):
        cmds.append(impala_cmd(query_file=MONTHLY_SQL, variables=monthly_variables(run_dt)))
    stmts = [refresh_sql(t) for t in REFRESH_TABLES] + [compute_stats_sql(t, incremental=True) for t in REFRESH_TABLES]
    cmds.append(impala_cmd(query="; ".join(stmts)))
    return [run_cmd(c, dry_run) for c in cmds]


def run(spark, run_dt, dry_run=False):
    kpi = insert_overwrite(spark, daily_channel_kpi(spark, run_dt), tn.MART_DAILY_CHANNEL_KPI, dry_run)
    insert_overwrite(spark, risk_bands(spark, run_dt), tn.MART_RISK_BANDS, dry_run)
    impala_followups(run_dt, dry_run)
    return None if dry_run else kpi.count()


def main(argv=None):
    args = job_args(argv, __doc__)
    run_job(get_spark(JOB_NAME), JOB_NAME, args.run_dt, run, args.dry_run)


if __name__ == "__main__":
    main()
