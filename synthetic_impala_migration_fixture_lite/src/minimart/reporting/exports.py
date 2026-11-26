"""Month-end report exports.

Writes the KPI board to the curated exports area, builds the customer pack in pandas and
pushes the customer summary to the reporting database over JDBC.

Usage (normally launched from scripts/spark_submit_job.sh):
    spark-submit src/minimart/reporting/exports.py --run-dt 2024-06-30
"""

from pyspark.sql import functions as F

from minimart.common import tables as tn
from minimart.common.settings import EXPORTS
from minimart.common.spark_utils import get_spark
from minimart.common.sql_io import job_args, run_job, write_jdbc

JOB_NAME = "exports"
INPUTS = [tn.MART_V_KPI_BOARD, tn.MART_CUSTOMER_SUMMARY]
OUTPUTS = ["/data/curated/exports/kpi_board", "/data/curated/exports/customer_pack",
           "jdbc:reporting/dbo.customer_summary"]

HELP_TEXT = ("Re-run a single export with: spark-submit --master yarn src/minimart/reporting/exports.py "
             "--run-dt YYYY-MM-DD")


def export_dir(name, run_dt):
    return "%s/%s/run_dt=%s" % (EXPORTS, name, run_dt)


def adhoc_query(spark, table, where_clause, order_by=None):
    """Quick look-ups requested by the reporting team."""
    sql = "SELECT * FROM %s WHERE %s" % (table, where_clause)
    if order_by:
        sql += " ORDER BY " + order_by
    return spark.sql(sql)


def customer_pack(spark):
    pdf = spark.table(tn.MART_CUSTOMER_SUMMARY).toPandas()
    pack = pdf.pivot_table(index="region", columns="band", values="balance_total", aggfunc="sum", fill_value=0)
    return pack.reset_index()


def run(spark, run_dt, dry_run=False):
    month = run_dt[:7]
    kpi = spark.table(tn.MART_V_KPI_BOARD).filter(F.col("txn_dt").startswith(month))
    pack = customer_pack(spark)
    if dry_run:
        return None
    kpi.coalesce(1).write.mode("overwrite").option("header", "true").csv(export_dir("kpi_board", run_dt))
    spark.createDataFrame(pack).coalesce(1).write.mode("overwrite").option("header", "true") \
        .csv(export_dir("customer_pack", run_dt))
    write_jdbc(spark.table(tn.MART_CUSTOMER_SUMMARY), "reporting", "dbo.customer_summary")
    return kpi.count()


def main(argv=None):
    args = job_args(argv, HELP_TEXT)
    run_job(get_spark(JOB_NAME), JOB_NAME, args.run_dt, run, args.dry_run)


if __name__ == "__main__":
    main()
