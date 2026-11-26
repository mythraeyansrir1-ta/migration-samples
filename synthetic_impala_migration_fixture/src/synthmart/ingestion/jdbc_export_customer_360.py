"""Push synth_mart.customer_360 to the reporting database over JDBC.

SQL Server has no array type, so ``products_held`` is flattened to a
comma-separated string before the write.
"""

from pyspark.sql import functions as F

from synthmart.common import table_names as tn
from synthmart.common.jdbc_utils import write_jdbc
from synthmart.common.job_base import run_job

JOB_NAME = "jdbc_export_customer_360"
INPUTS = [tn.MART_CUSTOMER_360]
OUTPUTS = []

REPORTING_TABLE = "dbo.customer_360_snapshot"
WRITE_PARTITIONS = 8


def transform(df, run_date):
    return (df
            .withColumn("products_held", F.concat_ws(",", F.col("products_held")))
            .withColumn("total_balance", F.col("total_balance").cast("double"))
            .withColumn("snapshot_date", F.lit(run_date).cast("date")))


def run(spark, run_date, dry_run=False):
    out = transform(spark.table(tn.MART_CUSTOMER_360), run_date).repartition(WRITE_PARTITIONS)
    if dry_run:
        return None
    write_jdbc(out, "reporting", REPORTING_TABLE, mode="overwrite", batch_size=10000)
    return out.count()


if __name__ == "__main__":
    run_job(JOB_NAME, run, __doc__)
