"""Build synth_core.dim_branch directly from the raw branch reference file."""

from pyspark.sql import Window
from pyspark.sql import functions as F

from synthmart.common import table_names as tn
from synthmart.common.hive_utils import insert_overwrite
from synthmart.common.job_base import run_job

JOB_NAME = "build_dim_branch"
INPUTS = [tn.RAW_BRANCHES]
OUTPUTS = [tn.CORE_DIM_BRANCH]


def transform(raw_df):
    return (raw_df
            .filter(F.col("branch_code").isNotNull())
            .withColumn("branch_code", F.upper(F.trim("branch_code")))
            .dropDuplicates(["branch_code"])
            .withColumn("region", F.upper(F.trim("region")))
            .withColumn("opened_date", F.to_date("opened_date", "yyyy-MM-dd"))
            .withColumn("branch_sk", F.row_number().over(Window.orderBy("branch_code")).cast("int")))


def run(spark, run_date, dry_run=False):
    result = transform(spark.table(tn.RAW_BRANCHES))
    insert_overwrite(spark, result, tn.CORE_DIM_BRANCH, dry_run=dry_run)
    return None if dry_run else result.count()


if __name__ == "__main__":
    run_job(JOB_NAME, run, __doc__)
