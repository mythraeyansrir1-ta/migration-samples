"""Rebuild the merchant dimension from synth_stage.merchants_stg (full refresh)."""

from itertools import chain

from pyspark.sql import functions as F

from synthmart.common import table_names as tn
from synthmart.common.constants import MERCHANT_CATEGORY_GROUPS
from synthmart.common.hive_utils import insert_overwrite
from synthmart.common.job_base import run_job
from synthmart.data_engineering.surrogate_keys import assign_fast_keys

JOB_NAME = "build_dim_merchant"
INPUTS = [tn.STG_MERCHANTS]
OUTPUTS = [tn.CORE_DIM_MERCHANT]

DEFAULT_GROUP = "OTHER"


def category_group(category_code):
    return MERCHANT_CATEGORY_GROUPS.get(category_code, DEFAULT_GROUP)


def transform(stage_df):
    mapping = F.create_map(*[F.lit(x) for x in chain(*MERCHANT_CATEGORY_GROUPS.items())])
    df = (stage_df.dropDuplicates(["merchant_id"])
          .withColumn("merchant_name", F.trim("merchant_name"))
          .withColumn("category_group", F.coalesce(mapping[F.col("category_code")], F.lit(DEFAULT_GROUP))))
    return assign_fast_keys(df, "merchant_sk", offset=1)


def run(spark, run_date, dry_run=False):
    result = transform(spark.table(tn.STG_MERCHANTS))
    insert_overwrite(spark, result, tn.CORE_DIM_MERCHANT, dry_run=dry_run)
    return None if dry_run else result.count()


if __name__ == "__main__":
    run_job(JOB_NAME, run, __doc__)
