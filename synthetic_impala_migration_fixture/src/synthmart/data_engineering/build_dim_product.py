"""Build the type-1 product dimension from synth_stage.products_stg.

products_stg is loaded by sql/staging/stg_products_load.hql. Product keys are
kept stable across rebuilds by reusing the key already issued per product_code.
"""

from synthmart.common import table_names as tn
from synthmart.common.hive_utils import insert_overwrite
from synthmart.common.job_base import run_job
from synthmart.data_engineering.scd2 import materialize
from synthmart.data_engineering.surrogate_keys import assign_stable_keys

JOB_NAME = "build_dim_product"
INPUTS = [tn.STG_PRODUCTS, tn.CORE_DIM_PRODUCT]
OUTPUTS = [tn.CORE_DIM_PRODUCT]


def transform(existing, stage_df):
    return assign_stable_keys(existing, stage_df.dropDuplicates(["product_code"]), "product_code", "product_sk")


def run(spark, run_date, dry_run=False):
    result = transform(spark.table(tn.CORE_DIM_PRODUCT), spark.table(tn.STG_PRODUCTS))
    if not dry_run:
        result = materialize(spark, result, JOB_NAME)
    insert_overwrite(spark, result, tn.CORE_DIM_PRODUCT, dry_run=dry_run)
    return None if dry_run else result.count()


if __name__ == "__main__":
    run_job(JOB_NAME, run, __doc__)
