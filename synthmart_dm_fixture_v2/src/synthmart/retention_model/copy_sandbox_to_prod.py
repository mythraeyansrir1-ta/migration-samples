import os
import sys
import time

from sparkprofile.create_spark_instance import generate_spark_instance
from hive_apply import apply_hive
from hive_apply.orchestrator import get_datalake_env
from lakeio.config import get_schema
from lakeio.file_system import copy_last_partition, copy_table_and_data
from synthmart.retention_model.Utils.maximum_date import get_max_date

schema_pkg = "synthmart.retention_model"

# One-time copy of the retention tables from the sandbox schema to prod, used when the model
# was promoted (first prod run had no history). Only copies when prod is empty.

FINAL_TABLE = "synth_mart.cust_retention_scoring"
SHAP_TABLE = "synth_mart.cust_retention_score_shap"
SANDBOX_FINAL = "synth_sandbox.cust_retention_scoring"
SANDBOX_SHAP = "synth_sandbox.cust_retention_score_shap"


def main(env):
    spark = generate_spark_instance(100, 1)
    print("env:", env)
    try:
        max_score = get_max_date(spark, FINAL_TABLE)
        max_shap = get_max_date(spark, SHAP_TABLE)
        print("prod already loaded:", max_score, max_shap)
    except:
        t0 = time.time()
        copy_last_partition(spark, src_tbl=SANDBOX_FINAL, tgt_tbl=FINAL_TABLE,
                            partition_column="business_date", mode="overwrite")
        if os.getenv("DRY_RUN", "1") != "0":
            print("DRY_RUN: DROP TABLE IF EXISTS " + SHAP_TABLE + " PURGE")
        else:
            spark.sql("DROP TABLE IF EXISTS " + SHAP_TABLE + " PURGE")
        copy_table_and_data(spark, SANDBOX_SHAP, SHAP_TABLE, location="/tables/SYNTH_MART/cust_retention_score_shap")
        print("copied sandbox -> prod in %.0fs" % (time.time() - t0))

    # sanity check, both tables should now have a latest partition
    for tbl in [FINAL_TABLE, SHAP_TABLE]:
        try:
            print(tbl, "max business_date:", get_max_date(spark, tbl))
        except Exception as e:
            print(tbl, "still empty:", e)

    # old version copied every partition of the final table too
    # copy_table_and_data(spark, SANDBOX_FINAL, FINAL_TABLE, location="/tables/SYNTH_MART/cust_retention_scoring")


if __name__ == "__main__":
    schema_config = get_schema(schema_pkg, "scoreschema.yml")
    env = get_datalake_env(return_test_as_dr=True)
    apply_hive(schema_config, env)
    main(env)
