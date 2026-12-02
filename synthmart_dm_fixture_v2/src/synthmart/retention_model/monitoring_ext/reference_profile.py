"""Profiles the training reference (synth_mart.cust_retention_traindata) as the baseline for drift."""
import os
import sys
import time
import datetime

import pyspark.sql.functions as F

try:
    # profiling bundle (see spark-defaults.conf); the python side is only installed on the workbench
    from whylogs_synth.app.session import WhyProfileSession
except ImportError:
    WhyProfileSession = None

from sparkprofile.create_spark_instance import generate_spark_instance
from lakeio.config import get_config
from lakeio.IO import set_data_config
from lakeio.vault import get_secret

pkg = "synthmart.retention_model.monitoring_ext"
DRY_RUN = os.getenv("DRY_RUN", "1") != "0"

DL_ENVIRONMENT = os.getenv("DL_ENVIRONMENT", "dev")
WORKBENCH_VAULT_KEY = os.getenv("WORKBENCH_VAULT_KEY", "CHANGE_ME")
USERNAME = os.getenv("USERNAME", "svc_synthmart_CHANGE_ME")


def get_api_key(cfg):
    return get_secret(USERNAME, folder=cfg["vault_folder"], dl_environment=DL_ENVIRONMENT,
                      api_key_env_variable=cfg.get("api_key_env_variable", "WORKBENCH_VAULT_KEY"))


def prepare(df, cfg, ref_date):
    # the training table has label instead of prediction and no business_date
    df = df.withColumnRenamed("label", "prediction (output)")
    df = df.withColumn("business_date", F.lit(ref_date).cast("timestamp"))
    df = df.drop(*[c for c in cfg["drop_columns"] if c in df.columns])
    return df


def main(ref_date):
    t0 = time.time()
    cfg = get_config(pkg, "config_monitoring.yaml")
    spark = generate_spark_instance(100, 5)
    load_data_from, get_table_partitions, get_table_name, get_table_type = set_data_config(spark, cfg)
    api_key = get_api_key(cfg)

    print("reference table:", get_table_name("reference"), get_table_type("reference"))
    df = prepare(load_data_from("reference"), cfg, ref_date)
    print(df.count(), len(df.columns))

    if WhyProfileSession is None:
        print("profiling library not installed, nothing to upload")
        return None
    session = WhyProfileSession(df, name="retention_model_reference", group_by_columns=[])
    session = session.withTimeColumn(cfg["time_column"])
    if DRY_RUN:
        print("DRY_RUN: would upload reference profile to", cfg["endpoint"], "model", cfg["reference_model_id"])
    else:
        session.log(org_id=cfg["org_id"], model_id=cfg["reference_model_id"], api_key=api_key)
    print("done in %.1f min" % ((time.time() - t0) / 60))
    return ref_date


if __name__ == "__main__":
    main("2025-08-01")
