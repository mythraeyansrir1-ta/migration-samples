"""One-off backfill: uploads every scoring partition between backfill_start and backfill_end."""
import os
import sys
import time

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


def prepare(df, cfg):
    df = df.withColumnRenamed("prediction", "prediction (output)")
    df = df.withColumnRenamed("prob1", "pred_proba (output)")
    df = df.withColumn("business_date", F.col("business_date").cast("timestamp"))
    df = df.drop(*cfg["drop_columns"])
    return df


def main(start=None, end=None):
    cfg = get_config(pkg, "config_monitoring.yaml")
    start = start or cfg["backfill_start"]
    end = end or cfg["backfill_end"]
    spark = generate_spark_instance(100, 5)
    load_data_from, get_table_partitions, get_table_name, get_table_type = set_data_config(spark, cfg)
    api_key = get_api_key(cfg)

    partitions = sorted(p.split("=")[1] for p in get_table_partitions("score"))
    partitions = [p for p in partitions if start <= p <= end]
    print("backfilling", len(partitions), "partitions:", partitions)

    for part in partitions:
        t0 = time.time()
        df = prepare(load_data_from("score").filter(F.col("business_date") == part), cfg)
        if WhyProfileSession is None:
            print("profiling library not installed, skipping", part)
            continue
        session = WhyProfileSession(df, name="retention_model", group_by_columns=cfg["group_by_columns"])
        session = session.withTimeColumn(cfg["time_column"])
        if DRY_RUN:
            print("DRY_RUN: would upload profile for", part, "to", cfg["endpoint"])
        else:
            session.log(org_id=cfg["org_id"], model_id=cfg["model_id"], api_key=api_key)
        print(part, "done in %.0fs" % (time.time() - t0))
    return partitions


if __name__ == "__main__":
    main("2025-01-31", "2025-06-30")
