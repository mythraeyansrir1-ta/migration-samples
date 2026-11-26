"""Nightly extract that feeds the BI dashboard server.

The dashboard tool reads one CSV per night, so the whole customer_360 table is
pulled to the driver, enriched with pandas and written out, then pushed to the
export area with ``hdfs dfs -put``.
"""

import os

from synthmart.common import table_names as tn
from synthmart.common.hdfs_utils import hdfs_cmd
from synthmart.common.job_base import run_job
from synthmart.common.paths import export_path

JOB_NAME = "dashboard_extract"
INPUTS = [tn.MART_CUSTOMER_360]
OUTPUTS = ["/data/curated/exports/dashboard"]

LOCAL_DIR = os.environ.get("SYNTH_DASHBOARD_LOCAL_DIR", "/var/tmp/synthmart_dashboard")


def balance_tier(balance):
    if balance is None:
        return "NONE"
    balance = float(balance)
    if balance >= 50000:
        return "PLATINUM"
    if balance >= 10000:
        return "GOLD"
    if balance > 0:
        return "STANDARD"
    return "NONE"


def enrich(pdf):
    pdf["balance_tier"] = pdf["total_balance"].map(balance_tier)
    pdf["products_held"] = pdf["products_held"].map(lambda xs: "|".join(xs) if xs is not None else "")
    return pdf


def run(spark, run_date, dry_run=False):
    pdf = spark.table(tn.MART_CUSTOMER_360).toPandas()
    pdf = enrich(pdf)
    local_file = os.path.join(LOCAL_DIR, "customer_360_%s.csv" % run_date)
    if dry_run:
        return len(pdf)
    if not os.path.isdir(LOCAL_DIR):
        os.makedirs(LOCAL_DIR)
    pdf.to_csv(local_file, index=False)
    import subprocess
    subprocess.check_call(hdfs_cmd("-mkdir", "-p", export_path("dashboard", run_date)))
    subprocess.check_call(hdfs_cmd("-put", "-f", local_file, export_path("dashboard", run_date)))
    return len(pdf)


if __name__ == "__main__":
    run_job(JOB_NAME, run, __doc__)
