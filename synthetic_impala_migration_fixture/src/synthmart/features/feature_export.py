"""Export a feature snapshot as CSV for the model-validation team.

The extract is produced on the driver with pandas and pushed to
/data/curated/exports/feature_snapshots with ``hdfs dfs -put``.
"""

import os
import subprocess
import tempfile

from synthmart.common import table_names as tn
from synthmart.common.hdfs_utils import hdfs_cmd
from synthmart.common.job_base import run_job
from synthmart.features.feature_registry import MODEL_FEATURES

JOB_NAME = "feature_export"
INPUTS = [tn.FEAT_STORE_WIDE]
OUTPUTS = ["/data/curated/exports/feature_snapshots"]

EXPORT_DIR = "/data/curated/exports/feature_snapshots"


def export_file_name(run_date):
    return "feature_snapshot_%s.csv" % run_date.replace("-", "")


def put_cmd(local_file, run_date):
    return hdfs_cmd("-put", "-f", local_file, "%s/%s" % (EXPORT_DIR, export_file_name(run_date)))


def select_snapshot(pdf, run_date):
    cols = ["customer_sk"] + MODEL_FEATURES
    return pdf.loc[pdf["feature_date"] == run_date, cols].sort_values("customer_sk")


def run(spark, run_date, dry_run=False):
    pdf = spark.table(tn.FEAT_STORE_WIDE).toPandas()
    snapshot = select_snapshot(pdf, run_date)
    local_file = os.path.join(tempfile.gettempdir(), export_file_name(run_date))
    snapshot.to_csv(local_file, index=False)
    cmd = put_cmd(local_file, run_date)
    if not dry_run:
        subprocess.check_call(cmd)
    return len(snapshot)


if __name__ == "__main__":
    run_job(JOB_NAME, run, __doc__)
