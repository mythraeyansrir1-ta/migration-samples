"""Extract merchant and branch reference data from the operations database.

Reads over JDBC and writes delimited text into the landing folders that the
synth_raw.merchants_raw (tab-separated) and synth_raw.branches_raw (CSV with a
header) external tables sit on.
"""

from synthmart.common.job_base import run_job
from synthmart.common.jdbc_utils import JDBC_URLS, jdbc_properties
from synthmart.common.secrets import is_placeholder

JOB_NAME = "jdbc_extract_ops_db"
INPUTS = []
OUTPUTS = ["/data/landing/merchants", "/data/landing/branches"]

SOURCE_TABLES = ("ops.merchant", "ops.branch")
OPS_DB_USER = "svc_synth_extract"
_FALLBACK_PASSWORD = "CHANGE_ME_ops_pw_2019"

MERCHANT_QUERY = ("(SELECT merchant_id, merchant_name, category_code, city, region, "
                  "CAST(onboard_date AS VARCHAR(10)) AS onboard_date "
                  "FROM ops.merchant WHERE updated_at < DATE '%s' + 1) m")
BRANCH_QUERY = ("(SELECT branch_code, branch_name, region, CAST(opened_date AS VARCHAR(10)) AS opened_date "
                "FROM ops.branch WHERE is_deleted = false) b")


def connection_properties():
    props = jdbc_properties("ops")
    if is_placeholder(props["user"]):
        props["user"] = OPS_DB_USER
    if is_placeholder(props["password"]):
        props["password"] = _FALLBACK_PASSWORD
    return props


def merchant_query(run_date):
    return MERCHANT_QUERY % run_date


def extract(spark, query, num_partitions=4):
    return spark.read.jdbc(JDBC_URLS["ops"], query, properties=connection_properties()).repartition(num_partitions)


def run(spark, run_date, dry_run=False):
    merchants = extract(spark, merchant_query(run_date))
    branches = extract(spark, BRANCH_QUERY, num_partitions=1)
    if dry_run:
        return None
    merchants.coalesce(1).write.mode("overwrite").option("sep", "\t").csv("/data/landing/merchants")
    branches.coalesce(1).write.mode("overwrite").option("header", "true").csv("/data/landing/branches")
    return merchants.count() + branches.count()


if __name__ == "__main__":
    run_job(JOB_NAME, run, __doc__)
