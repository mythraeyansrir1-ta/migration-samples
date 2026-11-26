"""Register landing partitions on the synth_raw external tables.

Single-partition feeds get explicit ``ALTER TABLE ... ADD PARTITION`` statements
(fast, no full directory scan). Transactions have one sub-folder per batch, so
the table is repaired with MSCK REPAIR instead.
"""

from synthmart.common import table_names as tn
from synthmart.common.hive_utils import add_partition_sql, msck_repair
from synthmart.common.job_base import run_job
from synthmart.common.logging_utils import get_logger
from synthmart.common.paths import landing_path, partition_path

JOB_NAME = "partition_registrar"
INPUTS = ["/data/landing"]
OUTPUTS = [tn.RAW_ACCOUNTS, tn.RAW_CUSTOMERS, tn.RAW_APPLICATIONS, tn.RAW_FX_RATES,
           tn.RAW_INTERACTIONS, tn.RAW_TRANSACTIONS]

LOG = get_logger(__name__)

# raw table -> (landing folder, partition column)
DATE_PARTITIONED = (
    (tn.RAW_ACCOUNTS, "accounts", "load_date"),
    (tn.RAW_CUSTOMERS, "customers", "load_date"),
    (tn.RAW_APPLICATIONS, "applications", "load_date"),
    (tn.RAW_FX_RATES, "fx_rates", "load_date"),
    (tn.RAW_INTERACTIONS, "interactions", "event_date"),
)
REPAIRED_TABLES = (tn.RAW_TRANSACTIONS,)


def partition_statements(run_date):
    statements = []
    for table, folder, column in DATE_PARTITIONED:
        location = partition_path(landing_path(folder), **{column: run_date})
        statements.append(add_partition_sql(table, {column: run_date}, location))
    return statements


def run(spark, run_date, dry_run=False):
    statements = partition_statements(run_date)
    for stmt in statements:
        LOG.info(stmt)
        if not dry_run:
            spark.sql(stmt)
    if not dry_run:
        for table in REPAIRED_TABLES:
            msck_repair(spark, table)
    return len(statements)


if __name__ == "__main__":
    run_job(JOB_NAME, run, __doc__)
