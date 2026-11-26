"""Export mart partitions to single CSV files for downstream file transfer."""

from pyspark.sql import functions as F

from synthmart.common import table_names as tn
from synthmart.common.job_base import run_job
from synthmart.common.paths import export_path

JOB_NAME = "csv_exporter"
INPUTS = [tn.MART_COLLECTIONS_WATCHLIST, tn.MART_RISK_PORTFOLIO_SUMMARY]
OUTPUTS = ["/data/curated/exports/collections_watchlist", "/data/curated/exports/risk_portfolio_summary"]

EXPORTS = {
    tn.MART_COLLECTIONS_WATCHLIST: ("collections_watchlist", "snapshot_date"),
    tn.MART_RISK_PORTFOLIO_SUMMARY: ("risk_portfolio_summary", "snapshot_date"),
}


def export_name(table):
    return EXPORTS[table][0]


def prepare(df, partition_col, partition_value):
    """Filter one partition and stringify decimals so CSV consumers see plain numbers."""
    out = df.filter(F.col(partition_col) == partition_value)
    for name, dtype in out.dtypes:
        if dtype.startswith("decimal"):
            out = out.withColumn(name, F.col(name).cast("string"))
    return out


def export_table(spark, table, run_date, dry_run=False):
    name, partition_col = EXPORTS[table]
    df = prepare(spark.table(table), partition_col, run_date)
    target = export_path(name, run_date)
    if not dry_run:
        (df.coalesce(1).write.mode("overwrite")
         .option("header", "true").option("quoteAll", "true").csv(target))
    return target


def run(spark, run_date, dry_run=False):
    return len([export_table(spark, t, run_date, dry_run) for t in EXPORTS])


if __name__ == "__main__":
    run_job(JOB_NAME, run, __doc__)
