"""Profile a landing partition: row count and null rate per column.

All columns are aggregated in a single pass; the one-row result is collected
to the driver and logged so operators can compare deliveries day to day.
"""

from pyspark.sql import functions as F

from synthmart.common import table_names as tn
from synthmart.common.job_base import run_job
from synthmart.common.logging_utils import get_logger

JOB_NAME = "landing_profiler"
INPUTS = [tn.RAW_ACCOUNTS, tn.RAW_CUSTOMERS, tn.RAW_TRANSACTIONS]
OUTPUTS = []

LOG = get_logger(__name__)
PROFILED = ((tn.RAW_ACCOUNTS, "load_date"), (tn.RAW_CUSTOMERS, "load_date"), (tn.RAW_TRANSACTIONS, "load_date"))


def profile(df):
    data_cols = [c for c in df.columns if c not in ("load_date", "batch_id")]
    aggs = [F.count(F.lit(1)).alias("_rows")]
    aggs += [F.sum(F.when(F.col(c).isNull(), 1).otherwise(0)).alias(c) for c in data_cols]
    row = df.agg(*aggs).collect()[0].asDict()
    rows = row.pop("_rows")
    return rows, {c: (float(n) / rows if rows else 0.0) for c, n in row.items()}


def format_profile(table, rows, null_rates, threshold=0.05):
    flagged = ["%s=%.1f%%" % (c, r * 100) for c, r in sorted(null_rates.items()) if r > threshold]
    return "%s rows=%d high-null=[%s]" % (table, rows, ", ".join(flagged))


def run(spark, run_date, dry_run=False):
    total = 0
    for table, part_col in PROFILED:
        rows, rates = profile(spark.table(table).where(F.col(part_col) == run_date))
        LOG.info(format_profile(table, rows, rates))
        total += rows
    return total


if __name__ == "__main__":
    run_job(JOB_NAME, run, __doc__)
