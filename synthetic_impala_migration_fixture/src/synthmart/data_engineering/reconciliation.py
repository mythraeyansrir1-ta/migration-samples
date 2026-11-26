"""Row-count reconciliation between stage and core fact partitions.

Results are appended to synth_audit.row_count_reconciliation. Stage tables
can hold the same business key in several batches, so the source side counts
distinct keys.
"""

from pyspark.sql import functions as F

from synthmart.common import table_names as tn
from synthmart.common.hive_utils import append_into
from synthmart.common.job_base import run_job

JOB_NAME = "reconciliation"
INPUTS = [tn.STG_TRANSACTIONS, tn.CORE_FACT_TRANSACTION, tn.STG_APPLICATIONS, tn.CORE_FACT_APPLICATION,
          tn.STG_INTERACTIONS, tn.CORE_FACT_INTERACTION]
OUTPUTS = [tn.AUDIT_ROW_COUNT_RECONCILIATION]

# (source table, source partition col, key, target table, target partition col)
RECON_PAIRS = (
    (tn.STG_TRANSACTIONS, "txn_date", "txn_id", tn.CORE_FACT_TRANSACTION, "txn_date"),
    (tn.STG_APPLICATIONS, "load_date", "application_id", tn.CORE_FACT_APPLICATION, "application_date"),
    (tn.STG_INTERACTIONS, "event_date", "interaction_id", tn.CORE_FACT_INTERACTION, "event_date"),
)
TOLERANCE_PCT = 0.5


def recon_status(source_rows, target_rows, tolerance_pct=TOLERANCE_PCT):
    if source_rows == target_rows:
        return "MATCH"
    if source_rows == 0:
        return "MISMATCH"
    diff_pct = abs(source_rows - target_rows) * 100.0 / source_rows
    return "WITHIN_TOLERANCE" if diff_pct <= tolerance_pct else "MISMATCH"


def recon_row(source_table, target_table, partition_value, source_rows, target_rows, run_date):
    return (source_table, target_table, partition_value, int(source_rows), int(target_rows),
            int(source_rows - target_rows), recon_status(source_rows, target_rows), run_date)


def collect_counts(spark, run_date):
    rows = []
    for src, src_col, key, tgt, tgt_col in RECON_PAIRS:
        src_n = spark.table(src).where(F.col(src_col) == run_date).select(key).distinct().count()
        tgt_n = spark.table(tgt).where(F.col(tgt_col) == run_date).count()
        rows.append(recon_row(src, tgt, run_date, src_n, tgt_n, run_date))
    return rows


def run(spark, run_date, dry_run=False):
    rows = collect_counts(spark, run_date)
    df = spark.createDataFrame(rows, ["source_table", "target_table", "partition_value", "source_rows",
                                      "target_rows", "diff", "status", "run_date"])
    append_into(spark, df, tn.AUDIT_ROW_COUNT_RECONCILIATION, dry_run=dry_run)
    return len(rows)


if __name__ == "__main__":
    run_job(JOB_NAME, run, __doc__)
