"""Stage transactions from pipe-delimited landing files.

Each load_date folder holds several batch_id sub-folders. Files are parsed
with ``sc.textFile`` because ragged rows make the CSV reader drop whole files.
Rows are re-partitioned by business date (txn_date) and batch_id with a
dynamic-partition INSERT OVERWRITE into synth_stage.transactions_stg.
"""

from pyspark.sql import functions as F

from synthmart.common import table_names as tn
from synthmart.common.catalog_columns import column_names
from synthmart.common.hdfs_utils import list_dir
from synthmart.common.hive_utils import insert_overwrite
from synthmart.common.job_base import run_job
from synthmart.common.paths import landing_path
from synthmart.common.rdd_helpers import parse_delimited
from synthmart.ingestion.rejected_records_writer import write_rejects

JOB_NAME = "ingest_transactions"
INPUTS = ["/data/landing/transactions"]
OUTPUTS = [tn.STG_TRANSACTIONS, tn.STG_REJECTED_RECORDS]

RAW_FIELDS = column_names(tn.RAW_TRANSACTIONS, include_partitions=False)
SEP = "|"


def batch_id_from_path(path):
    """'.../load_date=2024-03-31/batch_id=b02' -> 'b02' (None if absent)."""
    for segment in path.rstrip("/").split("/"):
        if segment.startswith("batch_id="):
            return segment.split("=", 1)[1]
    return None


def parse_batch(sc, path, batch_id):
    n_fields = len(RAW_FIELDS)
    pairs = sc.textFile(path).map(lambda line: (line, parse_delimited(line, SEP, n_fields)))
    good = pairs.filter(lambda p: p[1] is not None).map(lambda p: p[1] + (batch_id,))
    bad = pairs.filter(lambda p: p[1] is None).map(lambda p: (p[0], batch_id))
    return good, bad


def transform(parsed_df):
    return (parsed_df
            .withColumn("txn_ts", F.to_timestamp("txn_ts", "yyyy-MM-dd HH:mm:ss"))
            .withColumn("amount", F.col("amount").cast("decimal(18,2)"))
            .withColumn("currency_code", F.upper("currency_code"))
            .withColumn("channel", F.upper(F.trim("channel")))
            .withColumn("txn_type", F.upper(F.trim("txn_type")))
            .withColumn("status", F.upper(F.trim("status")))
            .withColumn("ingest_ts", F.current_timestamp())
            .withColumn("txn_date", F.date_format("txn_ts", "yyyy-MM-dd"))
            .filter(F.col("txn_date").isNotNull()))


def run(spark, run_date, dry_run=False):
    sc = spark.sparkContext
    base = landing_path("transactions", run_date)
    goods, bads = [], []
    for batch_path in list_dir(spark, base):
        batch_id = batch_id_from_path(batch_path)
        if batch_id is None:
            continue
        good, bad = parse_batch(sc, batch_path, batch_id)
        goods.append(good)
        bads.append(bad)
    if not goods:
        return 0
    parsed = spark.createDataFrame(sc.union(goods), RAW_FIELDS + ["batch_id"])
    staged = transform(parsed).cache()
    insert_overwrite(spark, staged, tn.STG_TRANSACTIONS, dry_run=dry_run)
    rejected = spark.createDataFrame(sc.union(bads), ["line", "batch_id"])
    write_rejects(spark, rejected, "transactions", run_date, "field count mismatch", dry_run=dry_run)
    rows = None if dry_run else staged.count()
    staged.unpersist()
    return rows


if __name__ == "__main__":
    run_job(JOB_NAME, run, __doc__)
