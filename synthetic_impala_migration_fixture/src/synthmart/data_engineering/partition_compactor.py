"""Compact small files in large fact partitions.

Streaming-ish intraday batches leave hundreds of tiny Parquet files per
partition, which hurts Impala scans. The partition is read from its folder,
written to a checkpoint, and overwritten with a target file count.
"""

import math

from pyspark.sql import functions as F

from synthmart.common import table_names as tn
from synthmart.common.catalog_columns import HDFS_LOCATIONS
from synthmart.common.hdfs_utils import count_small_files
from synthmart.common.hive_utils import insert_overwrite
from synthmart.common.job_base import run_job
from synthmart.common.logging_utils import get_logger
from synthmart.common.paths import partition_path
from synthmart.data_engineering.scd2 import materialize

JOB_NAME = "partition_compactor"
INPUTS = [tn.CORE_FACT_TRANSACTION, tn.CORE_FACT_INTERACTION]
OUTPUTS = [tn.CORE_FACT_TRANSACTION, tn.CORE_FACT_INTERACTION]

LOG = get_logger(__name__)
COMPACT_TABLES = {tn.CORE_FACT_TRANSACTION: "txn_date", tn.CORE_FACT_INTERACTION: "event_date"}
TARGET_FILE_MB = 256
SMALL_FILE_RATIO = 0.5


def target_file_count(total_bytes, target_mb=TARGET_FILE_MB):
    return max(1, int(math.ceil(total_bytes / float(target_mb * 1024 * 1024))))


def needs_compaction(small, total, ratio=SMALL_FILE_RATIO):
    return total > 1 and float(small) / total >= ratio


def compact(spark, table, part_col, value, dry_run=False):
    path = partition_path(HDFS_LOCATIONS[table], **{part_col: value})
    small, total = count_small_files(spark, path)
    if not needs_compaction(small, total):
        return 0
    df = spark.read.parquet(path).withColumn(part_col, F.lit(value))
    size = spark._jvm.org.apache.hadoop.fs.FileSystem.get(spark._jsc.hadoopConfiguration()) \
        .getContentSummary(spark._jvm.org.apache.hadoop.fs.Path(path)).getLength()
    n = target_file_count(size)
    LOG.info("compacting %s %s=%s: %d files -> %d", table, part_col, value, total, n)
    if dry_run:
        return n
    df = materialize(spark, df.repartition(n), JOB_NAME)
    insert_overwrite(spark, df, table)
    return n


def run(spark, run_date, dry_run=False):
    return sum(compact(spark, t, c, run_date, dry_run) for t, c in COMPACT_TABLES.items())


if __name__ == "__main__":
    run_job(JOB_NAME, run, __doc__)
