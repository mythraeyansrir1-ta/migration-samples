"""Template for Python-staged sources: raw table partition -> stage table.

Subclasses implement ``to_stage``; the base class handles reading the raw
partition, splitting out rows with missing business keys, writing rejects and
the INSERT OVERWRITE into the stage table.
"""

from pyspark import StorageLevel
from pyspark.sql import functions as F

from synthmart.common.hive_utils import insert_overwrite
from synthmart.common.logging_utils import get_logger
from synthmart.ingestion.ingest_config import SOURCE_CONFIG
from synthmart.ingestion.rejected_records_writer import write_rejects

LOG = get_logger(__name__)


def key_filter_expr(key_cols):
    """SQL predicate that is true when every key column is present and non-blank."""
    return " AND ".join("(%s IS NOT NULL AND trim(%s) <> '')" % (c, c) for c in key_cols)


class BaseIngestor(object):
    source = None

    def __init__(self):
        cfg = SOURCE_CONFIG[self.source]
        self.raw_table = cfg["raw_table"]
        self.stage_table = cfg["stage_table"]
        self.key_cols = cfg["key_cols"]
        self.partition = cfg["partition"]

    def read_raw(self, spark, run_date):
        df = spark.table(self.raw_table)
        if self.partition:
            df = df.where(F.col(self.partition) == run_date)
        return df

    def split_valid(self, df):
        predicate = key_filter_expr(self.key_cols)
        return df.filter(predicate), df.filter("NOT (%s)" % predicate)

    def to_stage(self, df, run_date):
        raise NotImplementedError

    def ingest(self, spark, run_date, dry_run=False):
        raw = self.read_raw(spark, run_date)
        good, bad = self.split_valid(raw)
        staged = self.to_stage(good, run_date).persist(StorageLevel.MEMORY_AND_DISK)
        try:
            insert_overwrite(spark, staged, self.stage_table, dry_run=dry_run)
            write_rejects(spark, bad, self.source, run_date, "missing business key", dry_run=dry_run)
            if dry_run:
                return None
            rows = staged.count()
            LOG.info("%s: %d rows staged into %s", self.source, rows, self.stage_table)
            return rows
        finally:
            staged.unpersist()
