import pytest

from synthmart.common import hive_utils as hu
from synthmart.common import table_names as tn
from synthmart.common.catalog_columns import column_names


class RecordingSpark(object):
    def __init__(self, rows=None):
        self.statements = []
        self._rows = rows or []

    def sql(self, stmt):
        self.statements.append(stmt)
        rows = self._rows

        class _Result(object):
            def collect(self):
                return rows
        return _Result()


def test_partition_sql_helpers():
    spec = {"load_date": "2024-03-31", "batch_id": "b01"}
    assert hu.partition_spec_sql(spec) == "load_date='2024-03-31', batch_id='b01'"
    assert hu.add_partition_sql(tn.RAW_TRANSACTIONS, spec, "/data/landing/transactions/x") == (
        "ALTER TABLE synth_raw.transactions_raw ADD IF NOT EXISTS PARTITION "
        "(load_date='2024-03-31', batch_id='b01') LOCATION '/data/landing/transactions/x'")
    assert hu.drop_partition_sql(tn.CORE_FACT_TRANSACTION, {"txn_date": "2023-01-01"}).endswith("PURGE")
    assert hu.compute_stats_sql(tn.CORE_DIM_DATE) == "ANALYZE TABLE synth_core.dim_date COMPUTE STATISTICS"


def test_msck_and_dynamic_partition_settings_issue_sql():
    spark = RecordingSpark()
    hu.enable_dynamic_partitions(spark)
    hu.msck_repair(spark, tn.RAW_ACCOUNTS)
    assert spark.statements == [
        "SET hive.exec.dynamic.partition=true",
        "SET hive.exec.dynamic.partition.mode=nonstrict",
        "MSCK REPAIR TABLE synth_raw.accounts_raw",
    ]


def test_latest_partition_parses_show_partitions():
    rows = [("snapshot_date=2024-03-30",), ("snapshot_date=2024-03-31",), ("snapshot_date=2024-02-29",)]
    assert hu.latest_partition(RecordingSpark(rows), tn.CORE_SNAP_ACCOUNT_DAILY) == "2024-03-31"
    assert hu.latest_partition(RecordingSpark([]), tn.CORE_SNAP_ACCOUNT_DAILY) is None
    assert hu.latest_partition(None, tn.CORE_DIM_DATE) is None  # not partitioned: no SQL issued


def test_insert_overwrite_dry_run_reorders_to_catalog(spark):
    cols = column_names(tn.AUDIT_ROW_COUNT_RECONCILIATION)
    shuffled = list(reversed(cols))
    df = spark.createDataFrame([tuple("x" for _ in shuffled)], shuffled)
    out = hu.insert_overwrite(spark, df, tn.AUDIT_ROW_COUNT_RECONCILIATION, dry_run=True)
    assert out.columns == cols


def test_insert_overwrite_fails_fast_on_missing_column(spark):
    df = spark.createDataFrame([("a",)], ["source_table"])
    with pytest.raises(Exception):
        hu.insert_overwrite(spark, df, tn.AUDIT_ROW_COUNT_RECONCILIATION, dry_run=True)
