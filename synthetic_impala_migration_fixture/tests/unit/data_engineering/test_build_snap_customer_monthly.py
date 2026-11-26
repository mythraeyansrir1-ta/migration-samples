from decimal import Decimal

import pytest

pytest.importorskip("pyspark")

from synthmart.common import table_names as tn  # noqa: E402
from synthmart.common.dataframe_utils import missing_columns  # noqa: E402
from synthmart.data_engineering import build_snap_customer_monthly as job  # noqa: E402


def test_window_bounds():
    assert job.window_bounds("2024-03-31") == ("2024-03-01", "2024-03-31")


def test_skips_non_month_end():
    assert job.run(None, "2024-03-30") == 0


def test_transform(spark, run_date):
    accounts = spark.createDataFrame(
        [(1, "ACTIVE", Decimal("100.00"), Decimal("1000.00")), (1, "CLOSED", Decimal("0.00"), Decimal("500.00"))],
        "customer_sk bigint, status string, balance decimal(18,2), credit_limit decimal(18,2)")
    txns = spark.createDataFrame([(1, "T1", Decimal("10.00")), (1, "T2", Decimal("5.50"))],
                                 "customer_sk bigint, txn_id string, amount_base decimal(18,2)")
    inter = spark.createDataFrame([], "customer_sk bigint, interaction_id string")
    out = job.transform(accounts, txns, inter, run_date)
    assert missing_columns(out, tn.CORE_SNAP_CUSTOMER_MONTHLY) == []
    row = out.collect()[0]
    assert (row.active_accounts, row.txn_count_30d, row.interaction_count_30d) == (1, 2, 0)
    assert row.total_limit == Decimal("1500.00")
    assert row.snapshot_month == "2024-03"
