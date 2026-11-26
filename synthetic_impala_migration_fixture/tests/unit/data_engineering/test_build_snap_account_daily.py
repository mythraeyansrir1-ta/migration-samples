import pytest

pytest.importorskip("pyspark")

from decimal import Decimal  # noqa: E402

from synthmart.common import table_names as tn  # noqa: E402
from synthmart.common.dataframe_utils import missing_columns  # noqa: E402
from synthmart.data_engineering import build_snap_account_daily as job  # noqa: E402


def test_next_dpd():
    assert job.next_dpd(None, True) == 1
    assert job.next_dpd(29, True) == 30
    assert job.next_dpd(45, False) == 0


def test_utilization():
    assert job.utilization(250, 1000) == 0.25
    assert job.utilization(10, 0) is None


def test_transform_carries_dpd_forward(spark, run_date):
    accounts = spark.createDataFrame(
        [(1, "A1", "C1", "P01", Decimal("1000.00"), "ACTIVE", True),
         (2, "A2", "C1", "P01", Decimal("500.00"), "FROZEN", True)],
        "account_sk bigint, account_id string, customer_id string, product_code string, "
        "credit_limit decimal(18,2), status string, is_current boolean")
    balances = spark.createDataFrame([("A1", Decimal("1200.00")), ("A2", Decimal("100.00"))],
                                     "account_id string, current_balance decimal(18,2)")
    products = spark.createDataFrame([("P01", 7)], "product_code string, product_sk bigint")
    customers = spark.createDataFrame([("C1", 9, True)], "customer_id string, customer_sk bigint, is_current boolean")
    previous = spark.createDataFrame([(1, 4)], "account_sk bigint, days_past_due int")
    out = job.transform(accounts, balances, products, customers, previous, run_date)
    assert missing_columns(out, tn.CORE_SNAP_ACCOUNT_DAILY) == []
    rows = {r.account_sk: r for r in out.collect()}
    assert rows[1].days_past_due == 5
    assert rows[1].utilization == 1.2
    assert rows[2].days_past_due == 1
    assert rows[2].snapshot_date == run_date
