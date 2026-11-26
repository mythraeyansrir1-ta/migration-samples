import pytest

pytest.importorskip("pyspark")

from synthmart.common import table_names as tn  # noqa: E402
from synthmart.common.catalog_columns import column_names  # noqa: E402
from synthmart.data_engineering import build_dim_account as job  # noqa: E402


def test_balances_are_not_tracked():
    assert "current_balance" not in job.TRACKED_COLS
    assert set(job.TRACKED_COLS) <= set(column_names(tn.CORE_DIM_ACCOUNT))


def test_job_contract():
    assert job.INPUTS == [tn.STG_ACCOUNTS, tn.CORE_DIM_ACCOUNT]
    assert job.OUTPUTS == [tn.CORE_DIM_ACCOUNT]


def test_prepare_incoming_selects_key_and_hash(spark):
    stage = spark.createDataFrame(
        [("A1", "C1", "P01", "B01", None, None, "ACTIVE", None, "USD", None)],
        "account_id string, customer_id string, product_code string, branch_code string, open_date date, "
        "close_date date, status string, credit_limit decimal(18,2), currency_code string, "
        "current_balance decimal(18,2)")
    out = job.prepare_incoming(stage)
    assert out.columns == ["account_id"] + job.TRACKED_COLS + ["record_hash"]
