import pytest

pytest.importorskip("pyspark")

from synthmart.common import table_names as tn  # noqa: E402
from synthmart.common.dataframe_utils import missing_columns  # noqa: E402
from synthmart.ingestion import ingest_accounts as job  # noqa: E402


def test_job_contract():
    assert job.INPUTS == [tn.RAW_ACCOUNTS]
    assert tn.STG_ACCOUNTS in job.OUTPUTS


@pytest.mark.parametrize("raw,expected", [("open", "ACTIVE"), (" Close ", "CLOSED"),
                                          ("charged off", "CHARGED_OFF"), (None, None)])
def test_normalize_status(raw, expected):
    assert job.normalize_status(raw) == expected


def test_transform_produces_stage_columns(spark, run_date):
    raw = spark.createDataFrame(
        [("A1", "C1", "P01", "B01", "2020-01-15", "", "open", "5000.00", "120.50", None)],
        "account_id string, customer_id string, product_code string, branch_code string, open_date string, "
        "close_date string, status string, credit_limit string, current_balance string, currency_code string")
    out = job.transform(raw, run_date)
    assert missing_columns(out, tn.STG_ACCOUNTS) == []
    row = out.collect()[0]
    assert row.status == "ACTIVE"
    assert row.currency_code == "USD"
    assert row.close_date is None
    assert row.load_date == run_date
