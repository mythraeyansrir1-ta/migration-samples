import pytest

pytest.importorskip("pyspark")

from synthmart.common import table_names as tn  # noqa: E402
from synthmart.data_engineering import late_arriving_handler as job  # noqa: E402


def test_window_dates_exclude_run_date():
    dates = job.window_dates("2024-03-31", days=3)
    assert dates == ["2024-03-28", "2024-03-29", "2024-03-30"]


def test_default_window_length():
    assert len(job.window_dates("2024-03-31")) == job.LOOKBACK_DAYS


def test_contract():
    assert job.INPUTS == [tn.STG_TRANSACTIONS]
    assert job.OUTPUTS == [tn.CORE_FACT_TRANSACTION]
