import pytest

pytest.importorskip("pyspark")

from synthmart.common import table_names as tn  # noqa: E402
from synthmart.common.catalog_columns import PARTITION_COLUMNS  # noqa: E402
from synthmart.monitoring import freshness_checker as fc  # noqa: E402


def test_inputs_are_partitioned_tables():
    assert all(t in PARTITION_COLUMNS for t in fc.INPUTS)


def test_lag_days():
    assert fc.lag_days("2024-03-29", "2024-03-31") == 2
    assert fc.lag_days(None, "2024-03-31") is None


def test_evaluate():
    latest = {tn.STG_TRANSACTIONS: "2024-03-30", tn.CORE_FACT_TRANSACTION: "2024-03-30",
              tn.FEAT_STORE_WIDE: None, tn.MART_AGG_DAILY_TXN_SUMMARY: "2024-03-31"}
    stale = fc.evaluate(latest, "2024-03-31")
    assert stale == {tn.CORE_FACT_TRANSACTION: 1, tn.FEAT_STORE_WIDE: None}
