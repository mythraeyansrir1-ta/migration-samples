from decimal import Decimal

import pytest

pytest.importorskip("pyspark")

from synthmart.common import table_names as tn  # noqa: E402
from synthmart.common.catalog_columns import column_names  # noqa: E402
from synthmart.features import txn_velocity  # noqa: E402

SCHEMA = ("customer_sk BIGINT, merchant_sk BIGINT, txn_date STRING, amount_base DECIMAL(18,2), "
          "status STRING, is_reversal BOOLEAN")


def test_contract():
    assert txn_velocity.INPUTS == [tn.CORE_FACT_TRANSACTION]
    assert txn_velocity.OUTPUTS == [tn.FEAT_TXN_VELOCITY]
    assert txn_velocity.window_start("2024-03-31", 7) == "2024-03-25"
    assert txn_velocity.window_start("2024-03-31", 1) == "2024-03-31"


def test_transform_counts_windows(spark, run_date):
    rows = [
        (1, 10, "2024-03-31", Decimal("5.00"), "POSTED", False),
        (1, 11, "2024-03-27", Decimal("15.00"), "POSTED", False),
        (1, 11, "2024-03-05", Decimal("80.00"), "POSTED", False),
        (1, 12, "2024-03-30", Decimal("99.00"), "POSTED", True),
        (2, 10, "2024-02-01", Decimal("1.00"), "POSTED", False),
    ]
    out = txn_velocity.transform(spark.createDataFrame(rows, SCHEMA), run_date)
    assert sorted(out.columns) == sorted(column_names(tn.FEAT_TXN_VELOCITY))
    r = out.collect()
    assert len(r) == 1
    row = r[0]
    assert (row.txn_count_1d, row.txn_count_7d, row.txn_count_30d) == (1, 2, 3)
    assert row.distinct_merchants_30d == 2
    assert row.max_txn_amount_30d == Decimal("80.00")


def test_daily_rollups_range_between(spark):
    rows = [(1, 10, d, Decimal("1.00"), "POSTED", False)
            for d in ("2024-03-01", "2024-03-05", "2024-03-20")]
    daily = txn_velocity.daily_rollups(spark.createDataFrame(rows, SCHEMA))
    by_date = {r.txn_date: r for r in daily.collect()}
    assert by_date["2024-03-05"].cnt_7d == 2
    assert by_date["2024-03-20"].cnt_7d == 1
    assert by_date["2024-03-20"].cnt_30d == 3
