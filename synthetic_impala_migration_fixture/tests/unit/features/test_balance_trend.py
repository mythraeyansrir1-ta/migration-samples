from decimal import Decimal

import pytest

pytest.importorskip("pyspark")

from synthmart.common import table_names as tn  # noqa: E402
from synthmart.common.catalog_columns import column_names  # noqa: E402
from synthmart.features import balance_trend  # noqa: E402

SCHEMA = ("customer_sk BIGINT, balance DECIMAL(18,2), credit_limit DECIMAL(18,2), "
          "days_past_due INT, snapshot_date STRING")


def test_slope_pure():
    assert balance_trend.slope([0, 1, 2], [0.0, 0.5, 1.0]) == pytest.approx(0.5)
    assert balance_trend.slope([1, 1], [2, 3]) is None
    assert balance_trend.slope([1], [2]) is None


def test_transform(spark, run_date):
    rows = [
        (1, Decimal("100.00"), Decimal("1000.00"), 0, "2024-03-01"),
        (1, Decimal("500.00"), Decimal("1000.00"), 12, "2024-03-31"),
        (1, Decimal("200.00"), Decimal("1000.00"), 0, "2024-03-15"),
    ]
    out = balance_trend.transform(spark.createDataFrame(rows, SCHEMA), run_date)
    assert sorted(out.columns) == sorted(column_names(tn.FEAT_BALANCE_TREND))
    row = out.first()
    assert row.max_dpd_90d == 12
    assert row.balance_change_30d == Decimal("400.00")
    assert row.utilization_slope_90d > 0
