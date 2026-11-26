from decimal import Decimal

import pytest

pytest.importorskip("pyspark")

from synthmart.analytics import merchant_rankings as job  # noqa: E402
from synthmart.common import table_names as tn  # noqa: E402
from synthmart.common.catalog_columns import column_names  # noqa: E402


def test_contract():
    assert job.OUTPUTS == [tn.MART_MERCHANT_RANKINGS]
    assert job.TOP_N > 0


def test_rank_within_category(spark, run_date):
    fact = spark.createDataFrame(
        [("2024-03-01", 1, "PURCHASE", Decimal("100.00")), ("2024-03-15", 2, "PURCHASE", Decimal("300.00")),
         ("2024-03-20", 3, "PURCHASE", Decimal("50.00")), ("2024-03-20", 3, "REFUND", Decimal("999.00")),
         ("2024-02-28", 1, "PURCHASE", Decimal("1000.00"))],
        "txn_date string, merchant_sk bigint, txn_type string, amount_base decimal(18,2)")
    merchants = spark.createDataFrame(
        [(1, "Corner Grocer", "GROCERY"), (2, "Fresh Market", "GROCERY"), (3, "Fuel Stop", "FUEL")],
        "merchant_sk bigint, merchant_name string, category_group string")
    out = job.transform(fact, merchants, run_date, top_n=10)
    ranks = {r.merchant_name: (r.rank_in_category, r.amount_base_sum) for r in out.collect()}
    assert ranks["Fresh Market"] == (1, Decimal("300.00"))
    assert ranks["Corner Grocer"] == (2, Decimal("100.00"))
    assert ranks["Fuel Stop"][0] == 1
    assert set(column_names(tn.MART_MERCHANT_RANKINGS)) <= set(out.columns)
    assert {r.month_key for r in out.collect()} == {"2024-03"}
