from decimal import Decimal

import pytest

pytest.importorskip("pyspark")

from synthmart.analytics import daily_txn_summary as job  # noqa: E402
from synthmart.common import table_names as tn  # noqa: E402
from synthmart.common.catalog_columns import column_names  # noqa: E402


def test_contract():
    assert job.INPUTS == [tn.CORE_FACT_TRANSACTION, tn.CORE_DIM_ACCOUNT, tn.CORE_DIM_PRODUCT]
    assert job.OUTPUTS == [tn.MART_AGG_DAILY_TXN_SUMMARY]
    assert "DECLINED" in job.EXCLUDED_STATUSES


def test_transform_aggregates_by_channel_and_family(spark, run_date):
    fact = spark.createDataFrame(
        [(run_date, "POSTED", 1, 10, "POS", "PURCHASE", Decimal("10.00")),
         (run_date, "POSTED", 1, 10, "POS", "PURCHASE", Decimal("5.50")),
         (run_date, "DECLINED", 2, 11, "POS", "PURCHASE", Decimal("99.00")),
         ("2024-03-30", "POSTED", 2, 11, "WEB", "PURCHASE", Decimal("1.00"))],
        "txn_date string, status string, account_sk bigint, customer_sk bigint, channel string, "
        "txn_type string, amount_base decimal(18,2)")
    accounts = spark.createDataFrame([(1, "CARD01", True), (2, "LOAN01", True)],
                                     "account_sk bigint, product_code string, is_current boolean")
    products = spark.createDataFrame([("CARD01", "CARDS")], "product_code string, product_family string")
    out = job.transform(fact, accounts, products, run_date)
    rows = out.collect()
    assert len(rows) == 1
    assert rows[0].product_family == "CARDS"
    assert rows[0].txn_count == 2
    assert rows[0].amount_base_sum == Decimal("15.50")
    assert rows[0].distinct_customers == 1
    assert set(column_names(tn.MART_AGG_DAILY_TXN_SUMMARY)) <= set(out.columns)
