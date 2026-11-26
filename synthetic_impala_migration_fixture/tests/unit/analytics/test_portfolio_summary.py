from decimal import Decimal

import pytest

pytest.importorskip("pyspark")

from synthmart.analytics import portfolio_summary as job  # noqa: E402
from synthmart.common import table_names as tn  # noqa: E402
from synthmart.common.catalog_columns import column_names  # noqa: E402


def test_contract():
    assert job.OUTPUTS == [tn.MART_RISK_PORTFOLIO_SUMMARY]


def test_transform_groups_by_family_and_band(spark, run_date):
    snapshot = spark.createDataFrame(
        [(1, 1, 100, Decimal("100.00"), 0.5, 0, "ACTIVE", run_date),
         (2, 2, 100, Decimal("200.00"), 0.9, 45, "ACTIVE", run_date),
         (3, 3, 100, Decimal("300.00"), 0.1, 0, "CLOSED", run_date)],
        "account_sk bigint, customer_sk bigint, product_sk bigint, balance decimal(18,2), utilization double, "
        "days_past_due int, status string, snapshot_date string")
    products = spark.createDataFrame([(100, "CARDS")], "product_sk bigint, product_family string")
    scores = spark.createDataFrame([(1, "risk_pd", "2024-03-30", "B"), (1, "risk_pd", "2024-04-02", "E")],
                                   "customer_sk bigint, model_name string, score_date string, score_band string")
    out = job.transform(snapshot, products, scores, run_date)
    rows = {r.score_band: r for r in out.collect()}
    assert set(rows) == {"B", job.UNSCORED_BAND}
    assert rows["U"].dpd30_plus_count == 1
    assert rows["B"].exposure == Decimal("100.00")
    assert set(column_names(tn.MART_RISK_PORTFOLIO_SUMMARY)) <= set(out.columns)
