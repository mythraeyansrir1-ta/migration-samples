from decimal import Decimal

import pytest

pytest.importorskip("pyspark")

from synthmart.analytics import collections_watchlist as job  # noqa: E402
from synthmart.common import table_names as tn  # noqa: E402
from synthmart.common.catalog_columns import column_names  # noqa: E402


@pytest.mark.parametrize("dpd,score,balance,expected", [
    (75, 0.1, 10, "HIGH"),
    (35, 0.5, 10, "HIGH"),
    (35, 0.1, 10, "MEDIUM"),
    (5, 0.3, 6000, "MEDIUM"),
    (5, 0.3, 100, "LOW"),
    (None, None, None, "LOW"),
])
def test_priority_for(dpd, score, balance, expected):
    assert job.priority_for(dpd, score, balance) == expected


def test_transform_keeps_only_delinquent(spark, run_date):
    snapshot = spark.createDataFrame(
        [(1, 1, 0, Decimal("10.00"), run_date), (2, 2, 70, Decimal("900.00"), run_date)],
        "account_sk bigint, customer_sk bigint, days_past_due int, balance decimal(18,2), snapshot_date string")
    scores = spark.createDataFrame([(2, run_date, "risk_pd", 0.6)],
                                   "customer_sk bigint, score_date string, model_name string, score double")
    out = job.transform(snapshot, scores, run_date)
    # priority is a Python UDF; it is covered by test_priority_for, so only the
    # non-UDF columns are materialised here.
    rows = out.select("account_sk", "risk_score", "snapshot_date").collect()
    assert [(r.account_sk, r.risk_score, r.snapshot_date) for r in rows] == [(2, 0.6, run_date)]
    assert set(column_names(tn.MART_COLLECTIONS_WATCHLIST)) <= set(out.columns)
