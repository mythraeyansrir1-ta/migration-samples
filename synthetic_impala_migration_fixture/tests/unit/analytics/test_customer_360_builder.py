import datetime as dt
from decimal import Decimal

import pytest

pytest.importorskip("pyspark")

from synthmart.analytics import customer_360_builder as job  # noqa: E402
from synthmart.common import table_names as tn  # noqa: E402
from synthmart.common.catalog_columns import column_names  # noqa: E402


def test_contract():
    assert job.OUTPUTS == [tn.MART_CUSTOMER_360]
    assert all(t in tn.ALL_TABLES for t in job.INPUTS)


def test_transform_builds_one_row_per_customer(spark, run_date):
    ts = dt.datetime(2024, 3, 30, 12, 0)
    customers = spark.createDataFrame([(1, "C001", "MASS", "NORTH"), (2, "C002", "AFFLUENT", "SOUTH")],
                                      "customer_sk bigint, customer_id string, segment string, region string")
    snapshot = spark.createDataFrame(
        [(10, 1, 100, Decimal("250.00"), "ACTIVE", run_date),
         (11, 1, 101, Decimal("50.00"), "DORMANT", run_date)],
        "account_sk bigint, customer_sk bigint, product_sk bigint, balance decimal(18,2), status string, "
        "snapshot_date string")
    velocity = spark.createDataFrame([(1, 7, run_date)], "customer_sk bigint, txn_count_30d int, feature_date string")
    scores = spark.createDataFrame(
        [(1, "risk_pd", "2024-03-30", ts, 0.20, "C"), (1, "risk_pd", run_date, ts, 0.10, "B"),
         (1, "churn", run_date, ts, 0.90, "E")],
        "customer_sk bigint, model_name string, score_date string, scored_ts timestamp, score double, "
        "score_band string")
    interactions = spark.createDataFrame([(1, "2024-03-29", ts)],
                                         "customer_sk bigint, event_date string, event_ts timestamp")
    products = spark.createDataFrame([(100, "Everyday Card"), (101, "Saver")], "product_sk bigint, product_name string")
    bridge = spark.createDataFrame([(1, 10, None), (1, 11, None)],
                                   "customer_sk bigint, account_sk bigint, valid_to date")
    out = job.transform(customers, snapshot, velocity, scores, interactions, products, bridge, run_date)
    rows = {r.customer_id: r for r in out.collect()}
    assert set(rows) == {"C001", "C002"}
    c1 = rows["C001"]
    assert c1.active_accounts == 1
    assert c1.total_balance == Decimal("300.00")
    assert c1.latest_risk_score == pytest.approx(0.10)
    assert c1.risk_band == "B"
    assert c1.products_held == ["Everyday Card", "Saver"]
    assert rows["C002"].active_accounts == 0 and rows["C002"].txn_count_30d == 0
    assert set(column_names(tn.MART_CUSTOMER_360)) <= set(out.columns)
