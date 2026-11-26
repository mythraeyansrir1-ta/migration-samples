import datetime as dt
from decimal import Decimal

import pytest

pytest.importorskip("pyspark")

from synthmart.common import table_names as tn  # noqa: E402
from synthmart.common.catalog_columns import column_names  # noqa: E402
from synthmart.features import customer_risk_features as crf  # noqa: E402

BUREAU = ("customer_id STRING, bureau_score INT, score_band STRING, inquiry_count_6m INT, "
          "delinquency_flags ARRAY<STRING>, report_date DATE")
CUSTOMERS = "customer_sk BIGINT, customer_id STRING, effective_from DATE, is_current BOOLEAN"
SNAP = "customer_sk BIGINT, balance DECIMAL(18,2), credit_limit DECIMAL(18,2), snapshot_date STRING"


def test_contract():
    assert set(crf.INPUTS) == {tn.STG_BUREAU_SCORES, tn.CORE_DIM_CUSTOMER, tn.CORE_SNAP_ACCOUNT_DAILY}
    assert crf.OUTPUTS == [tn.FEAT_CUSTOMER_RISK]


def test_transform_builds_flags_and_map(spark, run_date):
    bureau = spark.createDataFrame([
        ("C1", 610, "C", 5, ["LATE_PAYMENT"], dt.date(2024, 3, 1)),
        ("C1", 640, "C", 1, [], dt.date(2023, 12, 1)),
    ], BUREAU)
    customers = spark.createDataFrame([
        (1, "C1", dt.date(2022, 3, 31), False),
        (2, "C1", dt.date(2023, 6, 1), True),
    ], CUSTOMERS)
    snap = spark.createDataFrame([(2, Decimal("950.00"), Decimal("1000.00"), run_date)], SNAP)
    out = crf.transform(bureau, customers, snap, run_date)
    assert sorted(out.columns) == sorted(column_names(tn.FEAT_CUSTOMER_RISK))
    row = out.first()
    assert row.customer_sk == 2 and row.bureau_score == 610
    assert set(row.risk_flags) == {"LATE_PAYMENT", "HIGH_UTILIZATION", "MANY_INQUIRIES"}
    assert row.feature_vector["inquiry_count_6m"] == 5.0
    assert row.tenure_months == 24
