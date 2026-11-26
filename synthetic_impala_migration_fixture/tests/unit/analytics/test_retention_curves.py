import pytest

pytest.importorskip("pyspark")

from synthmart.analytics import retention_curves as job  # noqa: E402
from synthmart.common import table_names as tn  # noqa: E402


def test_contract():
    assert job.INPUTS == [tn.CORE_SNAP_CUSTOMER_MONTHLY]


def test_survival_and_churn():
    curve = job.survival_curve([200, 150, 100])
    assert curve == [1.0, 0.75, 0.5]
    assert job.churn_from_curve(curve) == [0.25, 0.25]
    assert job.survival_curve([]) == []
    assert job.survival_curve([0, 1]) == []


def test_transform_counts_by_months_since_start(spark, run_date):
    monthly = spark.createDataFrame(
        [(1, 1, "2024-01"), (1, 1, "2024-02"), (2, 1, "2024-01"), (2, 0, "2024-02"), (3, 1, "2024-04")],
        "customer_sk bigint, active_accounts int, snapshot_month string")
    rows = [(r.cohort_month, r.months_since_start, r.active_customers)
            for r in job.transform(monthly, run_date).collect()]
    assert rows == [("2024-01", 0, 2), ("2024-01", 1, 1)]
