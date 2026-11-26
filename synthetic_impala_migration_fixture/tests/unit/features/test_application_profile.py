from decimal import Decimal

import pytest

pytest.importorskip("pyspark")

from synthmart.common import table_names as tn  # noqa: E402
from synthmart.common.catalog_columns import column_names  # noqa: E402
from synthmart.features import application_profile as ap  # noqa: E402

SCHEMA = "application_id STRING, customer_sk BIGINT, channel STRING, requested_amount DECIMAL(18,2), decision STRING, application_date STRING"


def test_contract():
    assert ap.INPUTS == [tn.CORE_FACT_APPLICATION]
    assert ap.LOOKBACK_DAYS == 180


def test_transform(spark, run_date):
    rows = [
        ("A1", 7, "WEB", Decimal("1000.00"), "DECLINED", "2024-03-01"),
        ("A2", 7, "BRANCH", Decimal("3000.00"), "APPROVED", "2024-03-20"),
        ("A0", 7, "MOBILE", Decimal("50.00"), "APPROVED", "2023-01-01"),
    ]
    out = ap.transform(spark.createDataFrame(rows, SCHEMA), run_date)
    assert sorted(out.columns) == sorted(column_names(tn.FEAT_APPLICATION_PROFILE))
    row = out.first()
    assert (row.applications_180d, row.declines_180d) == (2, 1)
    assert row.avg_requested_amount == pytest.approx(2000.0)
    assert row.last_application_channel == "BRANCH"
