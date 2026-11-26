from decimal import Decimal

import pytest

pytest.importorskip("pyspark")

from synthmart.common import table_names as tn  # noqa: E402
from synthmart.reporting import csv_exporter as ce  # noqa: E402


def test_exports_cover_inputs_and_outputs():
    assert set(ce.EXPORTS) == set(ce.INPUTS)
    assert sorted("/data/curated/exports/" + ce.export_name(t) for t in ce.INPUTS) == sorted(ce.OUTPUTS)
    assert ce.export_name(tn.MART_COLLECTIONS_WATCHLIST) == "collections_watchlist"


def test_prepare_filters_and_casts_decimals(spark, run_date):
    df = spark.createDataFrame([(1, Decimal("10.50"), run_date), (2, Decimal("1.00"), "2024-03-30")],
                               "account_sk bigint, balance decimal(18,2), snapshot_date string")
    out = ce.prepare(df, "snapshot_date", run_date)
    assert dict(out.dtypes)["balance"] == "string"
    assert [r.balance for r in out.collect()] == ["10.50"]
