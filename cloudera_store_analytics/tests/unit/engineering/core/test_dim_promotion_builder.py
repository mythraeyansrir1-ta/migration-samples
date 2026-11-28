"""Tests for engineering.core.dim_promotion_builder."""
import datetime
from decimal import Decimal

import pytest

from store_analytics.common.constants import STATUS_SKIPPED, STATUS_SUCCESS
from store_analytics.common.exceptions import DataQualityError
from store_analytics.common.table_registry import Tables
from store_analytics.engineering.core import dim_promotion_builder as dpb

from sa_testkit.builders import dim_promotion_df, dim_supplier_df, stg_promotions_df
from sa_testkit.spark_helpers import rows_as_dicts, stub_job_io, table_df

pytestmark = pytest.mark.spark

RUN_DATE = datetime.date(2024, 1, 15)


def promo(promo_id="PRM240130", **overrides):
    row = {"promo_id": promo_id, "promo_name": "Winter Pantry Bundle", "promo_type": "BUNDLE",
           "discount_value": "9.9900", "start_date": datetime.date(2024, 1, 20), "end_date": datetime.date(2024, 2, 2),
           "channels": ["store", " web ", "STORE", "KIOSK"], "eligible_skus": ["SKU0000112", "sku0000112 ", ""],
           "eligible_stores": ["ALL"], "funding_supplier_id": None, "budget_amt": "5000.00",
           "terms": {"bundle_qty": "3"}, "ingest_dt": "2024-01-14", "load_ts": "2024-01-14 06:00:00"}
    row.update(overrides)
    return row


def stage(spark, extra=()):
    rows = rows_as_dicts(stg_promotions_df(spark))
    rows.extend(extra)
    return table_df(spark, Tables.STG_PROMOTIONS, rows)


def by_promo(df):
    return dict((r["promo_id"], r) for r in rows_as_dicts(df))


def test_derived_columns_match_the_sample_dimension(spark):
    dim, rejected, new_count = dpb.build_dim_promotion(stg_promotions_df(spark), dim_promotion_df(spark),
                                                       load_ts="2024-01-15 02:45:00")
    assert rejected.count() == 0 and new_count == 0
    built, expected = by_promo(dim), by_promo(dim_promotion_df(spark))
    for promo_id, row in expected.items():
        for column in ("promo_sk", "duration_days", "eligible_sku_count", "eligible_store_count", "is_chain_wide",
                       "discount_value", "budget_amt"):
            assert built[promo_id][column] == row[column], (promo_id, column)
        assert sorted(built[promo_id]["channels"]) == sorted(row["channels"])


def test_new_promotion_normalisation(spark):
    dim, _, new_count = dpb.build_dim_promotion(stage(spark, [promo()]), dim_promotion_df(spark))
    row = by_promo(dim)["PRM240130"]
    assert new_count == 1 and row["promo_sk"] == 4
    assert row["channels"] == ["STORE", "WEB"]
    assert row["eligible_sku_count"] == 1 and row["eligible_store_count"] == 0 and row["is_chain_wide"]
    assert row["duration_days"] == 14 and row["terms"] == {"bundle_qty": "3"}


def test_latest_delivery_wins_and_invalid_edits_keep_the_old_row(spark):
    edits = [promo("PRM240121", promo_type="PCT_OFF", discount_value="25.0000", ingest_dt="2024-01-12",
                   start_date=datetime.date(2024, 1, 8), end_date=datetime.date(2024, 1, 21)),
             promo("PRM240122", promo_type="AMT_OFF", discount_value="0.0000", ingest_dt="2024-01-13",
                   start_date=datetime.date(2024, 1, 12), end_date=datetime.date(2024, 1, 18))]
    dim, rejected, _ = dpb.build_dim_promotion(stage(spark, edits), dim_promotion_df(spark))
    rows = by_promo(dim)
    assert rows["PRM240121"]["discount_value"] == Decimal("25.0000") and rows["PRM240121"]["promo_sk"] == 1
    assert rows["PRM240122"]["discount_value"] == Decimal("10.0000"), "rejected edit keeps the previous row"
    assert [r["reject_reason"] for r in rows_as_dicts(rejected)] == ["IMPLAUSIBLE_DISCOUNT"]
    assert len(rows) == 3


@pytest.mark.parametrize("overrides,reason", [
    ({"promo_type": "MYSTERY"}, "UNKNOWN_PROMO_TYPE"),
    ({"end_date": datetime.date(2024, 1, 1)}, "END_BEFORE_START"),
    ({"end_date": datetime.date(2099, 12, 31)}, "DURATION_TOO_LONG"),
    ({"promo_type": "PCT_OFF", "discount_value": "120.0000"}, "IMPLAUSIBLE_DISCOUNT"),
    ({"promo_type": "LOYALTY_MULTIPLIER", "discount_value": "1.0000"}, "IMPLAUSIBLE_DISCOUNT"),
    ({"channels": ["KIOSK"]}, "NO_VALID_CHANNEL"),
    ({"budget_amt": "-1.00"}, "NEGATIVE_BUDGET"),
    ({"funding_supplier_id": "ACME"}, "BAD_FUNDING_SUPPLIER"),
    ({"promo_id": "P-1"}, "BAD_PROMO_ID"),
])
def test_validation_rules(spark, overrides, reason):
    frame = table_df(spark, Tables.STG_PROMOTIONS, [promo(**overrides)])
    _, rejected = dpb.validate_promotions(dpb.derive_promotion_attributes(frame))
    assert [r["reject_reason"] for r in rows_as_dicts(rejected)] == [reason]


def test_unknown_funding_and_active_summary(spark):
    dim, _, _ = dpb.build_dim_promotion(stage(spark, [promo(funding_supplier_id="SUP99999")]), None)
    unknown = rows_as_dicts(dpb.unknown_funding_suppliers(dim, dim_supplier_df(spark)))
    assert [(r["promo_id"], r["funding_supplier_id"]) for r in unknown] == [("PRM240130", "SUP99999")]
    summary = dpb.active_promotion_summary(dim, RUN_DATE)
    assert summary["active_promotions"] == 3 and summary["chain_wide_active"] == 1
    assert summary["budget_active"] == pytest.approx(48000.0)


def test_job_end_to_end(spark, job_config):
    job = dpb.DimPromotionBuildJob(spark, job_config, RUN_DATE)
    future = promo("PRM240140", ingest_dt="2024-01-20")
    captured = stub_job_io(job, {Tables.STG_PROMOTIONS: stage(spark, [promo(), future]),
                                 Tables.DIM_PROMOTION: dim_promotion_df(spark),
                                 Tables.DIM_SUPPLIER: dim_supplier_df(spark)})
    result = job.run(raise_on_failure=True)
    assert result.status == STATUS_SUCCESS
    assert result.metrics["promotions"] == 4 and result.metrics["new_promotions"] == 1
    assert result.metrics["active_promotions"] == 3 and result.metrics["unknown_funding_suppliers"] == 0
    assert "PRM240140" not in by_promo(captured[Tables.DIM_PROMOTION])


def test_job_skip_and_reject_guard(spark, job_config):
    job = dpb.DimPromotionBuildJob(spark, job_config, datetime.date(2023, 12, 1))
    stub_job_io(job, {Tables.STG_PROMOTIONS: stg_promotions_df(spark), Tables.DIM_PROMOTION: dim_promotion_df(spark),
                      Tables.DIM_SUPPLIER: dim_supplier_df(spark)})
    assert job.run(raise_on_failure=True).status == STATUS_SKIPPED
    bad = [promo("PRM2402%02d" % i, budget_amt="-5.00") for i in range(12)]
    job = dpb.DimPromotionBuildJob(spark, job_config, RUN_DATE)
    stub_job_io(job, {Tables.STG_PROMOTIONS: stage(spark, bad), Tables.DIM_PROMOTION: dim_promotion_df(spark),
                      Tables.DIM_SUPPLIER: dim_supplier_df(spark)})
    with pytest.raises(DataQualityError) as err:
        job.run(raise_on_failure=True)
    assert err.value.rule_id == "DIM_PROMOTION_REJECTS"
