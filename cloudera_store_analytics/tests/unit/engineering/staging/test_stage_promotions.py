"""Unit tests for engineering.staging.stage_promotions."""
import datetime

import pytest

from store_analytics.common.table_registry import Tables
from store_analytics.engineering.staging.stage_promotions import (
    StagePromotionsJob,
    cleanse_promotions,
    discount_range_condition,
    overlapping_promo_skus,
)

from sa_testkit import sample_rows
from sa_testkit.builders import raw_df
from sa_testkit.spark_helpers import assert_matches_table_schema, stub_job_io, table_df

pytestmark = pytest.mark.spark


def _raw_rows(ingest_dt="2024-01-15"):
    return [dict(r, ingest_dt=ingest_dt) for r in sample_rows.raw_promotions_rows()]


def _job(spark, job_config, run_date, raw_rows=None, existing_rows=(), **params):
    params.setdefault("write_rejects", "false")
    job = StagePromotionsJob(spark, job_config, run_date, params=params)
    captured = stub_job_io(job, {
        Tables.RAW_PROMOTIONS: raw_df(spark, "promotions", raw_rows if raw_rows is not None else _raw_rows()),
        Tables.STG_PROMOTIONS: table_df(spark, Tables.STG_PROMOTIONS, list(existing_rows)),
    })
    return job, captured


def test_discount_range_condition_text():
    condition = discount_range_condition()
    assert "(promo_type = 'PCT_OFF' AND (discount_value <= 0 OR discount_value > 90))" in condition
    assert "(promo_type = 'AMT_OFF' AND discount_value <= 0)" in condition


def test_cleanse_normalises_arrays(spark):
    raw = _raw_rows()[0]
    raw.update({"channels": ["store", " web ", "STORE", "KIOSK"], "eligible_skus": ["sku0000101", "", "SKU0000101"],
                "eligible_stores": ["S0101", "all"], "promo_type": "percent"})
    empty = dict(_raw_rows()[1], channels=[])
    out = cleanse_promotions(raw_df(spark, "promotions", [raw, empty])).collect()
    assert out[0]["channels"] == ["STORE", "WEB"]
    assert out[0]["eligible_skus"] == ["SKU0000101"]
    assert out[0]["eligible_stores"] == []
    assert out[0]["promo_type"] == "PCT_OFF"
    assert out[1]["channels"] == ["STORE", "WEB", "APP"]


def test_job_upserts_and_purges(spark, job_config, run_date):
    staged = sample_rows.stg_promotions_rows()
    old_version = dict(staged[0], promo_name="Old name")
    expired = dict(staged[1], promo_id="PRM210101", start_date=datetime.date(2021, 1, 1),
                   end_date=datetime.date(2021, 1, 31))
    kept = dict(staged[2], promo_id="PRM231101", start_date=datetime.date(2023, 11, 1),
                end_date=datetime.date(2023, 11, 30))
    job, captured = _job(spark, job_config, run_date, raw_rows=_raw_rows()[:1],
                         existing_rows=[old_version, expired, kept])
    result = job.run(raise_on_failure=True)
    out = captured[Tables.STG_PROMOTIONS]
    assert_matches_table_schema(out, Tables.STG_PROMOTIONS)
    names = dict((r["promo_id"], r["promo_name"]) for r in out.collect())
    assert sorted(names) == ["PRM231101", "PRM240121"]
    assert names["PRM240121"] == staged[0]["promo_name"]
    assert result.metrics["purged_expired_promotions"] == 1
    assert result.metrics["merged_existing_rows"] == 1
    assert result.metrics["chain_wide_promotions_in_batch"] == 1


def test_rejects_and_overlaps(spark, job_config, run_date):
    rows = _raw_rows()
    too_deep = dict(rows[0], promo_id="PRM240199", discount_value=95.0)
    overlap = dict(rows[0], promo_id="PRM240198", discount_value=10.0)
    job, captured = _job(spark, job_config, run_date, raw_rows=rows + [too_deep, overlap],
                         ignore_reject_threshold="true")
    metrics = job.run(raise_on_failure=True).metrics
    assert metrics["rejects.DISCOUNT_OUT_OF_RANGE"] == 1
    assert metrics["overlapping_pct_off_skus"] == 2
    assert overlapping_promo_skus(captured[Tables.STG_PROMOTIONS], promo_type="BOGO") == 0
