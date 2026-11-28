"""Unit tests for engineering.staging.stage_returns."""
import decimal

import pytest

from store_analytics.common.table_registry import Tables
from store_analytics.engineering.staging.stage_returns import StageReturnsJob, cleanse_returns

from sa_testkit import sample_rows
from sa_testkit.builders import raw_df
from sa_testkit.spark_helpers import assert_matches_table_schema, stub_job_io, table_df

pytestmark = pytest.mark.spark


def _raw(spark, rows=None):
    return raw_df(spark, "returns", rows if rows is not None else sample_rows.raw_returns_rows())


def _job(spark, job_config, run_date, raw=None, existing=None, **params):
    params.setdefault("write_rejects", "false")
    job = StageReturnsJob(spark, job_config, run_date, params=params)
    captured = stub_job_io(job, {
        Tables.RAW_RETURNS: raw if raw is not None else _raw(spark),
        Tables.STG_RETURNS: existing if existing is not None else table_df(spark, Tables.STG_RETURNS),
    })
    return job, captured


def test_cleanse_applies_return_policy(spark):
    base = dict(sample_rows.raw_returns_rows()[0])
    rows = [dict(base, return_reason_cd="dmg", condition_cd="D", restock_flag="Y", return_qty="-1",
                 refund_amt="-69.99"),
            dict(base, return_id="RTN000900199", return_reason_cd="XYZ"),
            dict(base, return_id="RTN000900198", original_txn_id="", original_order_id="", return_reason_cd="CM",
                 channel="")]
    out = dict((r["return_id"], r) for r in cleanse_returns(_raw(spark, rows)).collect())
    first = out[base["return_id"]]
    assert first["return_reason_cd"] == "DAMAGED"
    assert first["restock_flag"] is False
    assert first["return_qty"] == 1 and first["refund_amt"] == decimal.Decimal("69.99")
    assert out["RTN000900199"]["return_reason_cd"] == "OTHER" and out["RTN000900199"]["reason_unknown"]
    policy = out["RTN000900198"]
    assert policy["return_reason_cd"] == "NO_RECEIPT" and policy["reason_reclassified"]
    assert policy["channel"] == "STORE"


def test_job_matches_stage_sample(spark, job_config, run_date):
    job, captured = _job(spark, job_config, run_date)
    result = job.run(raise_on_failure=True)
    out = captured[Tables.STG_RETURNS]
    assert_matches_table_schema(out, Tables.STG_RETURNS)
    got = dict((r["return_id"], r) for r in out.collect())
    for exp in sample_rows.stg_returns_rows():
        row = got[exp["return_id"]]
        for column in ("original_txn_id", "original_order_id", "store_id", "sku_id", "return_qty", "refund_amt",
                       "return_reason_cd", "return_ts", "channel", "condition_cd", "restock_flag", "return_dt"):
            assert row[column] == exp[column], column
    assert result.metrics["returns.NO_RECEIPT"] == 1
    assert result.metrics["reclassified_no_receipt"] == 0
    assert result.metrics["restocked_returns"] == 2


def test_rejects_and_merge(spark, job_config, run_date):
    staged = sample_rows.stg_returns_rows()[:1]
    staged[0].update({"return_id": "RTN000900050", "return_ts": staged[0]["return_ts"].replace(hour=8),
                      "ingest_dt": "2024-01-14"})
    rows = sample_rows.raw_returns_rows()
    bad = dict(rows[0], return_id="RTN000900105", refund_amt="99999.00")
    job, captured = _job(spark, job_config, run_date, raw=_raw(spark, rows + [bad]),
                         existing=table_df(spark, Tables.STG_RETURNS, staged), ignore_reject_threshold="true")
    metrics = job.run(raise_on_failure=True).metrics
    assert metrics["rejects.REFUND_TOO_HIGH"] == 1
    assert metrics["merged_existing_rows"] == 1
    assert captured[Tables.STG_RETURNS].count() == 5
