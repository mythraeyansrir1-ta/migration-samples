"""Unit tests for engineering.staging.stage_pos_transactions."""
import decimal

import pytest

from store_analytics.common.constants import STATUS_SUCCESS
from store_analytics.common.table_registry import Tables
from store_analytics.engineering.staging.stage_pos_transactions import (
    StagePosTransactionsJob,
    cleanse_pos_transactions,
    derive_business_dt,
    flag_duplicates,
    parse_pos_timestamps,
)

from sa_testkit import sample_rows
from sa_testkit.builders import raw_df
from sa_testkit.spark_helpers import assert_matches_table_schema, stub_job_io, table_df

pytestmark = pytest.mark.spark


def _raw(spark, rows=None):
    return raw_df(spark, "pos_transactions", rows)


def _job(spark, job_config, run_date, raw=None, existing=None, **params):
    params.setdefault("write_rejects", "false")
    job = StagePosTransactionsJob(spark, job_config, run_date, params=params)
    captured = stub_job_io(job, {
        Tables.RAW_POS_TRANSACTIONS: raw if raw is not None else _raw(spark),
        Tables.STG_POS_TRANSACTIONS: existing if existing is not None else table_df(spark, Tables.STG_POS_TRANSACTIONS),
    })
    return job, captured


def test_cleanse_maps_legacy_codes_and_amounts(spark):
    row = dict(sample_rows.raw_pos_transactions_rows()[0])
    row.update({"tender_type": " cc ", "txn_type": "s", "loyalty_id": "000100608", "subtotal_amt": "$1,092.77",
                "currency_cd": "", "source_system": ""})
    out = cleanse_pos_transactions(_raw(spark, [row])).collect()[0]
    assert out["tender_type"] == "CREDIT"
    assert out["txn_type"] == "SALE"
    assert out["loyalty_id"] == "L000100608"
    assert out["subtotal_amt"] == decimal.Decimal("1092.77")
    assert out["currency_cd"] == "USD"
    assert out["source_system"] == "POS_STORELINE"


def test_timestamps_and_business_date_rules(spark):
    rows = [("2024-01-15 01:30:00", "2024-01-14"),    # night sale posted to the previous business day
            ("20240115093000", "1970-01-01"),          # firmware format, clock-reset business date
            ("1970-01-01 00:00:05", "2024-01-15"),     # register clock reset -> no timestamp
            ("2024-01-15T09:41:07", None)]
    df = spark.createDataFrame(rows, "txn_ts_raw STRING, business_date_raw STRING")
    out = derive_business_dt(parse_pos_timestamps(df)).collect()
    assert [r["business_dt"] for r in out] == ["2024-01-14", "2024-01-15", None, "2024-01-15"]
    assert out[1]["txn_ts"].hour == 9
    assert out[2]["txn_ts"] is None


def test_flag_duplicates_marks_resends(spark):
    df = spark.createDataFrame([("T1", "2024-01-15", "h"), ("T1", "2024-01-15", "h"), ("T2", "2024-01-15", "g")],
                               "txn_id STRING, ingest_dt STRING, record_hash STRING")
    flagged = flag_duplicates(df, order_cols=("ingest_dt",)).collect()
    assert sorted((r["txn_id"], r["dup_count"], r["is_resend"]) for r in flagged) == \
        [("T1", 2, False), ("T1", 2, True), ("T2", 1, False)]


def test_job_stages_sample_file(spark, job_config, run_date):
    job, captured = _job(spark, job_config, run_date)
    result = job.run(raise_on_failure=True)
    assert result.status == STATUS_SUCCESS
    out = captured[Tables.STG_POS_TRANSACTIONS]
    assert_matches_table_schema(out, Tables.STG_POS_TRANSACTIONS)
    rows = dict((r["txn_id"], r) for r in out.collect())
    expected = dict((r["txn_id"], r) for r in sample_rows.stg_pos_transactions_rows() if r["ingest_dt"] == "2024-01-15")
    assert sorted(rows) == sorted(expected)
    resend = rows["TS01122024011500014"]
    assert resend["dup_count"] == 2
    late = rows["TS01022024011400002"]
    assert late["business_dt"] == "2024-01-14"
    for txn_id, exp in expected.items():
        assert rows[txn_id]["total_amt"] == exp["total_amt"]
        assert rows[txn_id]["record_hash"] == exp["record_hash"]
    metrics = result.metrics
    assert metrics["source_rows"] == 11
    assert metrics["duplicate_rows"] == 1
    assert metrics["written_rows"] == 10
    assert metrics["rejected_rows"] == 0
    assert metrics["recon_balanced"] is True
    assert metrics["late_arrival.late_rows"] == 1
    assert metrics["txn_count.VOID"] == 1


def test_rejects_and_threshold(spark, job_config, run_date):
    rows = [r for r in sample_rows.raw_pos_transactions_rows() if r["ingest_dt"] == "2024-01-15"]
    bad = dict(rows[1], txn_id="TS01042024011500099", total_amt="999.99")     # does not add up
    old = dict(rows[2], txn_id="TS01012024010200001", txn_ts="2024-01-02 10:00:00", business_date="2024-01-02")
    job, captured = _job(spark, job_config, run_date, raw=_raw(spark, rows + [bad, old]), max_reject_pct="50")
    result = job.run(raise_on_failure=True)
    assert result.metrics["rejects.AMOUNT_MISMATCH"] == 1
    assert result.metrics["rejects.BEYOND_LATE_WINDOW"] == 1
    assert "TS01042024011500099" not in [r["txn_id"] for r in captured[Tables.STG_POS_TRANSACTIONS].collect()]

    strict, _ = _job(spark, job_config, run_date, raw=_raw(spark, rows + [bad, old]), max_reject_pct="5")
    failed = strict.run()
    assert failed.status == "FAILED"
    assert "rejected" in failed.error


def test_late_receipt_is_merged_with_partition_staged_yesterday(spark, job_config, run_date):
    staged = [r for r in sample_rows.stg_pos_transactions_rows() if r["business_dt"] == "2024-01-14"]
    existing = table_df(spark, Tables.STG_POS_TRANSACTIONS, staged)
    job, captured = _job(spark, job_config, run_date, existing=existing)
    result = job.run(raise_on_failure=True)
    out = captured[Tables.STG_POS_TRANSACTIONS]
    day14 = sorted(r["txn_id"] for r in out.filter("business_dt = '2024-01-14'").collect())
    assert day14 == sorted(r["txn_id"] for r in staged)
    assert result.metrics["merged_existing_rows"] == 3


def test_empty_source_fails_or_skips(spark, job_config, run_date):
    empty = table_df(spark, Tables.RAW_POS_TRANSACTIONS)
    job, _ = _job(spark, job_config, run_date, raw=empty)
    assert job.run().status == "FAILED"
    skipping, _ = _job(spark, job_config, run_date, raw=empty, allow_empty="true")
    assert skipping.run().status == "SKIPPED"
