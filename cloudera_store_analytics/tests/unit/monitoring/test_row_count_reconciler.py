"""Tests for store_analytics.monitoring.row_count_reconciler (FakeHdfs + stubbed tables)."""
import datetime
import json

import pytest

from sa_testkit.spark_helpers import rows_as_dicts, stub_job_io, table_df
from store_analytics.common.constants import DQ_ERROR, DQ_FAIL, DQ_PASS, DQ_WARN
from store_analytics.common.constants import STATUS_FAILED, STATUS_PARTIAL
from store_analytics.common.table_registry import Tables
from store_analytics.monitoring import row_count_reconciler as recon
from store_analytics.monitoring.row_count_reconciler import RowCountReconciliationJob

RUN_DATE = datetime.date(2024, 1, 15)
DAY = "2024-01-15"


def test_parse_control_record():
    record = recon.parse_control_record("\nPOS_TXN|2024-01-15|54|6483af23|2024-01-16 01:12:44\n")
    assert record.feed_code == "POS_TXN" and record.record_count == 54 and record.md5 == "6483af23"
    with pytest.raises(ValueError):
        recon.parse_control_record("")
    with pytest.raises(ValueError):
        recon.parse_control_record("POS_TXN|2024-01-15|many|x|y")


def test_ingest_stat_handles_hourly_layout():
    assert recon.ingest_stat({"records_read": 10, "records_rejected": 1}, "records_rejected") == 1
    hourly = {"hours": {"09": {"records_read": 64, "records_rejected": 2}, "10": {"records_read": 30}}}
    assert recon.ingest_stat(hourly, "records_read") == 94
    assert recon.ingest_stat(hourly, "records_rejected") == 2
    assert recon.ingest_stat(None, "records_read") is None


@pytest.mark.parametrize("source, target, reject, tolerance, expected", [
    (100, 99, 1, 0.0, DQ_PASS),
    (100, 98, 1, 0.0, DQ_FAIL),
    (1000, 999, 0, 0.1, DQ_PASS),
    (1000, 998, 0, 0.1, DQ_WARN),
    (1000, 990, 0, 0.1, DQ_FAIL),
    (0, 0, 0, 0.0, DQ_PASS),
    (None, 5, 0, 0.0, DQ_ERROR),
])
def test_classify_variance(source, target, reject, tolerance, expected):
    assert recon.classify_variance(source, target, reject, tolerance)[2] == expected


def _raw_txns(n):
    return [{"txn_id": "TS0101202401150000%d" % i, "store_id": "S0101", "ingest_dt": DAY} for i in range(n)] + \
           [{"txn_id": "TS01012024011400001", "store_id": "S0101", "ingest_dt": "2024-01-14"}]


@pytest.fixture
def tables(spark):
    stage_txn = [
        {"txn_id": "T1", "store_id": "S0101", "txn_type": "SALE", "ingest_dt": DAY, "business_dt": DAY},
        {"txn_id": "T2", "store_id": "S0101", "txn_type": "SALE", "ingest_dt": DAY, "business_dt": DAY},
        {"txn_id": "T3", "store_id": "S0102", "txn_type": "RETURN", "ingest_dt": DAY, "business_dt": DAY},
        {"txn_id": "T4", "store_id": "S0102", "txn_type": "VOID", "ingest_dt": DAY, "business_dt": DAY},
    ]
    stage_lines = [
        {"txn_id": "T1", "line_nbr": 1, "ingest_dt": DAY, "business_dt": DAY},
        {"txn_id": "T3", "line_nbr": 1, "ingest_dt": DAY, "business_dt": DAY},
        {"txn_id": "T4", "line_nbr": 1, "ingest_dt": DAY, "business_dt": DAY},
    ]
    fact_txn = [{"txn_id": t, "channel": "STORE", "sale_dt": DAY} for t in ("T1", "T2", "T3")] + \
               [{"txn_id": "W1", "channel": "WEB", "sale_dt": DAY}]
    fact_lines = [{"sales_line_id": s, "source_system": "POS_STORELINE", "sale_dt": DAY} for s in ("A", "B")] + \
                 [{"sales_line_id": "C", "source_system": "ECOM_WEBSTORE", "sale_dt": DAY}]
    run_log = [
        {"run_id": "stage_pos_transactions-20240115-a", "job_name": "stage_pos_transactions", "status": "SUCCESS",
         "run_date": DAY, "start_ts": "2024-01-16 02:40:00", "end_ts": "2024-01-16 02:50:00",
         "load_ts": "2024-01-16 02:50:01", "run_dt": "2024-01-16",
         "metrics": {"source_rows": "5", "filtered_rows": "0", "rejected_rows": "0", "duplicate_rows": "1"}},
        {"run_id": "stage_pos_transactions-20240115-a", "job_name": "stage_pos_transactions", "status": "RUNNING",
         "run_date": DAY, "start_ts": "2024-01-16 02:40:00", "load_ts": "2024-01-16 02:40:01",
         "run_dt": "2024-01-16", "metrics": {}},
    ]
    return {
        Tables.RAW_POS_TRANSACTIONS: table_df(spark, Tables.RAW_POS_TRANSACTIONS, _raw_txns(5)),
        Tables.RAW_POS_LINE_ITEMS: table_df(spark, Tables.RAW_POS_LINE_ITEMS, [
            {"txn_id": "T1", "line_nbr": "1", "ingest_dt": DAY}, {"txn_id": "T3", "line_nbr": "1", "ingest_dt": DAY},
            {"txn_id": "T4", "line_nbr": "1", "ingest_dt": DAY}]),
        Tables.STG_POS_TRANSACTIONS: table_df(spark, Tables.STG_POS_TRANSACTIONS, stage_txn),
        Tables.STG_POS_LINE_ITEMS: table_df(spark, Tables.STG_POS_LINE_ITEMS, stage_lines),
        Tables.STG_RETURNS: table_df(spark, Tables.STG_RETURNS, [{"return_id": "RTN000000001", "return_dt": DAY}]),
        Tables.FACT_SALES_TXN: table_df(spark, Tables.FACT_SALES_TXN, fact_txn),
        Tables.FACT_SALES_LINE: table_df(spark, Tables.FACT_SALES_LINE, fact_lines),
        Tables.FACT_RETURNS: table_df(spark, Tables.FACT_RETURNS, []),
        Tables.AUDIT_JOB_RUN_LOG: table_df(spark, Tables.AUDIT_JOB_RUN_LOG, run_log),
    }


def _write_landing_evidence(fake_hdfs, job):
    fake_hdfs.write_file(job.paths.control_file("pos_transactions", "POS_TXN", RUN_DATE),
                         "POS_TXN|2024-01-15|6|abc|2024-01-16 01:12:44\n")
    fake_hdfs.write_file(job.paths.ingest_stats_file("pos_transactions", RUN_DATE),
                         json.dumps({"records_read": 6, "records_loaded": 5, "records_rejected": 1}))
    fake_hdfs.write_file(job.paths.control_file("pos_line_items", "POS_LINE", RUN_DATE),
                         "POS_LINE|2024-01-15|4|def|2024-01-16 01:13:02\n")


def test_reconciliation_end_to_end(spark, job_config, fake_hdfs, tables):
    job = RowCountReconciliationJob(spark, job_config, RUN_DATE,
                                    params={"feeds": "pos_transactions,pos_line_items", "notify": "false"})
    captured = stub_job_io(job, tables)
    _write_landing_evidence(fake_hdfs, job)
    result = job.run()
    assert result.status == STATUS_PARTIAL, result.error
    rows = dict(((r["source_layer"], r["feed_name"]), r) for r in rows_as_dicts(captured[Tables.AUDIT_ROW_COUNT_RECON]))

    txn_raw = rows[("landing", "pos_transactions")]
    assert (txn_raw["source_count"], txn_raw["target_count"], txn_raw["reject_count"]) == (6, 5, 1)
    assert txn_raw["status"] == DQ_PASS and txn_raw["source_object"].endswith("POS_TXN_20240115.ctl")
    lines_raw = rows[("landing", "pos_line_items")]
    assert (lines_raw["source_count"], lines_raw["target_count"], lines_raw["variance"]) == (4, 3, -1)
    assert lines_raw["status"] == DQ_FAIL

    txn_stage = rows[("raw", "pos_transactions")]
    assert (txn_stage["source_count"], txn_stage["target_count"], txn_stage["reject_count"]) == (5, 4, 1)
    assert txn_stage["status"] == DQ_PASS
    assert rows[("raw", "pos_line_items")]["reject_count"] is None   # no staging run recorded

    assert rows[("stage", "pos_transactions")]["reject_count"] == 1      # the VOID receipt
    assert rows[("stage", "pos_transactions")]["status"] == DQ_PASS
    assert rows[("stage", "pos_line_items")]["reject_count"] == 1
    assert rows[("stage", "pos_line_items")]["status"] == DQ_PASS
    assert rows[("stage", "returns")]["status"] == DQ_FAIL
    assert all(r["business_dt"] == DAY for r in rows.values())
    assert result.metrics["hops_fail"] == 2


def test_missing_sources_give_error_and_fail_on_mismatch(spark, job_config, fake_hdfs, tables):
    job = RowCountReconciliationJob(spark, job_config, RUN_DATE,
                                    params={"feeds": "returns", "layers": "landing_to_raw",
                                            "fail_on_mismatch": "true", "notify": "false"})
    tables[Tables.RAW_RETURNS] = table_df(spark, Tables.RAW_RETURNS, [{"return_id": "RTN1", "ingest_dt": DAY}])
    captured = stub_job_io(job, tables)
    result = job.run()
    assert result.status == STATUS_FAILED
    row = rows_as_dicts(captured[Tables.AUDIT_ROW_COUNT_RECON])[0]
    assert row["status"] == DQ_ERROR and row["source_count"] is None and row["target_count"] == 1


def test_tolerance_override_and_unknown_feed(spark, job_config):
    job = RowCountReconciliationJob(spark, job_config, RUN_DATE, params={"tolerance.raw_to_stage": "2.5"})
    assert job.tolerance("raw_to_stage") == 2.5
    assert job.tolerance("stage_to_core") == recon.DEFAULT_TOLERANCES["stage_to_core"]
    bad = RowCountReconciliationJob(spark, job_config, RUN_DATE, params={"feeds": "fax_orders"})
    assert bad.run().status == STATUS_FAILED


def test_ecom_items_reconcile_with_fact_lines(spark, job_config, tables):
    item = {"sku_id": "SKU0000101", "qty": 1, "unit_price": "9.99", "discount_amt": "0.00", "promo_id": None}
    orders = [
        {"order_id": "W0000000001", "order_status": "DELIVERED", "items": [item, item], "order_dt": DAY},
        {"order_id": "W0000000002", "order_status": "CANCELLED", "items": [item], "order_dt": DAY},
        {"order_id": "W0000000003", "order_status": "PLACED", "items": [], "order_dt": DAY},
        {"order_id": "W0000000004", "order_status": "SHIPPED", "items": [item], "order_dt": "2024-01-14"},
    ]
    tables[Tables.STG_ECOM_ORDERS] = table_df(spark, Tables.STG_ECOM_ORDERS, orders)
    tables[Tables.FACT_SALES_LINE] = table_df(spark, Tables.FACT_SALES_LINE, [
        {"sales_line_id": "E1", "source_system": "ECOM_WEBSTORE", "sale_dt": DAY},
        {"sales_line_id": "E2", "source_system": "ECOM_APP", "sale_dt": DAY},
        {"sales_line_id": "P1", "source_system": "POS_STORELINE", "sale_dt": DAY}])
    job = RowCountReconciliationJob(spark, job_config, RUN_DATE, params={"feeds": "ecom_orders",
                                                                         "layers": "stage_to_core"})
    captured = stub_job_io(job, tables)
    assert job.run().status == "SUCCESS"
    row = rows_as_dicts(captured[Tables.AUDIT_ROW_COUNT_RECON])[0]
    assert (row["source_count"], row["reject_count"], row["target_count"], row["status"]) == (3, 1, 2, DQ_PASS)
