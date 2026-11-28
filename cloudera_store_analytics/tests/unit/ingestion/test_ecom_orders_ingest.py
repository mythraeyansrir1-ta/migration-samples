"""Tests for store_analytics.ingestion.ecom_orders_ingest (corrupt-record quarantine, rewrite publishing)."""
import json

import pytest

from sa_testkit import sample_rows

from store_analytics.common import hive_utils
from store_analytics.common.constants import STATUS_PARTIAL, STATUS_SUCCESS
from store_analytics.common.table_registry import Tables
from store_analytics.ingestion import ecom_orders_ingest
from store_analytics.ingestion.ecom_orders_ingest import EcomOrdersIngestJob

LANDING = "/data/synthmart/landing/ecom_orders/20240115/"
RAW_DIR = "/data/synthmart/raw/ecom_orders/ingest_dt=2024-01-15"
TRUNCATED = '{"order_id":"W5100039999","order_ts":"2024-01-15T23:59:58.000Z","items":[{"sku_id":"SKU0000101",'


@pytest.fixture
def registered(monkeypatch):
    calls = []
    monkeypatch.setattr(hive_utils, "add_partition",
                        lambda spark, table, spec, location=None, if_not_exists=True: calls.append((table, spec)))
    return calls


@pytest.fixture
def config(job_config, fake_hdfs):
    return job_config.with_overrides({"ingestion.local_fs_root": fake_hdfs.root,
                                      "feeds.ecom_orders.max_reject_pct": 50.0})


def order(**changes):
    record = json.loads(sample_rows.landing_files("ecom_orders")["ECOM_ORDERS_20240115.json"].splitlines()[0])
    record.update(changes)
    return json.dumps(record)


def test_merchandise_total():
    items = [{"qty": 2, "unit_price": 10.0, "discount_amt": 1.5}, {"qty": 1, "unit_price": 3.25}]
    assert ecom_orders_ingest.merchandise_total(items) == 21.75
    assert ecom_orders_ingest.merchandise_total(None) == 0.0


def test_lineage():
    assert EcomOrdersIngestJob.output_tables == (Tables.RAW_ECOM_ORDERS,)
    assert EcomOrdersIngestJob.pipeline == "daily_sales"


def test_truncated_line_is_quarantined_and_partition_rewritten(spark, config, fake_hdfs, registered, run_date):
    text = sample_rows.landing_files("ecom_orders")["ECOM_ORDERS_20240115.json"] + TRUNCATED + "\n"
    fake_hdfs.write_file(LANDING + "ECOM_ORDERS_20240115.json", text)
    result = EcomOrdersIngestJob(spark, config, run_date).run()
    assert result.status in (STATUS_SUCCESS, STATUS_PARTIAL), result.error
    metrics = result.metrics
    assert metrics["records_read"] == 3
    assert metrics["records_rejected"] == 1
    assert metrics["rejects_by_reason"] == {"MALFORMED_RECORD": 1}
    assert metrics["publish_mode"] == "rewrite"
    assert metrics["orders"] == 2
    raw_files = [p for p in fake_hdfs.files_under(RAW_DIR) if "ECOM_ORDERS_valid_20240115" in p]
    assert len(raw_files) == 1
    rows = [json.loads(line) for line in fake_hdfs.read_file(raw_files[0]).splitlines() if line]
    assert len(rows) == 2 and all(r["order_id"].startswith("W") for r in rows)
    assert isinstance(rows[0]["items"], list)
    assert fake_hdfs.exists("/data/synthmart/archive/ecom_orders/20240115/ECOM_ORDERS_20240115.json")
    assert not fake_hdfs.exists(LANDING + "ECOM_ORDERS_20240115.json")
    assert registered == [(Tables.RAW_ECOM_ORDERS, {"ingest_dt": "2024-01-15"})]


def test_clean_delivery_is_moved(spark, config, fake_hdfs, registered, run_date):
    fake_hdfs.write_file(LANDING + "ECOM_ORDERS_20240115.json",
                         sample_rows.landing_files("ecom_orders")["ECOM_ORDERS_20240115.json"])
    fake_hdfs.write_file(LANDING + "ECOM_ORDERS_20240115_07.json", order(order_status="SHIPPED") + "\n")
    result = EcomOrdersIngestJob(spark, config, run_date).run()
    assert result.status in (STATUS_SUCCESS, STATUS_PARTIAL), result.error
    assert result.metrics["publish_mode"] == "move"
    assert result.metrics["repeated_order_ids"] == 1
    assert fake_hdfs.exists(RAW_DIR + "/ECOM_ORDERS_20240115_07.json")


def test_order_rules(spark, config, run_date):
    job = EcomOrdersIngestJob(spark, config, run_date)
    lines = [
        order(),
        order(order_id="X1"),
        order(items=[]),
        order(items=[{"sku_id": "SKU0000101", "qty": 0, "unit_price": 5.0, "discount_amt": 0.0, "promo_id": None}]),
        order(channel="STORE"),
        order(payment={"method": "CREDIT", "amount": 10.0, "currency_cd": "EUR"}),
        order(order_ts="2024-01-15 10:00"),
        order(order_status="LOST"),
        order(customer_ref=None, loyalty_id=None),
    ]
    from pyspark.sql import functions as F
    frame = (spark.read.schema(job._schema_with_corrupt()).json(spark.sparkContext.parallelize(lines))
             .withColumn("_source_file", F.lit("x")))
    valid, rejects = job.validate_records(frame, None)
    reasons = sorted(r["reject_reason"] for r in rejects.collect())
    assert reasons == sorted(["INVALID_ORDER_ID", "MISSING_ITEMS", "INVALID_ITEM", "INVALID_CHANNEL",
                              "INVALID_CURRENCY", "INVALID_ORDER_TS", "INVALID_ORDER_STATUS"])
    assert valid.count() == 2  # guest checkout is valid
