"""Tests for store_analytics.ingestion.merch_supply_ingest (price changes, shipments, returns)."""
import pytest

from sa_testkit import sample_rows

from store_analytics.common import hive_utils
from store_analytics.common.constants import STATUS_PARTIAL, STATUS_SUCCESS
from store_analytics.common.table_registry import Tables
from store_analytics.ingestion import merch_supply_ingest as msi
from store_analytics.ingestion.merch_supply_ingest import PriceHistoryIngestJob, ReturnsIngestJob, ShipmentsIngestJob


@pytest.fixture
def registered(monkeypatch):
    calls = []
    monkeypatch.setattr(hive_utils, "add_partition",
                        lambda spark, table, spec, location=None, if_not_exists=True: calls.append((table, spec)))
    return calls


@pytest.fixture
def config(job_config, fake_hdfs):
    return job_config.with_overrides({"ingestion.local_fs_root": fake_hdfs.root})


def land(fake_hdfs, feed, extra=()):
    files = sample_rows.landing_files(feed)
    name = sorted(files)[0]
    fake_hdfs.write_file("/data/synthmart/landing/%s/20240115/%s" % (feed, name),
                         files[name] + "".join(line + "\n" for line in extra))
    return name


def frame_of(spark, job, rows):
    from pyspark.sql import functions as F
    return (spark.createDataFrame([tuple(r) for r in rows], job.raw_schema())
            .withColumn("_corrupt_record", F.lit(None).cast("string")).withColumn("_source_file", F.lit("x")))


def reasons(job, frame):
    valid, rejects = job.validate_records(frame, None)
    return valid.count(), sorted(r["reject_reason"] for r in rejects.collect())


def test_pure_helpers():
    assert msi.date_range_valid("2024-01-14", "9999-12-31")
    assert msi.date_range_valid("2024-01-14", None)
    assert not msi.date_range_valid("2024-01-14", "2024-01-10")
    assert not msi.date_range_valid(None, None)
    assert msi.over_received(100, 111)
    assert not msi.over_received(100, 110)
    assert not msi.over_received(100, None)


def test_lineage():
    assert PriceHistoryIngestJob.output_tables == (Tables.RAW_PRICE_HISTORY,)
    assert ShipmentsIngestJob.pipeline == "inventory_replenishment"
    assert ReturnsIngestJob.job_name == "ingest_returns"


# ---------------------------------------------------------------------------------------------
# price history
# ---------------------------------------------------------------------------------------------
def test_price_history_load_flags_inverted_range(spark, config, fake_hdfs, registered, run_date):
    land(fake_hdfs, "price_history",
         extra=["SKU0000101,ALL,REGULAR,4.79,2024-01-20,2024-01-18,COST_INCREASE,2024-01-15 19:00:00",
                "SKU0000137,S0112,CLEARANCE,11.99,2024-01-21,9999-12-31,CLEARANCE,2024-01-15 19:30:00"])
    config = config.with_overrides({"feeds.price_history.max_reject_pct": 50.0})
    result = PriceHistoryIngestJob(spark, config, run_date).run()
    assert result.status == STATUS_PARTIAL, result.error
    metrics = result.metrics
    assert metrics["rejects_by_reason"] == {"INVALID_DATE_RANGE": 1}
    assert metrics["overlapping_open_prices"] == 1
    assert metrics["clearance_changes"] == 2
    assert metrics["chain_wide_changes"] == 0
    # move mode keeps the delivered file (with the bad row) in raw; staging repeats the rule
    assert fake_hdfs.exists("/data/synthmart/raw/price_history/ingest_dt=2024-01-15/PRICE_CHANGES_20240115.csv")
    assert registered == [(Tables.RAW_PRICE_HISTORY, {"ingest_dt": "2024-01-15"})]


def test_price_rules(spark, config, run_date):
    job = PriceHistoryIngestJob(spark, config, run_date)
    good = ["SKU0000101", "ALL", "REGULAR", "4.99", "2024-01-14", "9999-12-31", "ANNUAL_PRICE_REVIEW",
            "2024-01-13 22:00:00"]
    rows = [good, list(good), list(good), list(good), list(good)]
    rows[1][1] = "STORE7"
    rows[2][2] = "PROMO"
    rows[3][3] = "-1"
    rows[4][5] = None
    valid, found = reasons(job, frame_of(spark, job, rows))
    assert valid == 2  # open end without a date is allowed
    assert found == ["INVALID_PRICE", "INVALID_PRICE_TYPE", "INVALID_STORE_ID"]


# ---------------------------------------------------------------------------------------------
# shipments
# ---------------------------------------------------------------------------------------------
def test_shipments_load(spark, config, fake_hdfs, registered, run_date):
    land(fake_hdfs, "shipments")
    result = ShipmentsIngestJob(spark, config, run_date).run()
    assert result.status in (STATUS_SUCCESS, STATUS_PARTIAL), result.error
    metrics = result.metrics
    assert metrics["records_loaded"] == 6
    assert metrics["shipments"] == 6
    assert metrics["status_received"] == 2
    assert metrics["short_receipts"] >= 1
    assert metrics["units_shipped"] == 270
    assert fake_hdfs.exists("/data/synthmart/archive/shipments/20240115/SHIPMENTS_20240115.csv")


def test_shipment_rules(spark, config, run_date):
    job = ShipmentsIngestJob(spark, config, run_date)
    good = ["SHP000800101", "PO03400101", "SUP10014", "DC01", "S0101", "SKU0000124", "24", "24",
            "2024-01-10 06:30:00", "2024-01-12", "2024-01-12 14:05:00", "CRR01", "RECEIVED"]
    variants = {7: "40", 3: "DC09", 12: "LOST", 10: None, 11: "CRR99"}
    rows = [good]
    for index, value in variants.items():
        row = list(good)
        row[index] = value
        rows.append(row)
    received_early = list(good)
    received_early[10] = "2024-01-09 06:30:00"
    rows.append(received_early)
    valid, found = reasons(job, frame_of(spark, job, rows))
    assert valid == 1
    assert found == sorted(["OVER_RECEIVED", "INVALID_ORIGIN_DC", "INVALID_STATUS", "RECEIVED_WITHOUT_RECEIPT",
                            "INVALID_CARRIER", "RECEIVED_BEFORE_SHIP"])


# ---------------------------------------------------------------------------------------------
# returns
# ---------------------------------------------------------------------------------------------
def test_returns_high_value_no_receipt(spark, config, fake_hdfs, registered, run_date):
    land(fake_hdfs, "returns",
         extra=["RTN000900199|||S0101|SKU0000124|4|319.96|NO_RECEIPT|2024-01-15 18:00:00|STORE|NEW|N"])
    result = ReturnsIngestJob(spark, config, run_date).run()
    assert result.status in (STATUS_SUCCESS, STATUS_PARTIAL), result.error
    assert result.metrics["no_receipt_returns"] == 2
    assert result.metrics["high_value_no_receipt_returns"] == 1
    assert result.metrics["online_returns"] == 1
    assert result.metrics["refund_amt_total"] == round(69.99 + 49.99 + 22.49 + 159.98 + 319.96, 2)


def test_return_rules(spark, config, run_date):
    job = ReturnsIngestJob(spark, config, run_date)
    good = ["RTN000900101", "TS01012024011400001", None, "S0101", "SKU0000124", "1", "69.99", "DEFECTIVE",
            "2024-01-15 12:05:51", "STORE", "OPENED", "N"]
    no_ref = list(good)
    no_ref[1] = None
    web = list(good)
    web[1], web[9] = None, "WEB"
    damaged = list(good)
    damaged[10], damaged[11] = "DAMAGED", "Y"
    zero = list(good)
    zero[5] = "0"
    reason = list(good)
    reason[7] = "BROKEN"
    valid, found = reasons(job, frame_of(spark, job, [good, no_ref, web, damaged, zero, reason]))
    assert valid == 1
    assert found == sorted(["NO_ORIGINAL_REFERENCE", "NO_ORIGINAL_REFERENCE", "DAMAGED_RESTOCKED",
                            "INVALID_RETURN_QTY", "INVALID_REASON"])
