"""Tests for store_analytics.ingestion.customer_cdc_ingest (CDC rules, out-of-order changes, PII handling)."""
import pytest

from sa_testkit import sample_rows

from store_analytics.common import hive_utils
from store_analytics.common.constants import STATUS_PARTIAL, STATUS_SUCCESS
from store_analytics.common.table_registry import Tables
from store_analytics.ingestion import customer_cdc_ingest
from store_analytics.ingestion.customer_cdc_ingest import CustomerCdcIngestJob

LANDING = "/data/synthmart/landing/customer_master/20240115/"
CONTROL = "/data/synthmart/control/customer_master/20240115/CUST_CDC_20240115.ctl"
RAW_DIR = "/data/synthmart/raw/customer_master/ingest_dt=2024-01-15"


@pytest.fixture
def registered(monkeypatch):
    calls = []
    monkeypatch.setattr(hive_utils, "add_partition",
                        lambda spark, table, spec, location=None, if_not_exists=True: calls.append((table, spec)))
    return calls


@pytest.fixture
def config(job_config, fake_hdfs):
    return job_config.with_overrides({"ingestion.local_fs_root": fake_hdfs.root})


def test_mask_customer_ref():
    assert customer_cdc_ingest.mask_customer_ref("CRM40021000") == "CRM4****000"
    assert customer_cdc_ingest.mask_customer_ref("abc") == "***"
    assert customer_cdc_ingest.mask_customer_ref(None) == ""


def test_cdc_sequence_problems():
    records = [("A", "2024-01-15 01:00:00"), ("B", "2024-01-15 01:00:00"), ("A", "2024-01-15 03:00:00"),
               ("A", "2024-01-15 02:00:00")]
    assert customer_cdc_ingest.cdc_sequence_problems(records) == ["A"]


def test_cdc_load_with_out_of_order_update(spark, config, fake_hdfs, registered, run_date, caplog):
    files = sample_rows.landing_files("customer_master")
    name = sorted(files)[0]
    lines = files[name].splitlines()
    late = lines[1].split("|")
    late[-1] = "2024-01-14 23:00:00"  # older cdc_ts for a customer already changed earlier in the file
    lines.append("|".join(late))
    text = "\n".join(lines) + "\n"
    fake_hdfs.write_file(LANDING + name, text)
    fake_hdfs.write_file(RAW_DIR + "/CRM_FULL_20240115_00000.dat", "customer_ref|...\n")
    config = config.with_overrides({"feeds.customer_master.control_file": False})
    result = CustomerCdcIngestJob(spark, config, run_date).run()
    assert result.status in (STATUS_SUCCESS, STATUS_PARTIAL), result.error
    metrics = result.metrics
    assert metrics["records_loaded"] == 7
    assert metrics["out_of_order_changes"] >= 1  # the testkit sample carries one of its own
    assert metrics["cdc_updates"] + metrics["cdc_inserts"] + metrics["cdc_deletes"] == 7
    assert metrics["full_extract_files_in_partition"] == 1
    assert fake_hdfs.exists(RAW_DIR + "/CRM_FULL_20240115_00000.dat")  # a re-run never removes the full extract
    assert registered == [(Tables.RAW_CUSTOMER_MASTER, {"ingest_dt": "2024-01-15"})]
    # no raw customer reference in the log, only masked ones
    first_ref = late[0]
    assert first_ref not in caplog.text


def test_rejects_drop_pii(spark, config, fake_hdfs, registered, run_date):
    files = sample_rows.landing_files("customer_master")
    name = sorted(files)[0]
    lines = files[name].splitlines()
    bad = lines[1].split("|")
    bad[0] = "CUST-1"
    lines.append("|".join(bad))
    fake_hdfs.write_file(LANDING + name, "\n".join(lines) + "\n")
    config = config.with_overrides({"feeds.customer_master.control_file": False,
                                    "feeds.customer_master.max_reject_pct": 50.0})
    result = CustomerCdcIngestJob(spark, config, run_date).run()
    assert result.metrics["rejects_by_reason"] == {"INVALID_CUSTOMER_REF": 1}
    reject_text = "".join(fake_hdfs.read_file(p) for p in fake_hdfs.files_under(
        "/data/synthmart/reject/customer_master/20240115/records") if p.endswith(".json"))
    assert "CUST-1" in reject_text
    assert bad[4] not in reject_text  # e-mail column dropped from the reject copy
    assert '"first_name"' not in reject_text


def test_cdc_rules(spark, config, run_date):
    job = CustomerCdcIngestJob(spark, config, run_date)
    good = ["CRM40021000", "L000100200", "Ava", "Testerson", "ava@example.com", "555.0100.2000", "1950-01-14",
            "F", "200 Sample Street", "Port Alder", "R01", "10010", "US", "2016-06-01", "BASIC", "N", "S0101", "U",
            "2024-01-15 01:00:00"]

    def row(**changes):
        values = list(good)
        columns = job.raw_columns()
        for key, value in changes.items():
            values[columns.index(key)] = value
        return tuple(values)

    rows = [
        row(),
        row(cdc_op="D", first_name=None, last_name=None, marketing_opt_in=None, enrollment_date=None),
        row(cdc_op="X"),
        row(cdc_op="I", first_name=None),
        row(cdc_op="I", enrollment_date=None),
        row(gender_cd="Q"),
        row(loyalty_tier="DIAMOND"),
        row(cdc_ts="2024-01-20 00:00:00"),
        row(email="not-an-email"),
    ]
    from pyspark.sql import functions as F
    frame = (spark.createDataFrame(rows, job.raw_schema()).withColumn("_corrupt_record", F.lit(None).cast("string"))
             .withColumn("_source_file", F.lit("x")))
    valid, rejects = job.validate_records(frame, None)
    assert valid.count() == 3  # update, bare delete, malformed e-mail (counted, not rejected)
    assert sorted(r["reject_reason"] for r in rejects.collect()) == sorted([
        "INVALID_CDC_OP", "INSERT_WITHOUT_NAME", "INSERT_WITHOUT_ENROLLMENT", "INVALID_GENDER", "INVALID_TIER",
        "CDC_TS_AFTER_DELIVERY"])
