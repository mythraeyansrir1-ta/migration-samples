"""Tests for store_analytics.monitoring.schema_drift_detector."""
import datetime
import json

import pytest

from sa_testkit.fakes import FakeAlertManager
from sa_testkit.spark_helpers import rows_as_dicts, stub_job_io, table_df
from store_analytics.common.constants import STATUS_SUCCESS
from store_analytics.common.schema_registry import column_names
from store_analytics.common.table_registry import Tables
from store_analytics.monitoring import alerting
from store_analytics.monitoring import schema_drift_detector as drift
from store_analytics.monitoring.schema_drift_detector import SchemaDriftJob

RUN_DATE = datetime.date(2024, 1, 15)


@pytest.mark.parametrize("change, severity", [
    ({"change_type": "REMOVED", "column_name": "x", "expected_type": "INT", "observed_type": None}, "CRITICAL"),
    ({"change_type": "ADDED", "column_name": "x", "expected_type": None, "observed_type": "STRING"}, "WARN"),
    ({"change_type": "POSITION_CHANGED", "column_name": "x", "expected_type": "INT", "observed_type": "INT"},
     "CRITICAL"),
    ({"change_type": "TYPE_CHANGED", "column_name": "x", "expected_type": "INT", "observed_type": "BIGINT"}, "WARN"),
    ({"change_type": "TYPE_CHANGED", "column_name": "x", "expected_type": "DECIMAL(18,2)",
      "observed_type": "DECIMAL(10,2)"}, "CRITICAL"),
    ({"change_type": "TYPE_CHANGED", "column_name": "x", "expected_type": "STRING", "observed_type": "INT"},
     "CRITICAL"),
])
def test_classify_change(change, severity):
    assert drift.classify_change(change)[0] == severity


def test_parse_header():
    assert drift.parse_header('﻿"SKU_ID","UPC" ,product_name\r\n', ",") == ["sku_id", "upc", "product_name"]


@pytest.fixture
def frames(spark):
    from pyspark.sql import functions as F

    returns = (table_df(spark, Tables.FACT_RETURNS, [])
               .drop("is_fraud_suspect")
               .withColumn("refund_amt", F.col("refund_amt").cast("decimal(20,2)"))
               .withColumn("extra_col", F.lit(None).cast("string")))
    return {Tables.DIM_STORE: table_df(spark, Tables.DIM_STORE, []), Tables.FACT_RETURNS: returns}


@pytest.fixture
def alerts(monkeypatch):
    fake = FakeAlertManager()
    monkeypatch.setattr(alerting, "AlertManager", lambda config, dry_run=False: fake)
    return fake


def test_drift_results_per_table(spark, job_config, frames, alerts):
    job = SchemaDriftJob(spark, job_config, RUN_DATE, params={
        "tables": ",".join([Tables.DIM_STORE, Tables.FACT_RETURNS, Tables.DIM_SUPPLIER]), "check_landing": "false",
        "check_avro": "false"})
    captured = stub_job_io(job, frames)
    result = job.run()
    assert result.status == STATUS_SUCCESS, result.error
    rows = rows_as_dicts(captured[Tables.AUDIT_DQ_CHECK_RESULTS])
    by_column = dict(((r["table_name"], r["column_name"]), r) for r in rows)
    assert by_column[(Tables.DIM_STORE, None)]["status"] == "PASS"
    removed = by_column[(Tables.FACT_RETURNS, "is_fraud_suspect")]
    assert removed["status"] == "FAIL" and removed["severity"] == "CRITICAL"
    assert removed["details"]["change_type"] == "REMOVED"
    widened = by_column[(Tables.FACT_RETURNS, "refund_amt")]
    assert widened["status"] == "WARN" and widened["details"]["observed_type"] == "DECIMAL(20,2)"
    assert by_column[(Tables.FACT_RETURNS, "extra_col")]["details"]["change_type"] == "ADDED"
    missing = by_column[(Tables.DIM_SUPPLIER, None)]
    assert missing["status"] == "ERROR"
    assert all(r["rule_type"] == "SCHEMA_DRIFT" for r in rows)
    assert result.metrics["tables_drifted"] == 2 and result.metrics["critical_differences"] == 2
    assert alerts.notifications[0]["severity"] == "CRITICAL"


def test_ignore_columns(spark, job_config, frames, alerts):
    job = SchemaDriftJob(spark, job_config, RUN_DATE, params={
        "tables": Tables.FACT_RETURNS, "check_landing": "false", "check_avro": "false",
        "ignore_columns": "is_fraud_suspect,extra_col,refund_amt"})
    captured = stub_job_io(job, frames)
    assert job.run().status == STATUS_SUCCESS
    assert [r["status"] for r in rows_as_dicts(captured[Tables.AUDIT_DQ_CHECK_RESULTS])] == ["PASS"]
    assert alerts.notifications == []


def test_landing_headers(spark, job_config, fake_hdfs, frames, alerts):
    job = SchemaDriftJob(spark, job_config, RUN_DATE, params={"tables": Tables.DIM_STORE, "check_avro": "false"})
    good = "|".join(column_names(Tables.RAW_POS_TRANSACTIONS))
    fake_hdfs.write_file(job.paths.landing_dir("pos_transactions", RUN_DATE) + "/POS_TXN_S0101_20240115.csv",
                         good + "\nTS01012024011500001|S0101\n")
    renamed = "|".join(c if c != "condition_cd" else "item_condition" for c in column_names(Tables.RAW_RETURNS))
    fake_hdfs.write_file(job.paths.landing_dir("returns", RUN_DATE) + "/RETURNS_20240115.dat", renamed + "\n")
    shuffled = list(reversed(column_names(Tables.RAW_SHIPMENTS)))
    fake_hdfs.write_file(job.paths.landing_dir("shipments", RUN_DATE) + "/SHIPMENTS_20240115.csv",
                         ",".join(shuffled) + "\n")
    captured = stub_job_io(job, frames)
    assert job.run().status == STATUS_SUCCESS
    landing = dict((r["rule_id"], r) for r in rows_as_dicts(captured[Tables.AUDIT_DQ_CHECK_RESULTS])
                   if r["rule_type"] == "LANDING_HEADER")
    assert landing["landing_header.%s" % Tables.RAW_POS_TRANSACTIONS]["status"] == "PASS"
    returns = landing["landing_header.%s" % Tables.RAW_RETURNS]
    assert returns["status"] == "FAIL" and "item_condition" in returns["details"]["note"]
    assert landing["landing_header.%s" % Tables.RAW_SHIPMENTS]["details"]["change_type"] == "HEADER_ORDER"


def test_layers_scope(spark, job_config):
    job = SchemaDriftJob(spark, job_config, RUN_DATE, params={"layers": "audit"})
    assert sorted(job.tables_in_scope()) == sorted([Tables.AUDIT_JOB_RUN_LOG, Tables.AUDIT_DQ_CHECK_RESULTS,
                                                    Tables.AUDIT_ROW_COUNT_RECON, Tables.AUDIT_SLA_BREACH_LOG])
    assert len(SchemaDriftJob(spark, job_config, RUN_DATE).tables_in_scope()) == 60


def test_avro_field_type_mapping():
    assert drift.avro_field_type(["null", "string"]) == "STRING"
    assert drift.avro_field_type({"type": "enum", "name": "E", "symbols": ["A"]}) == "STRING"
    assert drift.avro_field_type("long") == "BIGINT"
    assert drift.avro_field_type({"type": "long", "logicalType": "timestamp-millis"}) == "TIMESTAMP"
    assert drift.avro_field_type(["null", "string", "long"]) == "UNION"


def test_avro_schema_check(spark, job_config, fake_hdfs, sample_data_dir, frames, alerts):
    job = SchemaDriftJob(spark, job_config, RUN_DATE, params={"tables": Tables.DIM_STORE, "check_landing": "false"})
    sample = (sample_data_dir / "schemas" / "loyalty_event.avsc").read_text()
    fake_hdfs.write_file(job.paths.schema_file("loyalty_event"), sample)
    captured = stub_job_io(job, frames)
    assert job.run().status == STATUS_SUCCESS
    avro = [r for r in rows_as_dicts(captured[Tables.AUDIT_DQ_CHECK_RESULTS]) if r["rule_type"] == "AVRO_SCHEMA"]
    assert [r["status"] for r in avro] == ["PASS"]

    evolved = json.loads(sample)
    evolved["fields"] = [f for f in evolved["fields"] if f["name"] != "reason_cd"]
    evolved["fields"].append({"name": "partner_id", "type": ["null", "string"], "default": None})
    for field in evolved["fields"]:
        if field["name"] == "points":
            field["type"] = "double"
    fake_hdfs.write_file(job.paths.schema_file("loyalty_event"), json.dumps(evolved))
    job = SchemaDriftJob(spark, job_config, RUN_DATE, params={"tables": Tables.DIM_STORE, "check_landing": "false"})
    captured = stub_job_io(job, frames)
    job.run()
    avro = dict((r["column_name"], r) for r in rows_as_dicts(captured[Tables.AUDIT_DQ_CHECK_RESULTS])
                if r["rule_type"] == "AVRO_SCHEMA")
    assert avro["reason_cd"]["status"] == "FAIL" and avro["points"]["details"]["observed_type"] == "DOUBLE"
    assert avro["partner_id"]["details"]["change_type"] == "ADDED"


def test_missing_avro_schema_is_an_error(spark, job_config, fake_hdfs, frames, alerts):
    job = SchemaDriftJob(spark, job_config, RUN_DATE, params={"tables": Tables.DIM_STORE, "check_landing": "false"})
    captured = stub_job_io(job, frames)
    job.run()
    avro = [r for r in rows_as_dicts(captured[Tables.AUDIT_DQ_CHECK_RESULTS]) if r["rule_type"] == "AVRO_SCHEMA"]
    assert avro[0]["status"] == "ERROR"
