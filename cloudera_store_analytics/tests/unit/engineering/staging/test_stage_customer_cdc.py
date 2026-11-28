"""Unit tests for engineering.staging.stage_customer_cdc."""
import datetime

import pytest

from store_analytics.common.table_registry import Tables
from store_analytics.common.udfs import hash_pii
from store_analytics.engineering.staging.stage_customer_cdc import (
    StageCustomerCdcJob,
    flag_out_of_order,
    latest_cdc_per_customer,
    mask_and_standardize_customers,
)

from sa_testkit import sample_rows
from sa_testkit.builders import raw_df
from sa_testkit.spark_helpers import assert_matches_table_schema, stub_job_io

pytestmark = pytest.mark.spark


def _raw(spark, rows=None):
    return raw_df(spark, "customer_master", rows if rows is not None else sample_rows.raw_customer_master_rows())


def test_mask_and_standardize_matches_stage_sample(spark):
    out = mask_and_standardize_customers(_raw(spark), salt="")
    assert not set(["email", "phone", "birth_date"]) & set(out.columns)
    expected = sample_rows.stg_customer_cdc_rows()
    rows = out.collect()
    for row, exp in zip(rows, expected):
        assert row["customer_ref"] == exp["customer_ref"]
        assert row["email_hash"] == exp["email_hash"]
        assert row["email_domain"] == exp["email_domain"]
        assert row["phone_hash"] == exp["phone_hash"]
        assert row["birth_year"] == exp["birth_year"]
        assert row["address"]["postal_cd"] == exp["address"]["postal_cd"]
        assert row["marketing_opt_in"] == exp["marketing_opt_in"]
        assert row["cdc_ts"] == exp["cdc_ts"]
        assert len(row["record_hash"]) == 64


def test_salt_and_standardization_rules(spark):
    raw = dict(sample_rows.raw_customer_master_rows()[0])
    raw.update({"email": "  Ava.Testerson@Example.COM ", "phone": "1-555-555-0123", "gender_cd": "female",
                "loyalty_tier": "gld", "first_name": "  Ava   Marie ", "birth_date": "2019-01-01",
                "cdc_op": "update", "marketing_opt_in": ""})
    row = mask_and_standardize_customers(_raw(spark, [raw]), salt="pepper").collect()[0]
    assert row["email_hash"] == hash_pii("ava.testerson@example.com", salt="pepper")
    assert row["email_domain"] == "example.com"
    assert row["phone_hash"] == hash_pii("5555550123", salt="pepper")
    assert row["gender_cd"] == "F"
    assert row["loyalty_tier"] == "GOLD"
    assert row["first_name"] == "Ava Marie"
    assert row["birth_year"] is None          # five years old - not a plausible member
    assert row["cdc_op"] == "U"
    assert row["marketing_opt_in"] is False


def test_latest_cdc_and_out_of_order(spark):
    schema = "customer_ref STRING, cdc_op STRING, cdc_ts TIMESTAMP, _file_seq LONG"
    ts = datetime.datetime
    df = spark.createDataFrame([("CRM40021003", "U", ts(2024, 1, 15, 1, 4, 51), 1),
                                ("CRM40021003", "U", ts(2024, 1, 14, 22, 15, 3), 2),
                                ("CRM40021012", "U", ts(2024, 1, 15, 1, 19, 24), 3),
                                ("CRM40021012", "D", ts(2024, 1, 15, 1, 19, 24), 4)], schema)
    latest = dict((r["customer_ref"], r) for r in latest_cdc_per_customer(df).collect())
    assert latest["CRM40021003"]["cdc_ts"].day == 15
    assert latest["CRM40021012"]["cdc_op"] == "D"
    flagged = dict((r["_file_seq"], r["out_of_order"]) for r in flag_out_of_order(df).collect())
    assert flagged == {1: False, 2: True, 3: False, 4: False}


def test_job_stages_every_change(spark, job_config, run_date):
    job = StageCustomerCdcJob(spark, job_config, run_date, params={"write_rejects": "false"})
    captured = stub_job_io(job, {Tables.RAW_CUSTOMER_MASTER: _raw(spark)})
    result = job.run(raise_on_failure=True)
    out = captured[Tables.STG_CUSTOMER_CDC]
    assert_matches_table_schema(out, Tables.STG_CUSTOMER_CDC)
    assert out.count() == 6
    metrics = result.metrics
    assert metrics["out_of_order_records"] == 1
    assert metrics["cdc_ops.D"] == 1 and metrics["cdc_ops.I"] == 1 and metrics["cdc_ops.U"] == 4
    assert metrics["customers_with_multiple_changes"] == 1


def test_collapse_to_latest_and_rejects(spark, job_config, run_date):
    rows = sample_rows.raw_customer_master_rows()
    bad = dict(rows[0], customer_ref="CUST-1", cdc_ts="2024-01-15 03:00:00")
    resend = dict(rows[1])
    config = job_config.with_overrides({"staging.customer_cdc.collapse_to_latest": True})
    job = StageCustomerCdcJob(spark, config, run_date,
                              params={"write_rejects": "false", "ignore_reject_threshold": "true"})
    captured = stub_job_io(job, {Tables.RAW_CUSTOMER_MASTER: _raw(spark, rows + [bad, resend])})
    result = job.run(raise_on_failure=True)
    assert result.metrics["rejects.BAD_CUSTOMER_REF"] == 1
    out = captured[Tables.STG_CUSTOMER_CDC]
    assert out.count() == 5
    assert out.filter("customer_ref = 'CRM40021003'").collect()[0]["cdc_ts"].day == 15
