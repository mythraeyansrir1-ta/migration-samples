"""Tests for engineering.core.dim_customer_scd2 (CRM CDC -> SCD2 member dimension)."""
import datetime

import pytest

from store_analytics.common.constants import STATUS_SKIPPED, STATUS_SUCCESS
from store_analytics.common.exceptions import DataQualityError, PartitionNotFoundError
from store_analytics.common.table_registry import Tables
from store_analytics.engineering.core import dim_customer_scd2 as dcs
from store_analytics.engineering.core.scd2_utils import compute_scd_hash, current_versions

from sa_testkit.builders import dim_customer_df, stg_customer_cdc_df
from sa_testkit.spark_helpers import create_df, rows_as_dicts, stub_job_io, table_df

pytestmark = pytest.mark.spark

RUN_DATE = datetime.date(2024, 1, 15)


def rehashed_dim(spark):
    dim = dim_customer_df(spark)
    return compute_scd_hash(dim.drop("scd_hash"), list(dcs.TRACKED_COLUMNS)).select(*dim.columns)


def cdc_rows(spark, extra=()):
    rows = rows_as_dicts(stg_customer_cdc_df(spark))
    rows.extend(extra)
    return table_df(spark, Tables.STG_CUSTOMER_CDC, rows)


def versions(df):
    result = {}
    for row in rows_as_dicts(df, order_by=["customer_ref", "effective_start_ts"]):
        result.setdefault(row["customer_ref"], []).append(row)
    return result


def cdc_record(customer_ref, op, cdc_ts, **overrides):
    base = [r for r in rows_as_dicts(dim_customer_df_cache["frame"]) if r["customer_ref"] == customer_ref]
    row = dict(base[-1]) if base else {}
    record = {key: row.get(key) for key in ("customer_ref", "loyalty_id", "first_name", "last_name", "email_hash",
                                            "email_domain", "phone_hash", "birth_year", "gender_cd", "address",
                                            "enrollment_date", "loyalty_tier", "marketing_opt_in",
                                            "preferred_store_id")}
    record.update({"customer_ref": customer_ref, "cdc_op": op, "cdc_ts": cdc_ts, "ingest_dt": "2024-01-15"})
    record.update(overrides)
    return record


dim_customer_df_cache = {}


@pytest.fixture(autouse=True)
def _sample_dim(spark):
    dim_customer_df_cache["frame"] = dim_customer_df(spark)
    yield


def test_age_band_expression_matches_udf(spark):
    from store_analytics.common.udfs import age_band
    years = [None, 1940, 1950, 1959, 1960, 1969, 1979, 1989, 1999, 2006, 2010]
    frame = create_df(spark, [{"birth_year": y} for y in years], "birth_year INT")
    result = rows_as_dicts(frame.withColumn("band", dcs.age_band_expr("birth_year", 2024)))
    assert [r["band"] for r in result] == [age_band(y, 2024) for y in years]


def test_validation_repairs_soft_problems(spark):
    extra = [cdc_record("CRM40021002", "X", "2024-01-15 02:00:00"),
             cdc_record("CRM4002", "U", "2024-01-15 02:00:00"),
             cdc_record("CRM40021002", "U", None),
             cdc_record("CRM40021002", "u", "2024-01-15 03:00:00", gender_cd="q", birth_year=2015,
                        loyalty_tier="DIAMOND", preferred_store_id="STORE1")]
    valid, rejected = dcs.validate_cdc_records(cdc_rows(spark, extra), 2024)
    assert sorted(r["reject_reason"] for r in rows_as_dicts(rejected)) == ["BAD_CUSTOMER_REF", "MISSING_CDC_TS",
                                                                         "UNKNOWN_CDC_OP"]
    repaired = [r for r in rows_as_dicts(valid) if r["customer_ref"] == "CRM40021002"][0]
    assert repaired["cdc_op"] == "U" and repaired["gender_cd"] == "U" and repaired["birth_year"] is None
    assert repaired["loyalty_tier"] == "BASIC" and repaired["_sa_tier_repaired"] is True
    assert repaired["preferred_store_id"] is None


def test_op_reconciliation_and_masking(spark):
    dim = rehashed_dim(spark)
    extra = [cdc_record("CRM40021002", "I", "2024-01-15 04:00:00", loyalty_tier="SILVER"),
             cdc_record("CRM40021099", "U", "2024-01-15 04:00:00", loyalty_id="L000100999", first_name="Ivy")]
    incoming, _ = dcs.prepare_incoming_customers(cdc_rows(spark, extra), current_versions(dim), 2024)
    ops = dict(((r["customer_ref"], str(r["cdc_ts"])), r) for r in rows_as_dicts(incoming))
    assert ops[("CRM40021002", "2024-01-15 04:00:00")]["effective_op"] == "U"
    assert ops[("CRM40021099", "2024-01-15 04:00:00")]["effective_op"] == "I"
    deleted = ops[("CRM40021012", "2024-01-15 01:19:24")]
    assert deleted["is_deleted"] and deleted["first_name"] is None and deleted["email_hash"] is None
    assert deleted["address"]["line1"] is None and deleted["address"]["postal_cd"] == "10010"
    assert deleted["contact_channels"] == [] and deleted["marketing_opt_in"] is False
    opted_in = ops[("CRM40021001", "2024-01-15 01:01:37")]
    assert opted_in["contact_channels"] == ["EMAIL", "SMS"] and opted_in["age_band"] == "65+"


def test_merge_of_the_sample_cdc_day(spark):
    dim = rehashed_dim(spark)
    incoming, _ = dcs.prepare_incoming_customers(cdc_rows(spark), current_versions(dim), 2024)
    result = dcs.merge_customer_cdc(dim, incoming.drop("op_reinterpreted", "_sa_tier_repaired", "effective_op"), 2024,
                                    load_ts="2024-01-15 03:10:00")
    assert (result.inserted, result.updated, result.deleted, result.unchanged) == (1, 1, 1, 7)
    assert result.details["unchanged_records"] == 3
    found = versions(result.dimension_df)
    assert [v["marketing_opt_in"] for v in found["CRM40021001"]] == [False, True]
    assert found["CRM40021001"][0]["effective_end_ts"] == datetime.datetime(2024, 1, 15, 1, 1, 36)
    ruby = found["CRM40021012"]
    assert [v["is_deleted"] for v in ruby] == [False, True] and ruby[-1]["is_current"]
    ivy = found["CRM40021026"]
    assert len(ivy) == 1 and ivy[0]["loyalty_id"] == "L000100642" and ivy[0]["customer_sk"] in (12, 13, 14)
    assert len(found["CRM40021003"]) == 1, "the replayed older update must not open a version"
    assert all(v["age_band"] for vs in found.values() for v in vs)


def test_reactivation_after_delete(spark):
    dim = rehashed_dim(spark)
    extra = [cdc_record("CRM40021030", "U", "2024-01-15 05:00:00", first_name="Theo", last_name="Placeholder",
                        email_hash="ab" * 32, loyalty_tier="BASIC")]
    incoming, _ = dcs.prepare_incoming_customers(cdc_rows(spark, extra), current_versions(dim), 2024)
    result = dcs.merge_customer_cdc(dim, incoming.drop("op_reinterpreted", "_sa_tier_repaired", "effective_op"), 2024)
    theo = versions(result.dimension_df)["CRM40021030"]
    assert [v["is_deleted"] for v in theo] == [False, True, False]
    assert theo[-1]["contact_channels"] == ["EMAIL"]
    movements = dcs.tier_movements(dim, result.dimension_df)
    assert movements["reactivations"] == 1


def test_loyalty_conflicts_and_history_helpers(spark):
    dim = rehashed_dim(spark)
    clash = dim.where("customer_sk = 1").withColumn("customer_ref", dim["customer_ref"].substr(1, 3)) \
        .withColumn("customer_sk", dim["customer_sk"] + 500)
    conflicts = rows_as_dicts(dcs.loyalty_id_conflicts(dim.union(clash)))
    assert [c["loyalty_id"] for c in conflicts] == ["L000100200"]
    history = rows_as_dicts(dcs.describe_member_history(dim, "CRM40021024"))
    assert [h["version_nbr"] for h in history] == [1, 2] and [h["loyalty_tier"] for h in history] == ["SILVER", "GOLD"]
    assert dcs.as_of_member_count(dim, datetime.date(2024, 1, 15)) == 8
    assert dcs.as_of_member_count(dim, datetime.date(2024, 1, 5)) == 9


def test_job_end_to_end(spark, job_config):
    job = dcs.DimCustomerScd2Job(spark, job_config, RUN_DATE)
    captured = stub_job_io(job, {Tables.STG_CUSTOMER_CDC: stg_customer_cdc_df(spark),
                                 Tables.DIM_CUSTOMER: rehashed_dim(spark)})
    result = job.run(raise_on_failure=True)
    assert result.status == STATUS_SUCCESS
    metrics = result.metrics
    assert metrics["cdc_records"] == 6 and metrics["rejected_records"] == 0
    assert metrics["scd2_inserted"] == 1 and metrics["scd2_deleted"] == 1 and metrics["scd2_updated"] == 1
    assert metrics["cdc_u"] == 4 and metrics["cdc_d"] == 1 and metrics["cdc_i"] == 1
    assert metrics["members"] == 10 and metrics["loyalty_id_conflicts"] == 0
    assert captured[Tables.DIM_CUSTOMER].count() == 14
    assert spark.conf.get("hive.enforce.bucketing") == "true"


def test_job_requires_a_cdc_partition(spark, job_config):
    job = dcs.DimCustomerScd2Job(spark, job_config, datetime.date(2024, 1, 16))
    stub_job_io(job, {Tables.STG_CUSTOMER_CDC: stg_customer_cdc_df(spark), Tables.DIM_CUSTOMER: rehashed_dim(spark)})
    with pytest.raises(PartitionNotFoundError):
        job.run(raise_on_failure=True)
    relaxed = dcs.DimCustomerScd2Job(spark, job_config, datetime.date(2024, 1, 16),
                                     params={"allow_empty_cdc": "true"})
    stub_job_io(relaxed, {Tables.STG_CUSTOMER_CDC: stg_customer_cdc_df(spark),
                          Tables.DIM_CUSTOMER: rehashed_dim(spark)})
    assert relaxed.run(raise_on_failure=True).status == STATUS_SKIPPED
    lookback = dcs.DimCustomerScd2Job(spark, job_config, datetime.date(2024, 1, 16),
                                      params={"cdc_lookback_days": "1", "allow_empty_cdc": "true"})
    assert lookback.cdc_window() == ("2024-01-15", "2024-01-16")


def test_job_fails_when_too_many_records_are_rejected(spark, job_config):
    bad = [cdc_record("CRM40021002", "Z", "2024-01-15 0%d:00:00" % i) for i in range(3)]
    job = dcs.DimCustomerScd2Job(spark, job_config, RUN_DATE)
    stub_job_io(job, {Tables.STG_CUSTOMER_CDC: cdc_rows(spark, bad), Tables.DIM_CUSTOMER: rehashed_dim(spark)})
    with pytest.raises(DataQualityError) as err:
        job.run(raise_on_failure=True)
    assert err.value.rule_id == "DIM_CUSTOMER_CDC_REJECTS"
