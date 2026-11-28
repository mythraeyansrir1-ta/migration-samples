"""Tests for engineering.core.dim_supplier_builder (ERP extract mocked, no JDBC)."""
import datetime
from decimal import Decimal

import pytest

from store_analytics.common import business_rules
from store_analytics.common.constants import STATUS_SUCCESS
from store_analytics.common.exceptions import ConfigError, DataQualityError
from store_analytics.common.table_registry import Tables
from store_analytics.engineering.core import dim_supplier_builder as dsup

from sa_testkit.builders import dim_supplier_df
from sa_testkit.spark_helpers import create_df, rows_as_dicts, stub_job_io

pytestmark = pytest.mark.spark

ERP_DDL = ("SUPPLIER_ID STRING, SUPPLIER_NAME STRING, COUNTRY_CODE STRING, LEAD_TIME_DAYS INT, MIN_ORDER_QTY INT, "
           "PAYMENT_TERMS_CD STRING, VENDOR_RATING DECIMAL(5,2), STATUS_CD STRING, LAST_MODIFIED_TS TIMESTAMP")
RUN_DATE = datetime.date(2024, 1, 15)


def erp_rows(spark, extra=(), drop=()):
    rows = []
    for row in rows_as_dicts(dim_supplier_df(spark)):
        if row["supplier_id"] in drop:
            continue
        rows.append({"SUPPLIER_ID": row["supplier_id"], "SUPPLIER_NAME": row["supplier_name"],
                     "COUNTRY_CODE": row["country_cd"].lower(), "LEAD_TIME_DAYS": row["lead_time_days"],
                     "MIN_ORDER_QTY": row["min_order_qty"], "PAYMENT_TERMS_CD": row["payment_terms"],
                     "VENDOR_RATING": row["rating"], "STATUS_CD": "A" if row["active_flag"] else "I",
                     "LAST_MODIFIED_TS": "2023-12-01 10:00:00"})
    rows.extend(extra)
    return create_df(spark, rows, ERP_DDL)


def test_rating_band_expression_matches_business_rule(spark):
    ratings = [None, "0.50", "2.49", "2.50", "3.49", "3.50", "4.49", "4.50", "5.00"]
    frame = create_df(spark, [{"rating": r} for r in ratings], "rating DECIMAL(3,2)")
    bands = [r["band"] for r in rows_as_dicts(frame.withColumn("band", dsup.rating_band_expr()))]
    assert bands == [business_rules.rating_band(r) for r in ratings]


def test_normalization_and_validation(spark):
    extra = [
        {"SUPPLIER_ID": " sup20001 ", "SUPPLIER_NAME": "Willow  Bend   Farms", "COUNTRY_CODE": "us",
         "LEAD_TIME_DAYS": 400, "MIN_ORDER_QTY": 0, "PAYMENT_TERMS_CD": "net 30", "VENDOR_RATING": "7.10",
         "STATUS_CD": "h", "LAST_MODIFIED_TS": "2024-01-10 08:00:00"},
        {"SUPPLIER_ID": "SUP20001", "SUPPLIER_NAME": "Willow Bend Farms (old)", "COUNTRY_CODE": "US",
         "LEAD_TIME_DAYS": 3, "MIN_ORDER_QTY": 6, "PAYMENT_TERMS_CD": "N45", "VENDOR_RATING": "3.00",
         "STATUS_CD": "A", "LAST_MODIFIED_TS": "2023-01-10 08:00:00"},
        {"SUPPLIER_ID": "V-77", "SUPPLIER_NAME": "Bad Id Ltd", "COUNTRY_CODE": "US", "STATUS_CD": "A"},
        {"SUPPLIER_ID": "SUP20002", "SUPPLIER_NAME": "Nowhere Co", "COUNTRY_CODE": "USA", "STATUS_CD": "A",
         "LEAD_TIME_DAYS": None, "PAYMENT_TERMS_CD": " "},
    ]
    valid, rejected = dsup.normalize_supplier_extract(erp_rows(spark, extra), extract_ts="2024-01-16 00:30:00")
    rows = dict((r["supplier_id"], r) for r in rows_as_dicts(valid))
    farm = rows["SUP20001"]
    assert farm["supplier_name"] == "Willow Bend Farms" and farm["country_cd"] == "US"
    assert farm["lead_time_days"] == dsup.MAX_LEAD_TIME_DAYS and farm["min_order_qty"] == 1
    assert farm["payment_terms"] == "NET30" and farm["rating"] is None and farm["rating_band"] == "UNRATED"
    assert farm["active_flag"] is True
    assert rows["SUP10018"]["active_flag"] is False and rows["SUP10019"]["rating_band"] == "PREFERRED"
    assert rows["SUP10013"]["payment_terms"] == "2/10NET30"
    reasons = dict((r["supplier_id"], r["reject_reason"]) for r in rows_as_dicts(rejected))
    assert reasons == {"V-77": "BAD_SUPPLIER_ID", "SUP20002": "BAD_COUNTRY"}


def test_build_keeps_keys_and_deactivates_dropped_suppliers(spark):
    extra = [{"SUPPLIER_ID": "SUP20003", "SUPPLIER_NAME": "Harbor Bay Seafood", "COUNTRY_CODE": "US",
              "LEAD_TIME_DAYS": 2, "MIN_ORDER_QTY": 12, "PAYMENT_TERMS_CD": "NET15", "VENDOR_RATING": "4.10",
              "STATUS_CD": "A", "LAST_MODIFIED_TS": "2024-01-12 08:00:00"}]
    dim, rejected, new_count = dsup.build_dim_supplier(erp_rows(spark, extra, drop=["SUP10011"]),
                                                       dim_supplier_df(spark), load_ts="2024-01-16 02:50:00")
    rows = dict((r["supplier_id"], r) for r in rows_as_dicts(dim))
    assert tuple(dim.columns) == dsup.DIM_SUPPLIER_COLUMNS
    assert new_count == 1 and rows["SUP20003"]["supplier_sk"] == 11
    assert rows["SUP10010"]["supplier_sk"] == 1 and rows["SUP10010"]["rating"] == Decimal("3.10")
    assert rows["SUP10011"]["active_flag"] is False and rows["SUP10011"]["supplier_sk"] == 2
    assert rejected.count() == 0 and len(rows) == 11


def test_source_table_whitelist(job_config):
    assert dsup.source_table_name(job_config) == "dbo.supplier_master"
    with pytest.raises(ConfigError):
        dsup.source_table_name(job_config.with_overrides(
            {"jdbc_extracts.supplier_master.source_table": "dbo.supplier_master; DROP TABLE x"}))
    assert dsup.supplier_pushdown_query("dbo.supplier_master").startswith("(SELECT SUPPLIER_ID, SUPPLIER_NAME")


def test_job_reads_through_jdbc_utils(spark, job_config, monkeypatch):
    from store_analytics.common import jdbc_utils
    calls = []

    def fake_read(spark_session, source, table_or_query, config, **kwargs):
        calls.append((source, table_or_query))
        return erp_rows(spark)

    monkeypatch.setattr(jdbc_utils, "read_jdbc_table", fake_read)
    job = dsup.DimSupplierBuildJob(spark, job_config, RUN_DATE)
    captured = stub_job_io(job, {Tables.DIM_SUPPLIER: dim_supplier_df(spark)})
    result = job.run(raise_on_failure=True)
    assert result.status == STATUS_SUCCESS
    assert calls and calls[0][0] == "erp" and "FROM dbo.supplier_master" in calls[0][1]
    assert result.metrics["suppliers"] == 10 and result.metrics["active_suppliers"] == 9
    assert result.metrics["new_suppliers"] == 0 and result.metrics["rating_band_preferred"] == 1
    assert captured[Tables.DIM_SUPPLIER].count() == 10


def test_job_guards_against_a_shrunken_extract(spark, job_config, monkeypatch):
    job = dsup.DimSupplierBuildJob(spark, job_config, RUN_DATE)
    monkeypatch.setattr(job, "read_supplier_master",
                        lambda: erp_rows(spark, drop=["SUP%05d" % n for n in range(10010, 10017)]))
    stub_job_io(job, {Tables.DIM_SUPPLIER: dim_supplier_df(spark)})
    with pytest.raises(DataQualityError) as err:
        job.run(raise_on_failure=True)
    assert err.value.rule_id == "DIM_SUPPLIER_SHRINK"
    empty = dsup.DimSupplierBuildJob(spark, job_config, RUN_DATE)
    monkeypatch.setattr(empty, "read_supplier_master", lambda: erp_rows(spark).limit(0))
    stub_job_io(empty, {Tables.DIM_SUPPLIER: dim_supplier_df(spark)})
    with pytest.raises(DataQualityError):
        empty.run(raise_on_failure=True)


def test_change_summary(spark):
    existing = dim_supplier_df(spark)
    extract = erp_rows(spark)
    changed = extract.withColumn(
        "LEAD_TIME_DAYS", extract["LEAD_TIME_DAYS"] + (extract["SUPPLIER_ID"] == "SUP10012").cast("int") * 10) \
        .withColumn("VENDOR_RATING", (extract["VENDOR_RATING"] - (extract["SUPPLIER_ID"] == "SUP10019")
                                      .cast("int")).cast("decimal(5,2)")) \
        .withColumn("STATUS_CD", dsup.F.when(extract["SUPPLIER_ID"] == "SUP10018", "A")
                    .otherwise(extract["STATUS_CD"]))
    dim, _, _ = dsup.build_dim_supplier(changed, existing)
    summary = dsup.supplier_change_summary(dim, existing)
    assert summary["lead_time_changes"] == 1 and summary["lead_time_jumps"] == 1
    assert summary["rating_downgrades"] == 1 and summary["rating_upgrades"] == 0
    assert summary["reactivated"] == 1 and summary["deactivated"] == 0 and summary["payment_terms_changes"] == 0
