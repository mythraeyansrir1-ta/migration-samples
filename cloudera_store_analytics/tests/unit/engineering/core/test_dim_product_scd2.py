"""Tests for engineering.core.dim_product_scd2."""
import datetime
from decimal import Decimal

import pytest

from store_analytics.common.constants import STATUS_SKIPPED, STATUS_SUCCESS, UNKNOWN_SK
from store_analytics.common.exceptions import DataQualityError
from store_analytics.common.table_registry import Tables
from store_analytics.engineering.core import dim_product_scd2 as dps
from store_analytics.engineering.core.scd2_utils import compute_scd_hash

from sa_testkit.builders import dim_product_df, stg_product_df
from sa_testkit.spark_helpers import rows_as_dicts, stub_job_io, table_df

pytestmark = pytest.mark.spark

RUN_DATE = datetime.date(2024, 1, 15)
HIGH = datetime.datetime(9999, 12, 31, 23, 59, 59)


def rehashed_dim(spark, rows=None):
    """Sample dim_product with scd_hash computed the way the job computes it."""
    dim = dim_product_df(spark, rows)
    return compute_scd_hash(dim.drop("scd_hash"), list(dps.TRACKED_COLUMNS)).select(*dim.columns)


def stage(spark, changes=None, extra=(), drop=()):
    rows = []
    for row in rows_as_dicts(stg_product_df(spark)):
        if row["sku_id"] in drop:
            continue
        row.update((changes or {}).get(row["sku_id"], {}))
        rows.append(row)
    rows.extend(extra)
    return table_df(spark, Tables.STG_PRODUCT, rows)


def versions(df):
    result = {}
    for row in rows_as_dicts(df, order_by=["sku_id", "effective_start_ts"]):
        result.setdefault(row["sku_id"], []).append(row)
    return result


def new_sku(**overrides):
    row = {"sku_id": "SKU0000150", "upc": "073000001500", "product_name": "Harborline Granola  Oat Clusters",
           "brand": "Harborline", "dept_cd": "d10", "dept_name": None, "category_cd": "C1040",
           "category_name": None, "subcategory_cd": "S104002", "subcategory_name": "Cereal",
           "supplier_id": "SUP10010", "unit_cost": "2.1000", "list_price": "4.79", "uom": "EA", "pack_size": 1,
           "launch_date": datetime.date(2024, 1, 15), "private_label_flag": False,
           "attributes": {" Organic ": "true", "rating_avg": "4.6", "blank": " "}, "ingest_dt": "2024-01-15",
           "load_ts": "2024-01-15 05:31:00"}
    row.update(overrides)
    return row


def test_prepare_conforms_codes_names_and_attributes(spark):
    prepared = dps.prepare_incoming_products(stage(spark, extra=[new_sku()]))
    row = [r for r in rows_as_dicts(prepared) if r["sku_id"] == "SKU0000150"][0]
    assert row["dept_cd"] == "D10" and row["dept_name"] == "GROCERY" and row["category_name"] == "Pantry"
    assert row["product_name"] == "Harborline Granola Oat Clusters"
    assert row["attributes"] == {"organic": "true"}
    assert row["unit_cost"] == Decimal("2.1000")


def test_validation_rejects_inconsistent_rows(spark):
    bad = [new_sku(sku_id="SKU0000151", category_cd="C2010"),
           new_sku(sku_id="SKU0000152", list_price="0.00"),
           new_sku(sku_id="BADSKU"),
           new_sku(sku_id="SKU0000153", upc="12AB")]
    valid, rejected = dps.validate_products(dps.prepare_incoming_products(stage(spark, extra=bad)))
    reasons = dict((r["sku_id"], r["reject_reason"]) for r in rows_as_dicts(rejected))
    assert reasons == {"SKU0000151": "CATEGORY_DEPT_MISMATCH", "SKU0000152": "BAD_LIST_PRICE",
                       "BADSKU": "BAD_SKU_ID"}
    malformed_upc = [r for r in rows_as_dicts(valid) if r["sku_id"] == "SKU0000153"][0]
    assert malformed_upc["upc"] is None
    assert valid.count() == 13


def test_merge_updates_inserts_and_closes(spark):
    current = rehashed_dim(spark)
    incoming = stage(spark,
                     changes={"SKU0000104": {"list_price": "3.99"},
                              "SKU0000107": {"discontinue_date": datetime.date(2024, 1, 14)},
                              "SKU0000101": {"upc": "073000000708"}},
                     extra=[new_sku()])
    valid, _ = dps.validate_products(dps.prepare_incoming_products(incoming))
    result = dps.build_dim_product(current, valid, RUN_DATE, load_ts="2024-01-15 06:30:00")
    assert (result.inserted, result.updated, result.deleted) == (1, 1, 1)
    assert result.unchanged == 10
    found = versions(result.dimension_df)
    milk = found["SKU0000104"]
    assert [v["list_price"] for v in milk] == [Decimal("3.79"), Decimal("3.99")]
    assert milk[0]["effective_end_ts"] == datetime.datetime(2024, 1, 15, 5, 59, 59)
    assert milk[1]["effective_start_ts"] == datetime.datetime(2024, 1, 15, 6, 0, 0) and milk[1]["is_current"]
    assert milk[1]["product_sk"] in (14, 15)
    bread = found["SKU0000107"]
    assert len(bread) == 1 and not bread[0]["is_current"]
    assert found["SKU0000150"][0]["is_current"] and found["SKU0000150"][0]["effective_end_ts"] == HIGH
    assert [v["upc"] for v in found["SKU0000101"]] == ["073000000708"], "upc is type 1"
    assert len(found["SKU0000124"]) == 2
    unknown = [r for r in rows_as_dicts(result.dimension_df) if r["product_sk"] == UNKNOWN_SK]
    assert len(unknown) == 1 and unknown[0]["product_name"] == "Unknown product" and unknown[0]["is_current"]


def test_initial_load_backdates_to_launch(spark):
    empty = table_df(spark, Tables.DIM_PRODUCT, [])
    valid, _ = dps.validate_products(dps.prepare_incoming_products(stage(spark)))
    result = dps.build_dim_product(empty, valid, RUN_DATE, initial_load=True)
    found = versions(result.dimension_df)
    assert result.inserted == 12
    assert found["SKU0000101"][0]["effective_start_ts"] == datetime.datetime(2019, 5, 6, 0, 0)
    assert sorted(r["product_sk"] for r in rows_as_dicts(result.dimension_df)) == [-1] + list(range(1, 13))


def test_price_change_summary_and_loss_leaders(spark):
    current = rehashed_dim(spark)
    incoming = dps.prepare_incoming_products(stage(spark, changes={
        "SKU0000104": {"list_price": "3.99"}, "SKU0000128": {"list_price": "15.99"},
        "SKU0000114": {"unit_cost": "26.0000"}}))
    summary = dps.price_change_summary(incoming, current)
    assert summary == {"price_up": 1, "price_down": 1, "cost_changed": 1}
    assert dps.loss_leader_count(incoming) == 1


def test_job_end_to_end(spark, job_config):
    job = dps.DimProductScd2Job(spark, job_config, RUN_DATE)
    incoming = stage(spark, changes={"SKU0000104": {"list_price": "3.99"}})
    captured = stub_job_io(job, {Tables.STG_PRODUCT: incoming, Tables.DIM_PRODUCT: rehashed_dim(spark)})
    result = job.run(raise_on_failure=True)
    assert result.status == STATUS_SUCCESS
    assert result.metrics["scd2_updated"] == 1 and result.metrics["scd2_unchanged"] == 11
    assert result.metrics["catalog_rows"] == 12 and result.metrics["rejected_rows"] == 0
    assert result.metrics["price_up"] == 1 and result.metrics["initial_load"] is False
    written = captured[Tables.DIM_PRODUCT]
    assert written.count() == 15


def test_job_skips_without_delivery_and_fails_on_rejects(spark, job_config):
    job = dps.DimProductScd2Job(spark, job_config, RUN_DATE, params={"ingest_dt": "2024-01-16"})
    stub_job_io(job, {Tables.STG_PRODUCT: stg_product_df(spark), Tables.DIM_PRODUCT: rehashed_dim(spark)})
    assert job.run(raise_on_failure=True).status == STATUS_SKIPPED
    bad = [new_sku(sku_id="SKU00009%02d" % i, list_price="-1.00") for i in range(10)]
    job = dps.DimProductScd2Job(spark, job_config, RUN_DATE)
    stub_job_io(job, {Tables.STG_PRODUCT: stage(spark, extra=bad), Tables.DIM_PRODUCT: rehashed_dim(spark)})
    with pytest.raises(DataQualityError) as err:
        job.run(raise_on_failure=True)
    assert err.value.rule_id == "DIM_PRODUCT_REJECT_PCT"
