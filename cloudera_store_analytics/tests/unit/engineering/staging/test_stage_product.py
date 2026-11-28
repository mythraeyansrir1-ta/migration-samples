"""Unit tests for engineering.staging.stage_product."""
import decimal

import pytest

from store_analytics.common.table_registry import Tables
from store_analytics.engineering.staging.stage_product import StageProductJob, cleanse_products, parse_attributes

from sa_testkit import sample_rows
from sa_testkit.builders import raw_df
from sa_testkit.spark_helpers import assert_matches_table_schema, stub_job_io, table_df

pytestmark = pytest.mark.spark


def _raw(spark, rows=None):
    return raw_df(spark, "product_catalog", rows if rows is not None else sample_rows.raw_product_catalog_rows())


def _job(spark, job_config, run_date, raw=None, existing_rows=(), **params):
    params.setdefault("write_rejects", "false")
    job = StageProductJob(spark, job_config, run_date, params=params)
    captured = stub_job_io(job, {
        Tables.RAW_PRODUCT_CATALOG: raw if raw is not None else _raw(spark),
        Tables.STG_PRODUCT: table_df(spark, Tables.STG_PRODUCT, list(existing_rows)),
    })
    return job, captured


def test_parse_attributes(spark):
    df = spark.createDataFrame([('{"color":"red","pack_count":6}',), ("",), ("{not json",)], "attributes_json STRING")
    out = [r["a"] for r in df.select(parse_attributes().alias("a")).collect()]
    assert out[0] == {"color": "red", "pack_count": "6"}
    assert out[1] == {}
    assert out[2] is None


def test_cleanse_fills_names_and_flags(spark):
    raw = dict(sample_rows.raw_product_catalog_rows()[0])
    raw.update({"dept_name": "", "category_name": "", "unit_cost": "$2.65", "uom": "", "pack_size": "",
                "private_label_flag": "", "attributes_json": "{broken"})
    row = cleanse_products(_raw(spark, [raw])).collect()[0]
    assert row["dept_name"] == "GROCERY"
    assert row["category_name"] == "Fresh Produce"
    assert row["unit_cost"] == decimal.Decimal("2.6500")
    assert (row["uom"], row["pack_size"], row["private_label_flag"]) == ("EA", 1, False)
    assert row["attributes_invalid"] is True and row["attributes"] is None


def test_job_stages_full_catalog(spark, job_config, run_date):
    job, captured = _job(spark, job_config, run_date)
    result = job.run(raise_on_failure=True)
    out = captured[Tables.STG_PRODUCT]
    assert_matches_table_schema(out, Tables.STG_PRODUCT)
    got = dict((r["sku_id"], r) for r in out.collect())
    for exp in sample_rows.stg_product_rows():
        row = got[exp["sku_id"]]
        assert row["attributes"] == exp["attributes"]
        assert row["unit_cost"] == exp["unit_cost"] and row["list_price"] == exp["list_price"]
        assert row["upc"] == exp["upc"]
        assert row["launch_date"] == exp["launch_date"]
    assert result.metrics["written_rows"] == 12
    assert result.metrics["invalid_attribute_json"] == 0


def test_duplicate_sku_keeps_last_line_and_rejects(spark, job_config, run_date):
    rows = sample_rows.raw_product_catalog_rows()
    correction = dict(rows[0], list_price="5.49")
    wrong_dept = dict(rows[1], sku_id="SKU0000999", dept_cd="D40")
    job, captured = _job(spark, job_config, run_date, raw=_raw(spark, rows + [correction, wrong_dept]),
                         ignore_reject_threshold="true")
    metrics = job.run(raise_on_failure=True).metrics
    assert metrics["duplicate_rows"] == 1
    assert metrics["rejects.CATEGORY_DEPT_MISMATCH"] == 1
    row = captured[Tables.STG_PRODUCT].filter("sku_id = '%s'" % rows[0]["sku_id"]).collect()[0]
    assert row["list_price"] == decimal.Decimal("5.49")


def test_catalog_shrink_guard(spark, job_config, run_date):
    existing = sample_rows.stg_product_rows()
    job_config = job_config.with_overrides({"staging.product_catalog.min_expected_records": 1})
    partial = _raw(spark, sample_rows.raw_product_catalog_rows()[:3])
    job, captured = _job(spark, job_config, run_date, raw=partial, existing_rows=existing)
    result = job.run()
    assert result.status == "FAILED" and "shrinks" in result.error
    assert Tables.STG_PRODUCT not in captured
    forced, captured = _job(spark, job_config, run_date, raw=partial, existing_rows=existing, force="true")
    assert forced.run().status == "SUCCESS"
    assert captured[Tables.STG_PRODUCT].count() == 3
