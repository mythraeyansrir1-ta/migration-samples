"""Tests for store_analytics.ingestion.product_catalog_ingest (OpenCSV, hierarchy rules, shrink guard)."""
import json

import pytest

from sa_testkit import sample_rows
from sa_testkit.spark_helpers import stub_job_io

from store_analytics.common import hive_utils
from store_analytics.common.constants import STATUS_FAILED, STATUS_PARTIAL, STATUS_SUCCESS
from store_analytics.common.table_registry import Tables
from store_analytics.ingestion import product_catalog_ingest as pci
from store_analytics.ingestion.product_catalog_ingest import ProductCatalogIngestJob

LANDING = "/data/synthmart/landing/product_catalog/20240115/PRODUCT_CATALOG_20240115.csv"


@pytest.fixture
def registered(monkeypatch):
    calls = []
    monkeypatch.setattr(hive_utils, "add_partition",
                        lambda spark, table, spec, location=None, if_not_exists=True: calls.append((table, spec)))
    return calls


@pytest.fixture
def config(job_config, fake_hdfs):
    return job_config.with_overrides({"ingestion.local_fs_root": fake_hdfs.root,
                                      "feeds.product_catalog.min_expected_records": 1})


def catalog_text(extra=()):
    text = sample_rows.landing_files("product_catalog")["PRODUCT_CATALOG_20240115.csv"]
    return text + "".join(line + "\n" for line in extra)


def previous_partition(rows=40):
    return [{"sku_id": "SKU%07d" % (100 + i), "ingest_dt": "2024-01-14"} for i in range(rows)]


def test_upc_check_digit():
    assert pci.upc_check_digit_valid("036000291452")
    assert not pci.upc_check_digit_valid("036000291453")
    assert not pci.upc_check_digit_valid("12345")


def test_parse_attributes():
    assert pci.parse_attributes('{"size": "M", "organic": true}') == {"size": "M", "organic": "True"}
    assert pci.parse_attributes("  ") is None
    with pytest.raises(ValueError):
        pci.parse_attributes("[1, 2]")


def test_category_department_pairs():
    pairs = dict(pci.category_department_pairs())
    assert pairs["C1010"] == "D10" and pairs["C8020"] == "D80"


def test_catalog_load_with_duplicate_and_quotes(spark, config, fake_hdfs, registered, run_date):
    lines = catalog_text().splitlines()
    duplicate = lines[1].replace('"2.65"', '"2.75"')  # same SKU, different cost
    fake_hdfs.write_file(LANDING, catalog_text([duplicate]))
    job = ProductCatalogIngestJob(spark, config, run_date)
    stub_job_io(job, {Tables.RAW_PRODUCT_CATALOG: [{"sku_id": "SKU0000101", "ingest_dt": "2024-01-14"}]})
    result = job.run()
    assert result.status == STATUS_PARTIAL, result.error
    metrics = result.metrics
    assert metrics["records_read"] == 13
    assert metrics["records_rejected"] == 0
    assert metrics["distinct_skus"] == 12
    assert metrics["conflicting_duplicate_skus"] == 1
    assert metrics["private_label_skus"] == 2
    assert registered == [(Tables.RAW_PRODUCT_CATALOG, {"ingest_dt": "2024-01-15"})]


def test_shrink_guard(spark, config, fake_hdfs, registered, run_date):
    fake_hdfs.write_file(LANDING, catalog_text())
    job = ProductCatalogIngestJob(spark, config, run_date)
    stub_job_io(job, {Tables.RAW_PRODUCT_CATALOG: previous_partition(40)})
    result = job.run()
    assert result.status == STATUS_FAILED
    assert "CATALOG_SHRINK" in result.error
    assert registered == []
    allowed = ProductCatalogIngestJob(spark, config, run_date, params={"allow_shrink": "true"})
    stub_job_io(allowed, {Tables.RAW_PRODUCT_CATALOG: previous_partition(40)})
    outcome = allowed.run()
    assert outcome.status in (STATUS_SUCCESS, STATUS_PARTIAL), outcome.error
    assert outcome.metrics["catalog_shrink_pct"] == 70.0


def test_catalog_rules(spark, config, run_date):
    job = ProductCatalogIngestJob(spark, config, run_date)
    columns = job.raw_columns()
    good = ["SKU0000101", "073000000707", "Apples", "Orchard Lane", "D10", "GROCERY", "C1010", "Fresh Produce",
            "S101001", "Apples", "SUP10010", "2.65", "4.99", "EA", "1", "2019-05-06", None, "N",
            json.dumps({"organic": "false"})]

    def row(**changes):
        values = list(good)
        for key, value in changes.items():
            values[columns.index(key)] = value
        return tuple(values)

    rows = [
        row(),
        row(discontinue_date="2027-01-01"),
        row(dept_cd="D20"),
        row(category_cd="C9999"),
        row(unit_cost="9.99"),
        row(attributes_json="{not json"),
        row(discontinue_date="2018-01-01"),
        row(subcategory_cd="S202001"),
        row(private_label_flag="maybe"),
        row(list_price="0"),
    ]
    from pyspark.sql import functions as F
    frame = (spark.createDataFrame(rows, job.raw_schema()).withColumn("_corrupt_record", F.lit(None).cast("string"))
             .withColumn("_source_file", F.lit("x")))
    valid, rejects = job.validate_records(frame, None)
    assert valid.count() == 2
    assert sorted(r["reject_reason"] for r in rejects.collect()) == sorted([
        "HIERARCHY_MISMATCH", "INVALID_CATEGORY", "COST_ABOVE_PRICE", "INVALID_ATTRIBUTES_JSON",
        "DISCONTINUE_BEFORE_LAUNCH", "INVALID_SUBCATEGORY", "INVALID_PRIVATE_LABEL_FLAG", "INVALID_LIST_PRICE"])
