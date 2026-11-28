"""Unit tests for engineering.staging.stage_ecom_orders."""
import copy
import decimal

import pytest

from store_analytics.common.table_registry import Tables
from store_analytics.engineering.staging.stage_ecom_orders import (
    StageEcomOrdersJob,
    extract_device_fields,
    normalize_ecom_orders,
)

from sa_testkit import sample_rows
from sa_testkit.builders import raw_df
from sa_testkit.spark_helpers import assert_matches_table_schema, stub_job_io, table_df

pytestmark = pytest.mark.spark


def _raw_rows():
    return sample_rows.raw_ecom_orders_rows()


def _job(spark, job_config, run_date, raw_rows=None, existing=None, **params):
    params.setdefault("write_rejects", "false")
    job = StageEcomOrdersJob(spark, job_config, run_date, params=params)
    captured = stub_job_io(job, {
        Tables.RAW_ECOM_ORDERS: raw_df(spark, "ecom_orders", raw_rows if raw_rows is not None else _raw_rows()),
        Tables.STG_ECOM_ORDERS: existing if existing is not None else table_df(spark, Tables.STG_ECOM_ORDERS),
    })
    return job, captured


def test_normalize_casts_items_with_higher_order_functions(spark):
    rows = _raw_rows()
    order = copy.deepcopy(rows[0])
    order["items"].append({"sku_id": " ", "qty": 1, "unit_price": 1.0, "discount_amt": 0.0, "promo_id": None})
    order["items"].append({"sku_id": "sku0000104", "qty": 0, "unit_price": 3.79, "discount_amt": None,
                           "promo_id": ""})
    out = normalize_ecom_orders(raw_df(spark, "ecom_orders", [order])).collect()[0]
    assert [i["sku_id"] for i in out["items"]] == ["SKU0000124", "SKU0000128"]
    assert out["items"][0]["unit_price"] == decimal.Decimal("79.99")
    assert out["items"][0]["discount_amt"] == decimal.Decimal("10.00")
    assert out["items_dropped"] == 2
    assert out["item_count"] == 2
    assert out["merchandise_amt"] == decimal.Decimal("86.98")
    assert out["order_dt"] == "2024-01-14"
    assert out["order_ts"].hour == 20


def test_normalize_matches_stage_sample(spark):
    out = dict((r["order_id"], r) for r in normalize_ecom_orders(raw_df(spark, "ecom_orders")).collect())
    for exp in sample_rows.stg_ecom_orders_rows():
        row = out[exp["order_id"]]
        assert row["payment_amt"] == exp["payment_amt"]
        assert row["item_count"] == exp["item_count"]
        assert row["device_type"] == exp["device_type"]
        assert row["app_version"] == exp["app_version"]
        assert row["fulfillment_store_id"] == "S0900"
        assert row["ship_to"]["region_cd"] == exp["ship_to"]["region_cd"]


def test_extract_device_fields_from_os(spark):
    df = spark.createDataFrame([("APP", {"os": "ios", "app_version": "5.12.1"}),
                                ("WEB", {"os": "ipados", "app_version": "5.0"}),
                                ("WEB", {"device_type": "Smartphone"})],
                               "channel STRING, device_info MAP<STRING,STRING>")
    out = extract_device_fields(df).collect()
    assert [(r["device_type"], r["app_version"]) for r in out] == \
        [("mobile", "5.12.1"), ("tablet", None), ("mobile", None)]


def test_job_writes_latest_version_per_order(spark, job_config, run_date):
    rows = [r for r in _raw_rows() if r["ingest_dt"] == "2024-01-15"]
    older = copy.deepcopy(rows[0])
    older["order_status"] = "PICKING"
    job, captured = _job(spark, job_config, run_date, raw_rows=rows + [older])
    result = job.run(raise_on_failure=True)
    out = captured[Tables.STG_ECOM_ORDERS]
    assert_matches_table_schema(out, Tables.STG_ECOM_ORDERS)
    statuses = dict((r["order_id"], r["order_status"]) for r in out.collect())
    assert statuses == {"W5100040002": "SHIPPED", "W5100040003": "CANCELLED"}
    assert result.metrics["duplicate_rows"] == 1
    assert result.metrics["orders.CANCELLED"] == 1
    assert result.metrics["units_ordered"] == 4


def test_status_update_replaces_order_staged_yesterday(spark, job_config, run_date):
    staged = [r for r in sample_rows.stg_ecom_orders_rows() if r["order_id"] == "W5100040001"]
    update = copy.deepcopy([r for r in _raw_rows() if r["order_id"] == "W5100040001"][0])
    update.update({"order_status": "DELIVERED", "ingest_dt": "2024-01-15"})
    rows = [r for r in _raw_rows() if r["ingest_dt"] == "2024-01-15"] + [update]
    job, captured = _job(spark, job_config, run_date, raw_rows=rows,
                         existing=table_df(spark, Tables.STG_ECOM_ORDERS, staged))
    result = job.run(raise_on_failure=True)
    out = captured[Tables.STG_ECOM_ORDERS].filter("order_id = 'W5100040001'").collect()
    assert len(out) == 1 and out[0]["order_status"] == "DELIVERED"
    assert result.metrics["late_arrival.late_rows"] == 1
    assert result.metrics["merged_existing_rows"] == 0


def test_rejects(spark, job_config, run_date):
    rows = [r for r in _raw_rows() if r["ingest_dt"] == "2024-01-15"]
    short = copy.deepcopy(rows[0])
    short.update({"order_id": "W5100040009"})
    short["payment"]["amount"] = 5.0
    unknown = copy.deepcopy(rows[0])
    unknown.update({"order_id": "W5100040010", "order_status": "LOST_IN_SPACE"})
    empty = copy.deepcopy(rows[0])
    empty.update({"order_id": "W5100040011", "items": []})
    job, captured = _job(spark, job_config, run_date, raw_rows=rows + [short, unknown, empty],
                         ignore_reject_threshold="true")
    metrics = job.run(raise_on_failure=True).metrics
    assert metrics["rejects.PAYMENT_BELOW_MERCHANDISE"] == 1
    assert metrics["rejects.BAD_ORDER_STATUS"] == 1
    assert metrics["rejects.NO_ITEMS"] == 1
    assert captured[Tables.STG_ECOM_ORDERS].count() == 2
