"""Unit tests for store_analytics.common.path_registry."""
import datetime

import pytest

from store_analytics.common import path_registry as pr
from store_analytics.common.path_registry import HdfsPaths

RUN_DATE = datetime.date(2024, 1, 15)


@pytest.fixture
def paths():
    return HdfsPaths()


def test_defaults_match_base_yaml(paths):
    assert paths.nameservice == "hdfs://nameservice1"
    assert paths.landing_root == "/data/synthmart/landing"
    assert paths.raw_root == "/data/synthmart/raw"
    assert paths.archive_root == "/data/synthmart/archive"
    assert paths.reject_root == "/data/synthmart/reject"
    assert paths.control_root == "/data/synthmart/control"
    assert paths.warehouse_root == "/data/synthmart/warehouse"
    assert paths.audit_root == "/data/synthmart/audit"
    assert paths.model_root == "/data/synthmart/models"
    assert paths.export_root == "/data/synthmart/exports"
    assert paths.checkpoint_root == "/data/synthmart/checkpoints"
    assert paths.tmp_root == "/data/synthmart/tmp"
    assert paths.app_root == "/apps/synthmart"
    assert paths.hive_warehouse_root == "/user/hive/warehouse"


@pytest.mark.parametrize("value", [RUN_DATE, datetime.datetime(2024, 1, 15, 23, 59), "2024-01-15", "20240115",
                                   20240115, " 2024-01-15 "])
def test_dates_accept_every_flavour(paths, value):
    assert paths.landing_dir("pos_transactions", value) == "/data/synthmart/landing/pos_transactions/20240115"


@pytest.mark.parametrize("value", ["15/01/2024", "2024-13-01", "", None, True, 2024])
def test_invalid_dates_raise(value):
    with pytest.raises(ValueError):
        pr.to_date(value)


def test_ingestion_layout(paths):
    assert paths.landing_file("returns", RUN_DATE, "RETURNS_20240115.dat") == \
        "/data/synthmart/landing/returns/20240115/RETURNS_20240115.dat"
    assert paths.raw_table_dir("ecom_orders") == "/data/synthmart/raw/ecom_orders"
    assert paths.raw_partition_dir("pos_transactions", RUN_DATE) == \
        "/data/synthmart/raw/pos_transactions/ingest_dt=2024-01-15"
    assert paths.archive_dir("shipments", "20240115") == "/data/synthmart/archive/shipments/20240115"
    assert paths.reject_dir("ecom_orders", RUN_DATE) == "/data/synthmart/reject/ecom_orders/20240115"
    assert paths.control_dir("customer_master", RUN_DATE) == "/data/synthmart/control/customer_master/20240115"
    assert paths.success_marker("pos_line_items", RUN_DATE) == "/data/synthmart/control/pos_line_items/20240115/_SUCCESS"
    assert paths.ingest_stats_file("returns", RUN_DATE) == \
        "/data/synthmart/control/returns/20240115/_INGEST_STATS.json"


def test_hourly_and_snapshot_partitions(paths):
    assert paths.raw_partition_dir("clickstream", RUN_DATE, hour=7) == \
        "/data/synthmart/raw/clickstream/ingest_dt=2024-01-15/ingest_hour=07"
    assert paths.raw_partition_dir("clickstream", RUN_DATE, hour="23") == \
        "/data/synthmart/raw/clickstream/ingest_dt=2024-01-15/ingest_hour=23"
    assert paths.raw_partition_dir("clickstream", RUN_DATE) == "/data/synthmart/raw/clickstream/ingest_dt=2024-01-15"
    assert paths.raw_partition_dir("inventory_snapshot", RUN_DATE) == \
        "/data/synthmart/raw/inventory_snapshot/snapshot_dt=2024-01-15"
    assert paths.raw_partition_dir("customer_master", RUN_DATE, partition_col="snapshot_dt") == \
        "/data/synthmart/raw/customer_master/snapshot_dt=2024-01-15"
    for bad_hour in (24, -1, "7am"):
        with pytest.raises(ValueError):
            paths.raw_partition_dir("clickstream", RUN_DATE, hour=bad_hour)


def test_control_file_naming(paths):
    assert paths.control_file("pos_transactions", "POS_TXN", RUN_DATE) == \
        "/data/synthmart/control/pos_transactions/20240115/POS_TXN_20240115.ctl"
    assert paths.control_file("customer_master", "cust_cdc", "2024-01-15").endswith("/CUST_CDC_20240115.ctl")
    with pytest.raises(ValueError):
        paths.control_file("pos_transactions", "POS TXN", RUN_DATE)


def test_partition_dir_name():
    assert pr.partition_dir_name("sale_dt", "20240115") == "sale_dt=2024-01-15"
    assert pr.partition_dir_name("snapshot_month", "2024-01") == "snapshot_month=2024-01"
    assert pr.partition_dir_name("model_family", "churn") == "model_family=churn"
    assert pr.partition_dir_name("ingest_hour", 5) == "ingest_hour=05"
    assert pr.date_dir("2024-02-04") == "20240204"
    assert pr.partition_value(datetime.datetime(2024, 2, 4, 6, 0)) == "2024-02-04"


def test_warehouse_and_job_layout(paths):
    assert paths.warehouse_table_dir("core", "fact_sales_line") == "/data/synthmart/warehouse/core/fact_sales_line"
    assert paths.warehouse_table_dir("synth_features", "customer_rfm_daily") == \
        "/data/synthmart/warehouse/features/customer_rfm_daily"
    assert paths.warehouse_table_dir("audit", "job_run_log") == "/data/synthmart/audit/job_run_log"
    assert paths.warehouse_table_dir("mart", "daily_store_sales") == \
        "/user/hive/warehouse/synth_mart.db/daily_store_sales"
    assert paths.managed_table_dir("SYNTH_AUDIT", "sla_breach_log") == "/user/hive/warehouse/synth_audit.db/sla_breach_log"
    with pytest.raises(ValueError):
        paths.warehouse_table_dir("raw", "returns_raw")
    with pytest.raises(ValueError):
        paths.warehouse_table_dir("gold", "x")
    assert paths.watermark_file("build_fact_sales") == "/data/synthmart/control/watermarks/build_fact_sales.json"
    assert paths.model_dir("churn_gbt", "5.0.0-rc1") == "/data/synthmart/models/churn_gbt/5.0.0-rc1"
    assert paths.model_artifact("churn_gbt", "4.2.0") == "/data/synthmart/models/churn_gbt/4.2.0/model.pkl"
    assert paths.export_dir("cohort_retention", RUN_DATE) == "/data/synthmart/exports/cohort_retention/20240115"
    assert paths.checkpoint_dir("feat_basket_affinity") == "/data/synthmart/checkpoints/feat_basket_affinity"
    assert paths.tmp_dir("build_web_sessions", "20240115-0215 a1") == \
        "/data/synthmart/tmp/build_web_sessions/20240115-0215_a1"
    assert paths.feature_metadata_file("customer_rfm_daily", "snapshot_dt=2024-01-15") == \
        "/data/synthmart/warehouse/features/_metadata/customer_rfm_daily/snapshot_dt=2024-01-15.json"
    assert paths.feature_metadata_file("customer_model_scores", "score_dt=2024-01-15/model_family=churn").endswith(
        "/score_dt=2024-01-15__model_family=churn.json")


@pytest.mark.parametrize("bad", ["../etc", "a/b", "", "..", "pos transactions", None])
def test_path_components_are_validated(paths, bad):
    with pytest.raises(ValueError):
        paths.landing_dir(bad, RUN_DATE)


def test_app_paths(paths):
    assert paths.app_path("python", "store_analytics.zip") == "/apps/synthmart/python/store_analytics.zip"
    assert paths.app_path("python/jobs", "run_staging.py") == "/apps/synthmart/python/jobs/run_staging.py"
    assert paths.app_path("oozie/wf_daily_master/") == "/apps/synthmart/oozie/wf_daily_master"
    assert paths.schema_file("loyalty_event") == "/apps/synthmart/schemas/loyalty_event.avsc"
    with pytest.raises(ValueError):
        paths.app_path("lib", "../secrets")


def test_qualify_and_unqualify(paths):
    assert paths.qualify("/data/synthmart/raw") == "hdfs://nameservice1/data/synthmart/raw"
    assert paths.qualify("//data//synthmart/raw/") == "hdfs://nameservice1/data/synthmart/raw"
    assert paths.qualify("hdfs://other-ns/data/x") == "hdfs://other-ns/data/x"
    assert paths.qualify("file:/tmp/x") == "file:/tmp/x"
    with pytest.raises(ValueError):
        paths.qualify("data/synthmart")
    with pytest.raises(ValueError):
        paths.qualify("")
    assert paths.unqualify("hdfs://nameservice1/data/x") == "/data/x"
    assert paths.unqualify("hdfs:///data/x") == "/data/x"
    assert paths.unqualify("hdfs://nameservice1") == "/"
    assert paths.unqualify("/data/x") == "/data/x"
    assert pr.is_qualified("s3a://bucket/x") and not pr.is_qualified("/data/x")


def test_config_overrides_and_normalisation():
    config = {"hdfs": {"nameservice": "nameservice-qa", "landing_root": "/data/synthmart_qa/landing/",
                       "raw_root": "", "app_root": "hdfs://nameservice-qa/apps/synthmart/"},
              "hive": {"databases": {"mart": "synth_mart_qa"}}}
    paths = pr.get_paths(config)
    assert paths.nameservice == "hdfs://nameservice-qa"
    assert paths.landing_root == "/data/synthmart_qa/landing"
    assert paths.raw_root == "/data/synthmart/raw"
    assert paths.app_path("lib") == "hdfs://nameservice-qa/apps/synthmart/lib"
    assert paths.warehouse_table_dir("mart", "margin_summary") == \
        "/user/hive/warehouse/synth_mart_qa.db/margin_summary"
    assert paths.as_dict()["nameservice"] == "hdfs://nameservice-qa"
    with pytest.raises(ValueError):
        HdfsPaths({"hdfs": {"tmp_root": "relative/tmp"}})


def test_lookup_config_value_with_objects():
    class DottedConfig(object):
        def __init__(self, data):
            self.data = data

        def get(self, key, default=None):
            return self.data.get(key, default)

    assert pr.lookup_config_value({"a": {"b": 1}}, "a.b") == 1
    assert pr.lookup_config_value({"a": 1}, "a.b", "x") == "x"
    assert pr.lookup_config_value(None, "a", 3) == 3
    assert HdfsPaths(DottedConfig({"hdfs.export_root": "/exports"})).export_root == "/exports"


def test_paths_from_loaded_config(job_config):
    paths = HdfsPaths(job_config)
    assert paths.landing_root == pr.lookup_config_value(job_config, "hdfs.landing_root").rstrip("/")
    assert paths.raw_partition_dir("returns", RUN_DATE).endswith("/returns/ingest_dt=2024-01-15")
    assert paths.qualify(paths.raw_root).startswith("hdfs://")
