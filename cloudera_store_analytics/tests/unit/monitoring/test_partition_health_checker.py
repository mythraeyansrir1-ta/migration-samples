"""Tests for store_analytics.monitoring.partition_health_checker (metastore and hdfs faked)."""
import datetime
import subprocess

import pytest

from sa_testkit.fakes import CommandRecorder, FakeAlertManager
from sa_testkit.spark_helpers import rows_as_dicts, stub_job_io
from store_analytics.common import hive_utils, partition_utils
from store_analytics.common.constants import STATUS_SUCCESS
from store_analytics.common.table_registry import Tables, table_location
from store_analytics.monitoring import alerting
from store_analytics.monitoring import partition_health_checker as phc
from store_analytics.monitoring.partition_health_checker import DataFreshnessJob, PartitionHealthJob

RUN_DATE = datetime.date(2024, 1, 15)


def test_expected_values_by_frequency():
    assert phc.expected_values("sale_dt", "2024-01-13", "2024-01-15") == ["2024-01-13", "2024-01-14", "2024-01-15"]
    assert phc.expected_values("week_start_dt", "2023-12-19", "2024-01-15") == [
        "2023-12-17", "2023-12-24", "2023-12-31", "2024-01-07"]
    assert phc.expected_values("snapshot_month", "2023-10-16", "2024-01-15") == ["2023-10", "2023-11", "2023-12"]
    periods = phc.expected_values("fiscal_period_id", "2023-09-18", "2024-01-15")
    assert periods[-1] == "FY2023P11" and "FY2023P12" not in periods


def test_partition_as_of_date():
    assert phc.partition_as_of_date("sale_dt", "2024-01-14") == datetime.date(2024, 1, 14)
    assert phc.partition_as_of_date("week_start_dt", "2024-01-07") == datetime.date(2024, 1, 13)
    assert phc.partition_as_of_date("snapshot_month", "2023-12") == datetime.date(2023, 12, 31)
    assert phc.partition_as_of_date("period_id", "FY2023P11") == datetime.date(2023, 12, 30)


@pytest.fixture
def shell(monkeypatch, fake_hdfs):
    recorder = CommandRecorder()
    recorder.add_rule(r"hdfs dfs -count", handler=fake_hdfs.run_shell)
    return recorder.install(monkeypatch)


def test_hdfs_count_summary_parses_client_output(fake_hdfs, shell):
    fake_hdfs.write_file("/data/x/part-00000.parquet", "a" * 100)
    fake_hdfs.write_file("/data/x/part-00001.parquet", "b" * 50)
    assert phc.hdfs_count_summary("/data/x") == {"dirs": 1, "files": 2, "bytes": 150}
    assert shell.commands()[-1] == "hdfs dfs -count /data/x"
    assert shell.calls[-1].kwargs.get("shell") is True
    with pytest.raises(subprocess.CalledProcessError):
        phc.hdfs_count_summary("/data/missing")


@pytest.fixture
def alerts(monkeypatch):
    fake = FakeAlertManager()
    monkeypatch.setattr(alerting, "AlertManager", lambda config, dry_run=False: fake)
    return fake


def test_partition_health_job(spark, job_config, fake_hdfs, shell, alerts, monkeypatch):
    registered = {
        Tables.FACT_SALES_LINE: [{"sale_dt": d} for d in ("2024-01-08", "2024-01-09", "2024-01-10", "2024-01-11",
                                                          "2024-01-13", "2024-01-14", "2024-01-15")],
        Tables.MART_PROMO_EFFECTIVENESS: [{"promo_end_month": "2023-10"}, {"promo_end_month": "2023-12"}],
    }
    monkeypatch.setattr(hive_utils, "list_table_partitions", lambda spark, table: registered[table])
    sales_dir = table_location(Tables.FACT_SALES_LINE, job_config)
    for i in range(60):
        fake_hdfs.write_file("%s/sale_dt=2024-01-15/part-%05d.snappy.parquet" % (sales_dir, i), "x" * 64)
    fake_hdfs.makedirs("%s/sale_dt=2024-01-14" % sales_dir)

    job = PartitionHealthJob(spark, job_config, RUN_DATE, params={
        "tables": "%s,%s" % (Tables.FACT_SALES_LINE, Tables.MART_PROMO_EFFECTIVENESS)})
    captured = stub_job_io(job, {})
    result = job.run()
    assert result.status == STATUS_SUCCESS, result.error
    rows = dict((r["rule_id"], r) for r in rows_as_dicts(captured[Tables.AUDIT_DQ_CHECK_RESULTS]))
    base = "partition_health.%s." % Tables.FACT_SALES_LINE
    missing = rows[base + "missing"]
    assert missing["status"] == "FAIL" and missing["observed_value"] == 1.0
    assert missing["details"]["missing_values"] == "2024-01-12"
    assert rows[base + "empty"]["details"]["partition"] == "2024-01-14"
    assert rows[base + "orphan"]["details"]["partition"] == "2024-01-13"
    small = rows[base + "small_files"]
    assert small["status"] == "WARN" and small["total_row_count"] == 60
    promo = rows["partition_health.%s.missing" % Tables.MART_PROMO_EFFECTIVENESS]
    assert promo["severity"] == "WARN" and promo["status"] == "WARN"
    assert promo["details"]["missing_values"] == "2023-11"
    assert result.metrics["missing_partitions"] == 2 and result.metrics["empty_partitions"] == 1
    assert alerts.notifications[0]["severity"] == "CRITICAL"


def test_partition_listing_failure_is_an_error(spark, job_config, alerts, monkeypatch):
    def broken(spark, table):
        raise RuntimeError("MetaException: timed out")
    monkeypatch.setattr(hive_utils, "list_table_partitions", broken)
    job = PartitionHealthJob(spark, job_config, RUN_DATE, params={"tables": Tables.FACT_RETURNS,
                                                                  "notify": "false"})
    captured = stub_job_io(job, {})
    assert job.run().status == STATUS_SUCCESS
    row = rows_as_dicts(captured[Tables.AUDIT_DQ_CHECK_RESULTS])[0]
    assert row["status"] == "ERROR" and "timed out" in row["details"]["error"]
    assert alerts.notifications == []


def test_default_scope_is_partitioned_tables_only(spark, job_config):
    tables = PartitionHealthJob(spark, job_config, RUN_DATE).tables_in_scope()
    assert Tables.FACT_SALES_LINE in tables and Tables.DIM_STORE not in tables
    assert not [t for t in tables if t.startswith("synth_audit.")]


def test_data_freshness_job(spark, job_config, alerts, monkeypatch):
    latest = {Tables.FACT_SALES_LINE: "2024-01-13", Tables.FEAT_PRODUCT_DEMAND: "2024-01-07",
              Tables.MART_DEMAND_FORECAST: None}

    def fake_latest(spark, table, column):
        if table == Tables.MART_CUSTOMER_360:
            raise RuntimeError("Table or view not found")
        return latest[table]
    monkeypatch.setattr(partition_utils, "latest_partition", fake_latest)
    tables = [Tables.FACT_SALES_LINE, Tables.FEAT_PRODUCT_DEMAND, Tables.MART_DEMAND_FORECAST, Tables.MART_CUSTOMER_360]
    job = DataFreshnessJob(spark, job_config, RUN_DATE, params={"tables": ",".join(tables)})
    captured = stub_job_io(job, {})
    result = job.run()
    assert result.status == STATUS_SUCCESS
    rows = dict((r["table_name"], r) for r in rows_as_dicts(captured[Tables.AUDIT_DQ_CHECK_RESULTS]))
    sales = rows[Tables.FACT_SALES_LINE]
    assert (sales["status"], sales["observed_value"], sales["threshold_value"]) == ("FAIL", 2.0, 1.0)
    demand = rows[Tables.FEAT_PRODUCT_DEMAND]
    assert demand["status"] == "PASS" and demand["details"]["data_as_of"] == "2024-01-13"
    assert rows[Tables.MART_DEMAND_FORECAST]["details"]["reason"] == "no partitions"
    assert rows[Tables.MART_CUSTOMER_360]["status"] == "ERROR"
    assert all(r["rule_type"] == "PARTITION_FRESHNESS" for r in rows.values())
    assert result.metrics["tables_stale"] == 3
    assert alerts.notifications[0]["severity"] == "CRITICAL"


def test_freshness_specs_come_from_sla_yaml(spark, job_config):
    specs = DataFreshnessJob(spark, job_config, RUN_DATE).freshness_specs()
    assert specs[Tables.FACT_SALES_LINE]["partition_column"] == "sale_dt"
    assert set(specs) <= set(DataFreshnessJob.input_tables)
