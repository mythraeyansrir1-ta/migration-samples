"""Tests for engineering.compaction_job (fake HDFS, stubbed table I/O, local staging)."""
import datetime

import pytest

from store_analytics.common.constants import STATUS_PARTIAL, STATUS_SUCCESS
from store_analytics.common.exceptions import ConfigError
from store_analytics.common.table_registry import Tables
from store_analytics.engineering import compaction_job as cj

from sa_testkit.builders import fact_sales_line_df
from sa_testkit.spark_helpers import stub_job_io

RUN_DATE = datetime.date(2024, 1, 15)
FACT_DIR = "/data/synthmart/warehouse/core/fact_sales_line/sale_dt=2024-01-14"
POS_LINES_DIR = "/user/hive/warehouse/synth_stage.db/stg_pos_line_items/business_dt=2024-01-14"


def small_files(fake_hdfs, directory, count, size=2048):
    for index in range(count):
        fake_hdfs.write_file("%s/part-%05d.snappy.parquet" % (directory, index), b"x" * size)


def test_target_file_count_and_threshold():
    assert cj.target_file_count(0) == 1
    assert cj.target_file_count(600 * cj.MB, 256) == 3
    with pytest.raises(ValueError):
        cj.target_file_count(10, 0)
    many_small = cj.PartitionStats("t", "2024-01-14", "/x", 40, 40 * cj.MB)
    few = cj.PartitionStats("t", "2024-01-14", "/x", 3, 3 * cj.MB)
    big = cj.PartitionStats("t", "2024-01-14", "/x", 40, 40 * 200 * cj.MB)
    assert cj.needs_compaction(many_small) and not cj.needs_compaction(few) and not cj.needs_compaction(big)
    assert not cj.needs_compaction(None)


def test_lineage_is_declared_statically():
    assert cj.CompactionJob.job_name == "maint_compaction"
    assert cj.CompactionJob.input_tables == cj.CompactionJob.output_tables == cj.DEFAULT_TABLES
    assert set(cj.HIVE_SCRIPT_TABLES) <= set(cj.DEFAULT_TABLES)


def test_partition_path_and_parameters(spark, job_config):
    job = cj.CompactionJob(spark, job_config, RUN_DATE)
    assert job.compact_dt() == "2024-01-14"
    assert job.partition_path(Tables.FACT_SALES_LINE, "2024-01-14") == FACT_DIR
    assert job.partition_path(Tables.STG_POS_LINE_ITEMS, "2024-01-14") == POS_LINES_DIR
    assert job.engine() == "spark"
    picked = cj.CompactionJob(spark, job_config, RUN_DATE, params={"tables": "fact_sales_line,synth_audit.job_run_log"})
    assert picked.selected_tables() == [Tables.FACT_SALES_LINE, Tables.AUDIT_JOB_RUN_LOG]
    with pytest.raises(ConfigError):
        cj.CompactionJob(spark, job_config, RUN_DATE, params={"tables": "dim_store"}).selected_tables()
    with pytest.raises(ConfigError):
        cj.CompactionJob(spark, job_config, RUN_DATE, params={"engine": "impala"}).engine()


@pytest.mark.spark
def test_compacts_only_partitions_with_many_small_files(spark, job_config, fake_hdfs, tmp_path, monkeypatch):
    small_files(fake_hdfs, FACT_DIR, 24)
    small_files(fake_hdfs, POS_LINES_DIR, 3)
    job = cj.CompactionJob(spark, job_config, RUN_DATE)
    staged_to = []

    def stage_locally(frame, path, files):
        local = str(tmp_path / path.strip("/").replace("/", "_"))
        staged_to.append((path, files))
        frame.repartition(files).write.mode("overwrite").parquet(local)
        return spark.read.parquet(local)

    monkeypatch.setattr(job, "stage_partition", stage_locally)
    facts = fact_sales_line_df(spark)
    captured = stub_job_io(job, {Tables.FACT_SALES_LINE: facts})
    result = job.run(raise_on_failure=True)
    assert result.status == STATUS_SUCCESS
    expected_rows = facts.where("sale_dt = '2024-01-14'").count()
    assert expected_rows > 0
    assert captured[Tables.FACT_SALES_LINE].count() == expected_rows
    assert captured.calls == [(Tables.FACT_SALES_LINE, "overwrite", None)]
    assert staged_to == [("/data/synthmart/tmp/maint_compaction/%s/synth_core__fact_sales_line" % job.run_id, 1)]
    metrics = result.metrics
    assert metrics["tables_compacted"] == 1 and metrics["tables_skipped"] == 5
    assert metrics["fact_sales_line.files_before"] == 24 and metrics["fact_sales_line.files_after"] == 1
    assert metrics["stg_pos_line_items.files_before"] == 3


@pytest.mark.spark
def test_one_failing_table_makes_the_run_partial(spark, job_config, fake_hdfs, tmp_path, monkeypatch):
    small_files(fake_hdfs, FACT_DIR, 20)
    small_files(fake_hdfs, POS_LINES_DIR, 30)
    job = cj.CompactionJob(spark, job_config, RUN_DATE)
    monkeypatch.setattr(job, "stage_partition",
                        lambda frame, path, files: frame.localCheckpoint())
    stub_job_io(job, {Tables.FACT_SALES_LINE: fact_sales_line_df(spark)})  # stg_pos_line_items read fails
    result = job.run(raise_on_failure=True)
    assert result.status == STATUS_PARTIAL
    assert result.metrics["tables_failed"] == 1 and result.metrics["tables_compacted"] == 1


def test_hive_engine_runs_the_maintenance_script(spark, job_config, monkeypatch):
    from store_analytics.common import hive_utils
    calls = []
    monkeypatch.setattr(hive_utils, "run_beeline", lambda **kwargs: calls.append(kwargs) or "")
    job = cj.CompactionJob(spark, job_config, RUN_DATE, params={"engine": "hive", "compact_dt": "2024-01-13"})
    result = job.run(raise_on_failure=True)
    assert result.status == STATUS_SUCCESS and result.metrics["tables"] == len(cj.HIVE_SCRIPT_TABLES)
    assert calls[0]["hivevars"] == {"compact_dt": "2024-01-13"}
    assert calls[0]["sql_file"].endswith("sql/maintenance/compact_small_files.hql")


def test_refuses_the_partition_still_being_written(spark, job_config):
    job = cj.CompactionJob(spark, job_config, RUN_DATE, params={"compact_dt": "2024-01-15"})
    with pytest.raises(ConfigError):
        job.run(raise_on_failure=True)
