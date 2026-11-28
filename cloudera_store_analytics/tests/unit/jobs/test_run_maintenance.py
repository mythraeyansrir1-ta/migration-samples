"""Tests for jobs/run_maintenance.py (cutoffs, beeline/impala actions, purge, compaction)."""
import datetime

import pytest

from store_analytics.common.constants import STATUS_SUCCESS
from store_analytics.common.job_base import JobResult
from store_analytics.jobs import run_maintenance as rm
from store_analytics.jobs import step_registry as sr

RUN = datetime.date(2024, 2, 4)


@pytest.fixture
def fake_spark(monkeypatch):
    sessions = []
    monkeypatch.setattr(sr, "get_spark_session",
                        lambda name, config, profile=None, extra_conf=None: sessions.append((name, profile)) or object())
    monkeypatch.setattr(sr, "stop_spark_session", lambda spark: True)
    return sessions


@pytest.fixture
def beeline_calls(monkeypatch):
    from store_analytics.common import hive_utils
    calls = []
    monkeypatch.setattr(hive_utils, "run_beeline",
                        lambda sql_file=None, query=None, hivevars=None, config=None, dry_run=False:
                        calls.append((sql_file, dict(hivevars), dry_run)) or "")
    return calls


@pytest.fixture
def impala_calls(monkeypatch):
    from store_analytics.common import impala_utils
    calls = []
    monkeypatch.setattr(impala_utils, "refresh_tables",
                        lambda tables, config=None, dry_run=False, invalidate=False:
                        calls.append(("invalidate" if invalidate else "refresh", list(tables))) or [])
    monkeypatch.setattr(impala_utils, "run_impala_file",
                        lambda path, config=None, dry_run=False, variables=None:
                        calls.append(("file", path, dict(variables or {}))) or "")
    monkeypatch.setattr(impala_utils, "compute_stats",
                        lambda table, incremental=False, partition_spec=None, config=None, dry_run=False:
                        calls.append(("stats", table, incremental)) or "")
    return calls


def test_retention_cutoffs_defaults():
    cutoffs = rm.retention_cutoffs(RUN)
    assert cutoffs["raw_cutoff_dt"] == "2022-12-31"
    assert cutoffs["stage_cutoff_dt"] == "2023-10-07"
    assert cutoffs["snapshot_cutoff_dt"] == cutoffs["raw_cutoff_dt"]
    core = datetime.date(2024, 2, 4) - datetime.timedelta(days=2555)
    assert cutoffs["core_cutoff_dt"] == core.isoformat()
    assert cutoffs["month_cutoff"] == core.strftime("%Y-%m")
    assert cutoffs["period_cutoff_id"].startswith("FY20") and len(cutoffs["period_cutoff_id"]) == 9
    assert list(cutoffs) == ["raw_cutoff_dt", "stage_cutoff_dt", "core_cutoff_dt", "snapshot_cutoff_dt",
                             "period_cutoff_id", "month_cutoff"]


def test_audit_cutoffs_follow_config(job_config):
    cutoffs = rm.audit_cutoffs(RUN, job_config.with_overrides({"retention.audit_days": 730}))
    assert cutoffs == {"run_dt": "2024-02-04", "audit_cutoff_dt": "2022-02-04", "info_cutoff_dt": "2023-11-06",
                       "auto_close_before_dt": "2024-01-05"}


def test_partition_cutoff_formats():
    day = datetime.date(2024, 1, 15)
    assert rm.partition_cutoff_value("sale_dt", day) == "2024-01-15"
    assert rm.partition_cutoff_value("snapshot_month", day) == "2024-01"
    assert rm.partition_cutoff_value("fiscal_period_id", day) == "FY2023P12"


def test_hive_retention_and_audit_purge_use_beeline(fake_spark, beeline_calls):
    code = rm.MaintenanceRunner.main(["--env", "dev", "--run-date", "2024-02-04", "--action", "hive_retention,audit_purge"])
    assert code == 0 and fake_spark == []
    (drop_file, drop_vars, _), (audit_file, audit_vars, _) = beeline_calls
    assert drop_file.endswith("sql/maintenance/drop_expired_partitions.hql")
    assert set(["raw_cutoff_dt", "period_cutoff_id", "month_cutoff", "core_db"]) <= set(drop_vars)
    assert drop_vars["raw_cutoff_dt"] == "2023-12-06"                # dev keeps 60 days of raw data
    assert audit_file.endswith("sql/maintenance/audit_retention_purge.hql")
    assert audit_vars["run_dt"] == "2024-02-04" and audit_vars["auto_close_before_dt"] == "2024-01-05"


def test_impala_refresh_from_table_list(fake_spark, impala_calls):
    code = rm.MaintenanceRunner.main(["--run-date", "2024-02-04", "--action", "impala_refresh"])
    assert code == 0
    kinds = [c[0] for c in impala_calls]
    assert kinds == ["invalidate", "refresh", "file"]
    assert "synth_core.v_sales_enriched" in impala_calls[0][1]
    assert "synth_mart.daily_store_sales" in impala_calls[1][1]
    assert impala_calls[2][1].endswith("sql/maintenance/invalidate_refresh_impala.sql")
    assert impala_calls[2][2] == {"run_dt": "2024-02-04"}


def test_compute_stats_incremental_for_partitioned(fake_spark, impala_calls):
    rm.MaintenanceRunner.main(["--run-date", "2024-02-04", "--action", "compute_stats",
                               "--tables", "synth_core.dim_store,synth_mart.daily_store_sales"])
    assert impala_calls == [("stats", "synth_core.dim_store", False), ("stats", "synth_mart.daily_store_sales", True)]
    impala_calls[:] = []
    rm.MaintenanceRunner.main(["--run-date", "2024-02-04", "--action", "compute_stats"])
    assert ("stats", "synth_core.fact_sales_line", True) in impala_calls


def test_purge_partitions_drops_and_removes_external_dirs(fake_spark, monkeypatch):
    from store_analytics.common import hdfs_utils, hive_utils
    dropped, removed = [], []
    monkeypatch.setattr(hive_utils, "drop_partitions_older_than",
                        lambda spark, table, column, cutoff, dry_run=False: dropped.append((table, column, cutoff))
                        or ["2023-01-01"])
    monkeypatch.setattr(hdfs_utils.HdfsClient, "ls", lambda self, path: [
        path + "/ingest_dt=2023-11-01", path + "/ingest_dt=2024-01-30", path + "/_SUCCESS"])
    monkeypatch.setattr(hdfs_utils.HdfsClient, "rm",
                        lambda self, path, recursive=False, skip_trash=False, missing_ok=False: removed.append(path))
    code = rm.MaintenanceRunner.main(["--env", "dev", "--run-date", "2024-02-04", "--action", "purge_partitions",
                                      "--tables", "synth_raw.pos_transactions_raw,synth_mart.daily_store_sales"])
    assert code == 0
    assert dropped == [("synth_raw.pos_transactions_raw", "ingest_dt", "2023-12-06"),
                       ("synth_mart.daily_store_sales", "sale_dt", "2022-12-31")]     # marts follow core_days (400 in dev)
    assert removed == ["/data/synthmart/raw/pos_transactions/ingest_dt=2023-11-01"]
    assert fake_spark == [("run_maintenance", "small")]


def test_purge_candidates_skip_full_history_tables():
    runner = rm.MaintenanceRunner.__new__(rm.MaintenanceRunner)
    runner.args = type("Args", (), {"tables": None})()
    candidates = runner.purge_candidates()
    assert "synth_stage.stg_price_history" not in candidates and "synth_audit.sla_breach_log" not in candidates
    assert "synth_core.fact_sales_line" in candidates and "synth_core.dim_store" not in candidates


def test_msck_repair_dry_run_and_compaction(fake_spark, monkeypatch):
    from store_analytics.common import hive_utils
    monkeypatch.setattr(hive_utils, "msck_repair", lambda spark, table: pytest.fail("dry-run must not repair"))
    calls = []

    def load(group, step):
        class FakeCompaction(object):
            job_name = "maint_compaction"

            def __init__(self, spark, config, run_date, dry_run=False, params=None):
                calls.append(dict(params or {}))

            def run(self, raise_on_failure=False):
                return JobResult("maint_compaction", "r", STATUS_SUCCESS, None, None, {"partitions_compacted": 2}, None)
        return FakeCompaction
    code = rm.MaintenanceRunner.main(["--run-date", "2024-02-04", "--action", "msck_repair,compaction", "--dry-run",
                                      "--tables", "synth_core.fact_sales_line", "--param", "engine=hive"],
                                     class_loader=load)
    assert code == 0
    assert calls[0]["tables"] == "synth_core.fact_sales_line" and calls[0]["engine"] == "hive"
    assert fake_spark == [("run_maintenance", "medium")]


def test_action_failure_and_usage_errors(fake_spark, beeline_calls, monkeypatch):
    from store_analytics.common import hive_utils

    def broken(**kwargs):
        raise RuntimeError("ACID lock timeout")
    monkeypatch.setattr(hive_utils, "run_beeline", broken)
    assert rm.MaintenanceRunner.main(["--run-date", "2024-02-04", "--action", "audit_purge"]) == 1
    assert rm.MaintenanceRunner.main(["--run-date", "2024-02-04"]) == 2
    assert rm.MaintenanceRunner.main(["--run-date", "2024-02-04", "--action", "vacuum"]) == 2
