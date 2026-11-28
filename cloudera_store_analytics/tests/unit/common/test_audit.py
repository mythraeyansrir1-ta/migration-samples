"""Tests for store_analytics.common.audit."""
import datetime
import json
import re

import pytest

from store_analytics.common import audit
from store_analytics.common.exceptions import JobExecutionError

AUDIT_TABLE = "sa_audit_test.job_run_log"


@pytest.fixture(autouse=True)
def _no_oozie_env(monkeypatch):
    for name in ("OOZIE_WORKFLOW_ID", "OOZIE_WF_ID", "OOZIE_ACTION_CONF_XML", "SA_SUBMITTED_BY"):
        monkeypatch.delenv(name, raising=False)


def _config(tmp_path, **audit_settings):
    settings = {"enabled": True, "table": AUDIT_TABLE, "fail_job_on_audit_error": False,
                "spool_dir": str(tmp_path / "spool")}
    settings.update(audit_settings)
    return {"env": "dev", "audit": settings, "paths": {"local_staging_dir": str(tmp_path)}}


class ExplodingSpark(object):
    class sparkContext(object):  # noqa: N801 - mimics the attribute
        applicationId = "application_1_0001"

    def createDataFrame(self, rows, schema):  # noqa: N802
        raise RuntimeError("metastore unavailable")


# ---------------------------------------------------------------------------------------------
# identifiers and context
# ---------------------------------------------------------------------------------------------
def test_new_run_id_format_and_uniqueness():
    run_id = audit.new_run_id("build_fact_sales", "2024-01-15")
    assert re.match(r"^build_fact_sales-20240115-\d{8}T\d{6}-[0-9a-f]{8}$", run_id)
    assert audit.new_run_id("weird job/name!", datetime.date(2024, 1, 15)).startswith("weird_job_name-20240115-")
    assert len({audit.new_run_id("x", "2024-01-15") for _ in range(50)}) == 50


def test_oozie_workflow_id_sources(monkeypatch, tmp_path):
    assert audit.oozie_workflow_id() is None
    conf = tmp_path / "action.xml"
    conf.write_text("<configuration><property><name>oozie.action.id</name><value>a</value></property>"
                    "<property><name>oozie.job.id</name><value>0000123-240115-oozie-oozi-W</value></property>"
                    "</configuration>")
    monkeypatch.setenv("OOZIE_ACTION_CONF_XML", str(conf))
    assert audit.oozie_workflow_id() == "0000123-240115-oozie-oozi-W"
    monkeypatch.setenv("OOZIE_WORKFLOW_ID", "0000999-240116-oozie-oozi-W ")
    assert audit.oozie_workflow_id() == "0000999-240116-oozie-oozi-W"
    monkeypatch.delenv("OOZIE_WORKFLOW_ID")
    conf.write_text("<configuration><broken>")
    assert audit.oozie_workflow_id() is None


def test_submitted_by_and_yarn_id(monkeypatch):
    monkeypatch.setenv("SA_SUBMITTED_BY", "svc_synthmart")
    assert audit.submitted_by() == "svc_synthmart"
    assert audit.current_yarn_app_id(None) is None
    assert audit.current_yarn_app_id(ExplodingSpark()) == "application_1_0001"
    assert audit.current_yarn_app_id(object()) is None


def test_metrics_to_map_flattens_and_stringifies():
    flat = audit.metrics_to_map({
        "rows": 10, "ratio": 0.123456789, "ok": True, "skipped": None, "day": datetime.date(2024, 1, 15),
        "ts": datetime.datetime(2024, 1, 15, 2, 3, 4), "tables": ["a", "b"], "tags": {"b", "a"},
        "nested": {"reject": {"count": 2}}, "long": "x" * 5000,
    })
    assert flat["rows"] == "10"
    assert flat["ratio"] == "0.123457"
    assert flat["ok"] == "true"
    assert "skipped" not in flat
    assert flat["day"] == "2024-01-15" and flat["ts"] == "2024-01-15 02:03:04"
    assert json.loads(flat["tables"]) == ["a", "b"] and json.loads(flat["tags"]) == ["a", "b"]
    assert flat["nested.reject.count"] == "2"
    assert len(flat["long"]) == audit.MAX_METRIC_VALUE_LENGTH
    many = audit.metrics_to_map(dict(("k%03d" % i, i) for i in range(300)))
    assert len(many) == audit.MAX_METRIC_KEYS


# ---------------------------------------------------------------------------------------------
# records
# ---------------------------------------------------------------------------------------------
def test_build_record_matches_table_columns(tmp_path):
    logger = audit.AuditLogger(None, _config(tmp_path, enabled=False))
    start = datetime.datetime(2024, 1, 16, 2, 0, 0)
    record = logger.build_record("run-1", "build_toy", "daily_sales", datetime.date(2024, 1, 15), "SUCCESS",
                                 start_ts=start, end_ts=start + datetime.timedelta(seconds=90.4),
                                 input_tables=("a.b",), output_tables=["c.d"], metrics={"rows": 3},
                                 error_message="E" * 5000)
    assert list(record) == [name for name, _ in audit.AUDIT_COLUMNS] + ["run_dt"]
    assert record["duration_sec"] == 90
    assert record["run_date"] == "2024-01-15" and record["run_dt"] == "2024-01-16"
    assert record["env"] == "dev"
    assert record["metrics"] == {"rows": "3"}
    assert len(record["error_message"]) == audit.MAX_ERROR_LENGTH
    assert record["input_tables"] == ["a.b"] and record["output_tables"] == ["c.d"]


def test_disabled_audit_only_keeps_records(tmp_path):
    logger = audit.AuditLogger(None, _config(tmp_path, enabled=False))
    run_id = logger.start("build_toy", "daily_sales", "2024-01-15", ["x.y"], ["z.w"])
    final = logger.finish(run_id, "SUCCESS", metrics={"rows": 1})
    assert [r["status"] for r in logger.records] == ["RUNNING", "SUCCESS"]
    assert final["input_tables"] == ["x.y"] and final["duration_sec"] is not None
    assert not (tmp_path / "spool").exists()


def test_dry_run_does_not_insert(tmp_path):
    logger = audit.AuditLogger(ExplodingSpark(), _config(tmp_path), dry_run=True)
    logger.start("build_toy", "daily_sales", "2024-01-15")
    assert not (tmp_path / "spool").exists()


def test_failed_insert_is_spooled_and_replayed(tmp_path, monkeypatch):
    logger = audit.AuditLogger(ExplodingSpark(), _config(tmp_path))
    run_id = logger.start("build_toy", "daily_sales", "2024-01-15")
    logger.finish(run_id, "FAILED", error_message="ValueError: boom")
    spooled = list((tmp_path / "spool").glob("job_run_log_*.jsonl"))
    assert len(spooled) == 1
    lines = [json.loads(line) for line in spooled[0].read_text().splitlines()]
    assert [line["status"] for line in lines] == ["RUNNING", "FAILED"]

    inserted = []
    monkeypatch.setattr(logger, "_insert", lambda records: inserted.extend(records))
    assert logger.replay_spool() == 2
    assert isinstance(inserted[0]["start_ts"], datetime.datetime)
    assert not spooled[0].exists()
    assert logger.replay_spool() == 0


def test_fail_job_on_audit_error(tmp_path):
    logger = audit.AuditLogger(ExplodingSpark(), _config(tmp_path, fail_job_on_audit_error=True))
    with pytest.raises(JobExecutionError):
        logger.start("build_toy", "daily_sales", "2024-01-15")


def test_finish_for_unknown_run_id(tmp_path):
    logger = audit.AuditLogger(None, _config(tmp_path, enabled=False))
    record = logger.finish("stage_returns-20240115-20240116T020000-abcdef12", "SUCCESS")
    assert record["job_name"] == "stage_returns"
    assert record["run_date"] is None


# ---------------------------------------------------------------------------------------------
# local Spark round trip
# ---------------------------------------------------------------------------------------------
@pytest.fixture
def audit_table(spark):
    spark.sql("CREATE DATABASE IF NOT EXISTS sa_audit_test")
    spark.sql("DROP TABLE IF EXISTS %s" % AUDIT_TABLE)
    spark.createDataFrame([], audit.audit_schema()).write.partitionBy("run_dt").format("parquet") \
        .saveAsTable(AUDIT_TABLE)
    yield AUDIT_TABLE
    spark.sql("DROP DATABASE IF EXISTS sa_audit_test CASCADE")


@pytest.mark.spark
def test_start_and_finish_write_two_rows(spark, audit_table, tmp_path):
    logger = audit.AuditLogger(spark, _config(tmp_path))
    run_id = logger.start("build_toy", "daily_sales", "2024-01-15", ["synth_stage.stg_returns"],
                          ["synth_core.fact_returns"])
    logger.finish(run_id, "SUCCESS", metrics={"rows_written": 42, "nested": {"x": 1}})
    failed_id = logger.start("build_toy", "daily_sales", "2024-01-14")
    logger.finish(failed_id, "FAILED", error_message="ValueError: boom")

    rows = spark.table(audit_table).where("run_id = '%s'" % run_id).orderBy("load_ts").collect()
    assert [row.status for row in rows] == ["RUNNING", "SUCCESS"]
    assert rows[1].metrics["rows_written"] == "42" and rows[1].metrics["nested.x"] == "1"
    assert rows[1].input_tables == ["synth_stage.stg_returns"]
    assert rows[1].yarn_app_id == spark.sparkContext.applicationId
    assert rows[1].run_dt == rows[1].start_ts.strftime("%Y-%m-%d")

    last = logger.last_successful_run("build_toy")
    assert last["run_id"] == run_id and last["run_date"] == "2024-01-15"
    assert logger.last_successful_run("build_toy", before_date="2024-01-15") is None
    failures = logger.failed_runs(rows[1].run_dt)
    assert [f["run_id"] for f in failures] == [failed_id]
    assert not (tmp_path / "spool").exists()
