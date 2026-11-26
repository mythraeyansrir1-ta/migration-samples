import datetime as dt

import pytest

from synthmart.common import audit
from synthmart.common import table_names as tn
from synthmart.common.catalog_columns import column_names


def test_audit_row_matches_job_run_log_columns():
    row = audit.build_audit_row("ingest_accounts", "2024-03-31", "SUCCEEDED", dt.datetime(2024, 4, 1, 2, 0))
    assert set(row) == set(column_names(tn.AUDIT_JOB_RUN_LOG))
    assert row["error_message"] is None
    assert row["host"]


def test_error_message_is_truncated():
    row = audit.build_audit_row("x", "2024-03-31", "FAILED", None, error_message="e" * 5000, run_id="r1")
    assert len(row["error_message"]) == 4000
    assert row["run_id"] == "r1"


def test_job_audit_records_success_and_failure(monkeypatch):
    written = []
    monkeypatch.setattr(audit, "write_audit_row", lambda spark, row: written.append(row))

    with audit.JobAudit(None, "build_dim_date", "2024-03-31") as a:
        a.rows_written = 42
    with pytest.raises(RuntimeError):
        with audit.JobAudit(None, "build_dim_date", "2024-03-31"):
            raise RuntimeError("boom")

    assert [r["status"] for r in written] == ["SUCCEEDED", "FAILED"]
    assert written[0]["rows_written"] == 42
    assert written[1]["error_message"] == "boom"
    assert written[0]["end_ts"] >= written[0]["start_ts"]


def test_audit_failure_never_masks_job(monkeypatch):
    def broken(spark, row):
        raise IOError("metastore down")

    monkeypatch.setattr(audit, "write_audit_row", broken)
    with audit.JobAudit(None, "x", "2024-03-31"):
        pass  # no exception escapes


def test_disabled_audit_writes_nothing(monkeypatch):
    written = []
    monkeypatch.setattr(audit, "write_audit_row", lambda spark, row: written.append(row))
    with audit.JobAudit(None, "x", "2024-03-31", enabled=False):
        pass
    assert written == []
