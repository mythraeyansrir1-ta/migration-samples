import pytest

pytest.importorskip("pyspark")

from synthmart.common import table_names as tn  # noqa: E402
from synthmart.ingestion import batch_control_client as bc  # noqa: E402


def test_open_batch_is_a_merge_into_acid_table():
    sql = bc.open_batch_sql("accounts", "2024-03-31", ts="2024-04-01 01:00:00")
    assert sql.startswith("MERGE INTO %s" % tn.AUDIT_BATCH_CONTROL)
    assert "'accounts_20240331'" in sql
    assert "WHEN NOT MATCHED THEN INSERT" in sql


def test_close_batch_validates_status():
    sql = bc.close_batch_sql("accounts_20240331", "CLOSED", 1250, ts="2024-04-01 02:00:00")
    assert "record_count = 1250" in sql
    with pytest.raises(ValueError):
        bc.close_batch_sql("x", "DONE", 1)


def test_sql_literal_escapes_quotes():
    assert bc.sql_literal("o'brien") == "o''brien"


def test_run_statements_dry_run_returns_script():
    script = bc.run_statements(["SELECT 1"], dry_run=True)
    assert script.startswith("SET hive.support.concurrency=true;")
    assert script.rstrip().endswith("SELECT 1;")


def test_beeline_cmd_uses_placeholder_host(monkeypatch):
    monkeypatch.delenv("BEELINE_JDBC_URL", raising=False)
    cmd = bc.beeline_cmd("/tmp/x.hql")
    assert cmd[0] == "beeline"
    assert "example.invalid" in cmd[2]
