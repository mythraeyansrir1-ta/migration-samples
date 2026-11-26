import sqlite3

import pytest

from synthmart.common import sql_templates


def test_render_supports_hivevar_hiveconf_and_plain():
    text = "SELECT * FROM ${hivevar:db}.t WHERE d='${run_date}' AND q='${hiveconf:queue}'"
    out = sql_templates.render(text, {"db": "synth_audit", "run_date": "2024-03-31", "queue": "analytics"})
    assert out == "SELECT * FROM synth_audit.t WHERE d='2024-03-31' AND q='analytics'"


def test_render_reports_all_missing_variables():
    with pytest.raises(KeyError) as err:
        sql_templates.render("${a} ${hivevar:b} ${c}", {"c": 1})
    assert "a, b" in str(err.value)


def test_split_statements_drops_set_comments_and_add_jar():
    text = "SET x=1;\n-- only a comment;\nADD JAR /tmp/x.jar;\nSELECT 1;\nSELECT 2\nFROM t;\n"
    assert sql_templates.split_statements(text) == ["SELECT 1", "SELECT 2\nFROM t"]


def test_render_file_against_fixture(fixtures_dir, monkeypatch):
    monkeypatch.setattr(sql_templates, "SQL_ROOT", fixtures_dir)
    stmts = sql_templates.render_file("common/sample_query.hql", {"audit_db": "synth_audit", "run_date": "2024-03-31"})
    assert len(stmts) == 2
    assert all("synth_audit.job_run_log" in s for s in stmts)


def test_repo_database_ddl_splits_into_six_statements():
    stmts = sql_templates.split_statements(sql_templates.load_sql("ddl/00_create_databases.hql"))
    assert len(stmts) == 6
    assert all(s.startswith("CREATE DATABASE IF NOT EXISTS synth_") for s in stmts)


def test_rendered_select_is_valid_sql_on_an_in_memory_database(fixtures_dir, monkeypatch):
    """Sanity-check the rendered text with sqlite (a local stand-in, not a cluster)."""
    monkeypatch.setattr(sql_templates, "SQL_ROOT", fixtures_dir)
    stmts = sql_templates.render_file("common/sample_query.hql", {"audit_db": "main", "run_date": "2024-03-31"})
    conn = sqlite3.connect(":memory:")
    conn.execute("CREATE TABLE job_run_log (job_name TEXT, status TEXT, run_date TEXT)")
    conn.executemany("INSERT INTO job_run_log VALUES (?, ?, ?)", [
        ("ingest_accounts", "SUCCEEDED", "2024-03-31"),
        ("build_fact_transaction", "FAILED", "2024-03-31"),
        ("build_fact_transaction", "SUCCEEDED", "2024-03-30"),
    ])
    by_status = dict(conn.execute(stmts[0]).fetchall())
    assert by_status == {"SUCCEEDED": 1, "FAILED": 1}
    assert conn.execute(stmts[1]).fetchall() == [("build_fact_transaction",)]
    conn.close()
