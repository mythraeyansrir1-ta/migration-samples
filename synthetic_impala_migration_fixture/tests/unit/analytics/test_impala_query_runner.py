import pytest

from synthmart.analytics import impala_query_runner as r


def test_connection_params_default_to_kerberos(monkeypatch):
    monkeypatch.delenv("SYNTH_IMPALA_HOST", raising=False)
    params = r.connection_params()
    assert params["host"].endswith(".example.invalid")
    assert params["auth_mechanism"] == "GSSAPI"


def test_ldap_params_use_placeholders(monkeypatch):
    monkeypatch.delenv("SYNTH_IMPALA_PASSWORD", raising=False)
    params = r.connection_params(use_kerberos=False)
    assert params["password"] == "CHANGE_ME"


@pytest.mark.parametrize("sql,expected", [
    ("SELECT 1", True), ("  with x as (select 1) select * from x", True), ("SHOW TABLES", True),
    ("INSERT INTO t VALUES (1)", False), ("", False), ("DROP TABLE t", False),
])
def test_is_read_only(sql, expected):
    assert r.is_read_only(sql) is expected


def test_query_dry_run_and_write_rejected():
    out = r.query("SELECT 1")
    assert out["sql"] == "SELECT 1"
    with pytest.raises(ValueError):
        r.query("DELETE FROM t")


def test_rows_to_dicts():
    assert r.rows_to_dicts([("a",), ("b",)], [(1, 2)]) == [{"a": 1, "b": 2}]
