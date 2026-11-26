import pytest

pytest.importorskip("pyspark")

from synthmart.ingestion import jdbc_extract_ops_db as job  # noqa: E402


def test_outputs_are_landing_folders():
    assert job.OUTPUTS == ["/data/landing/merchants", "/data/landing/branches"]


def test_merchant_query_is_bounded_by_run_date():
    sql = job.merchant_query("2024-03-31")
    assert "DATE '2024-03-31'" in sql
    assert sql.startswith("(") and sql.endswith(" m")


def test_connection_properties_never_point_at_real_credentials(monkeypatch):
    monkeypatch.delenv("SYNTH_OPS_DB_PASSWORD", raising=False)
    props = job.connection_properties()
    assert props["password"].startswith("CHANGE_ME")
    assert props["driver"] == "org.postgresql.Driver"
