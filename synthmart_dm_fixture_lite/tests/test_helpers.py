"""Tests for the helper modules under src/: lakeio, sparkprofile, hive_apply and data_engineering.utils."""
import os

import pytest

import lakeio
import sparkprofile
from lakeio import get_config, get_schema, get_partition_columns, load_catalog, get_secret, invalidate_impala
from synthmart.data_engineering import utils

T = pytest.importorskip("pyspark.sql.types")

DAILY = "SYNTH_CORE.core_daily_balances"
STG_CUST = "SYNTH_STAGE.stg_customer"


# ------------------------------------------------------------------ catalog / get_schema

def test_catalog_has_the_tables_we_use():
    cat = load_catalog()   # keys are upper case
    assert DAILY.upper() in cat
    assert STG_CUST.upper() in cat
    # every row has a produced_by, landing feeds start with landing:
    for name, row in cat.items():
        assert row["produced_by"], name


def test_get_schema_matches_catalog_columns():
    cat = load_catalog()
    row = cat[DAILY.upper()]
    expected = [c.split(":")[0] for c in row["columns"].split("|") if c]
    schema = get_schema(DAILY, include_partitions=False)
    names = [f.name for f in schema.fields]
    assert names == expected
    # partition column comes last when asked for
    with_parts = get_schema(DAILY)
    assert with_parts.fields[-1].name == "business_date"
    assert get_partition_columns(DAILY) == ["business_date"]


def test_get_schema_types():
    schema = get_schema(STG_CUST)
    by_name = dict((f.name, f.dataType) for f in schema.fields)
    assert by_name["age_yrs"] == T.ShortType()
    assert by_name["tenure_months"] == T.IntegerType()
    assert by_name["cust_id"] == T.StringType()


# ------------------------------------------------------------------ config / vault / impala

def test_get_config_defaults(monkeypatch):
    monkeypatch.delenv("SQL_ENVIRONMENT", raising=False)
    cfg = get_config(config_dir="/nonexistent")
    assert cfg["environment"] == "dev"
    assert cfg["data_mart_name"] == "SYNTH_MART"
    assert cfg["sql_server_host"].endswith(".invalid")


def test_get_secret_is_placeholder(capsys):
    pwd = get_secret("svc_synthmart_dev", "synthmart/dev", "dev")
    assert pwd == "CHANGE_ME"
    assert "placeholder" in capsys.readouterr().out


def test_invalidate_impala_dry_run(dry_run, capsys, monkeypatch):
    calls = []
    monkeypatch.setattr(lakeio.subprocess, "call", lambda *a, **k: calls.append(a) or 0)
    rc = invalidate_impala(DAILY, "dev")
    out = capsys.readouterr().out
    assert rc == 0
    assert calls == []   # nothing ran
    assert "DRY_RUN" in out and "INVALIDATE METADATA" in out


# ------------------------------------------------------------------ sparkprofile

@pytest.mark.parametrize("mem,vcpu,expected", [
    (40, 4, (1, 4, 40)),
    (200, 16, (4, 4, 50)),
    (10, 1, (1, 1, 10)),
    (1, 2, (1, 2, 2)),     # memory floor of 2g per executor
])
def test_executor_layout(mem, vcpu, expected):
    assert sparkprofile._executor_layout(mem, vcpu) == expected


# ------------------------------------------------------------------ data_engineering.utils

def test_period_from_date():
    assert utils.period_from_date("2025-07-27") == "202507"
    assert utils.period_from_date("2024-12-31") == "202412"


def test_date_minus_days():
    assert utils.date_minus_days("2025-07-27", 3) == "2025-07-24"
    assert utils.date_minus_days("2025-03-01", 1) == "2025-02-28"
    assert utils.date_minus_days("20250301", 1, fmt="%Y%m%d") == "20250228"


def test_month_end_list_crosses_year():
    assert utils.month_end_list("202502", 4) == ["202502", "202501", "202412", "202411"]
    assert len(utils.month_end_list("202507", 13)) == 13


def test_sql_server_properties_use_placeholder():
    url, props = utils.get_sql_server_properties("dev", "/home/workbench")
    assert url.startswith("jdbc:sqlserver://")
    assert ".invalid" in url
    assert props["password"] == "CHANGE_ME"
    assert props["driver"] == utils.SQL_SERVER_DRIVER


class _NoWriteDF(object):
    columns = ["a", "b", "c"]

    @property
    def write(self):  # pragma: no cover - would mean the guard failed
        raise AssertionError("tried to write over JDBC in DRY_RUN")


def test_write_data_to_db_env_dry_run(dry_run, capsys):
    target = utils.write_data_to_db_env(_NoWriteDF(), "IQ_Test", "dev", "/home/workbench")
    assert target == "dbo.IQ_Test"
    assert "would write 3 columns" in capsys.readouterr().out


def test_execute_stored_proc_env_dry_run(dry_run, capsys, monkeypatch):
    monkeypatch.setattr(utils, "jaydebeapi", None)
    assert utils.execute_stored_proc_env("usp_IQ_Test_Merge", "dev", "/home/workbench", params=["2025-07-27", 3])
    out = capsys.readouterr().out
    assert "EXEC dbo.usp_IQ_Test_Merge ?,?" in out
    assert '"2025-07-27"' in out

