import datetime as dt
from decimal import Decimal

import pytest

pytest.importorskip("pyspark")

from minimart.common import tables as tn  # noqa: E402
from minimart.common.spark_utils import parse_delimited  # noqa: E402
from minimart.data_engineering import build_core  # noqa: E402
from minimart.ingestion import jdbc_pull_reference, load_customers_accounts, load_transactions  # noqa: E402


def _declared(module):
    return [x for x in module.INPUTS + module.OUTPUTS if not x.startswith(("/", "jdbc:"))]


def test_declared_tables_exist():
    for module in (load_transactions, load_customers_accounts, build_core):
        assert set(_declared(module)) <= set(tn.ALL_TABLES)


def test_to_record_accepts_and_rejects(fixture_lines):
    rows = [load_transactions.to_record(parse_delimited(l, "|", 8)) for l in fixture_lines[1:]]
    good = [r for r in rows if r]
    assert [r[0] for r in good] == ["T000001", "T000002", "T000003", "T000004"]
    assert good[2][2] is None and good[0][4] == Decimal("42.10")


def test_status_normalisation():
    assert load_customers_accounts.normalise_status(" a30 ") == "ARREARS_30"
    assert load_customers_accounts.normalise_status("OPEN") == "OPEN"
    assert load_customers_accounts.normalise_status(None) is None


def test_reference_pull_targets(monkeypatch):
    monkeypatch.setenv("MINI_OPS_DB_PASSWORD", "from-env")
    assert jdbc_pull_reference.ops_connection_props()["password"] == "from-env"
    assert set(jdbc_pull_reference.extract_targets()) == {"merchant_ref", "product_ref"}


def test_calendar_rows_and_dpd():
    rows = build_core.calendar_rows("2024-06-29", "2024-07-01")
    assert [r[0] for r in rows] == [20240629, 20240630, 20240701]
    assert rows[1][1] == dt.date(2024, 6, 30) and rows[1][8] is True and rows[0][7] is True
    assert len(rows[0]) == len(tn.columns(tn.CORE_D_CALENDAR))
    assert build_core.status_to_dpd("arrears_60") == 60 and build_core.status_to_dpd("??") == 0


def test_stage_accounts(spark):
    cols = tn.columns(tn.RAW_ACCT_MASTER)
    raw = spark.createDataFrame(
        [("A1", "C1", "P1", "2020-01-05", None, "a", "1000.00", "250.50", "USD", "2024-06-30"),
         ("A2", "C2", "P1", "2021-03-01", None, "A90", "500", "490", "USD", "2024-06-29")],
        ", ".join("%s string" % c for c in cols))
    out = load_customers_accounts.stage_accounts(raw, "2024-06-30").collect()
    assert len(out) == 1 and out[0]["acct_status"] == "OPEN" and len(out[0]["row_hash"]) == 64


def test_scd2_expires_changed_rows(spark):
    cur = spark.createDataFrame(
        [(1, "A1", "OPEN", dt.date(2024, 1, 1), dt.date(9999, 12, 31), True),
         (2, "A2", "OPEN", dt.date(2024, 1, 1), dt.date(9999, 12, 31), True)],
        ["acct_key", "acct_no", "acct_status", "valid_from", "valid_to", "is_current"])
    inc = spark.createDataFrame([("A1", "CLOSED"), ("A2", "OPEN"), ("A3", "OPEN")], ["acct_no", "acct_status"])
    out = {(r.acct_no, r.is_current): r for r in
           build_core.scd2(cur, inc, "acct_no", "acct_key", ["acct_status"], "2024-06-30").collect()}
    assert out[("A1", False)].valid_to == dt.date(2024, 6, 29)
    assert out[("A1", True)].acct_status == "CLOSED" and out[("A1", True)].acct_key == 3
    assert out[("A3", True)].acct_key == 4 and ("A2", False) not in out
