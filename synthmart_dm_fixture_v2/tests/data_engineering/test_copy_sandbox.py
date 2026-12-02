import pytest
pytest.importorskip("pyspark")
from synthmart.data_engineering import copy_sandbox_to_prod as cs
import datetime
import os
from synthmart.data_engineering import delete_partitions as dp


def test_sandbox_url():
    url = cs.sandbox_url({"sql_server_host": "sqlsrv-mart-dev.synthcorp.invalid"}, cs.SANDBOX_DB)
    assert url == ("jdbc:sqlserver://sqlsrv-mart-dev.synthcorp.invalid:1433;databaseName=SynthSandbox_Dev;"
                   "encrypt=true;trustServerCertificate=true")


def test_fallback_password_is_placeholder():
    assert "CHANGE_ME" in cs.SANDBOX_FALLBACK_PASSWORD


def test_sandbox_tables_have_keys():
    assert set(cs.SANDBOX_TABLES.values()) <= {"cust_id", "branch_id"}
    assert all(t.startswith("SBX_") for t in cs.SANDBOX_TABLES)


def test_null_key_check(spark):
    df = spark.createDataFrame([("C1",), ("",), (None,), ("  ",)], "cust_id string")
    assert cs.null_key_check(df, "cust_id", "SBX_RM_OVERRIDES") == 3


def test_null_key_check_clean(spark):
    df = spark.createDataFrame([("B1",), ("B2",)], "branch_id string")
    assert cs.null_key_check(df, "branch_id", "SBX_BRANCH_TARGETS") == 0


class _Ctx(object):
    # sqlContext stand-in; serves the core dim lookup from a small frame
    def __init__(self, core):
        self.core = core
        self.queries = []

    def sql(self, q):
        self.queries.append(q)
        return self.core


def test_check_keys_counts_missing(spark):
    core = spark.createDataFrame([("C1",), ("C2",)], "cust_id string")
    sbx = spark.createDataFrame([("C1", "x"), ("C9", "y"), ("C9", "z")], "cust_id string, v string")
    ctx = _Ctx(core)
    assert cs.check_keys(ctx, sbx, "cust_id") == 1
    assert "core_customer_dim" in ctx.queries[0]


def test_check_keys_skips_branch_tables(spark):
    ctx = _Ctx(None)
    assert cs.check_keys(ctx, None, "branch_id") == 0
    assert ctx.queries == []


# ------------------------------------------------------------
# moved in from test_delete_partitions.py
class _DropCtx(object):
    def __init__(self):
        self.ran = []

    def sql(self, stmt):
        self.ran.append(stmt)


def test_module_is_dry_by_default():
    # conftest sets DRY_RUN=1 before the module is imported
    assert dp.DRY_RUN is True


def test_bad_dates_are_weekdays_in_feb():
    for d in dp.BAD_DATES:
        dt = datetime.datetime.strptime(d, "%Y-%m-%d").date()
        assert dt.month == 2 and dt.year == 2025
        assert dt.weekday() < 5, d


def test_bad_dates_sorted_unique():
    assert dp.BAD_DATES == sorted(set(dp.BAD_DATES))


def test_drop_daily_prints_only(capsys):
    ctx = _DropCtx()
    n = dp.drop_daily(ctx, dp.BAD_DATES[:3])
    assert n == 3
    assert ctx.ran == []
    out = capsys.readouterr().out
    assert "business_date='2025-02-03'" in out
    assert out.count("core_daily_balances") == 3


def test_drop_daily_runs_when_not_dry(monkeypatch):
    monkeypatch.setattr(dp, "DRY_RUN", False)
    ctx = _DropCtx()
    dp.drop_daily(ctx, ["2025-02-03"])
    assert len(ctx.ran) == 1


def test_write_drop_log(tmp_path):
    p = str(tmp_path / "logs" / "drop.txt")
    dp.write_drop_log(["2025-02-03"], ["202502"], path=p)
    dp.write_drop_log([], [], path=p)
    with open(p) as fh:
        text = fh.read()
    assert text.count("run ") == 2
    assert "business_date=2025-02-03" in text
    assert "txn_month=202502" in text
    assert os.path.isdir(str(tmp_path / "logs"))
