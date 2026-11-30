"""iq_pipelines: schema_constants, the CASE helpers, run_iq_loads DRY_RUN paths and the job runner."""
import os
import sqlite3

import pytest

from lakeio import load_catalog, get_schema
from synthmart.iq_pipelines import schema_constants as sc
from synthmart.iq_pipelines import run_iq_loads as riq
from synthmart.iq_pipelines import build_customer_summary as bcs


# ------------------------------------------------------------------ schema_constants

def test_constants_point_at_catalog_tables():
    cat = load_catalog()
    assert sc.MART_RM_BOOK == "SYNTH_MART.mart_rm_book"
    for name in (sc.MART_CUSTOMER_SUMMARY, sc.MART_ATTRITION_SCORES, sc.MART_RM_BOOK, sc.MART_SHAP_EXPLANATIONS,
                 sc.MART_SCORE_HISTORY, sc.AUD_JOB_RUNS, sc.AUD_MODEL_METRICS):
        assert name.upper() in cat, name
        assert name.split(".")[0] in ("SYNTH_MART", "SYNTH_AUDIT")


def test_iq_table_map():
    for hive_tbl, (iq_tbl, proc) in sc.IQ_TABLE_MAP.items():
        assert iq_tbl.startswith("IQ_")
        assert proc == "usp_" + iq_tbl + "_Merge", proc
    assert sc.iq_target(sc.MART_RM_BOOK) == ("IQ_RMBook", "usp_IQ_RMBook_Merge")
    # every loaded IQ table shows up in the load order
    loaded = set(v[0] for v in sc.IQ_TABLE_MAP.values()) | {sc.IQ_DAILY_BALANCES[0]}
    assert loaded == set(sc.IQ_LOAD_ORDER)


def test_customer_summary_cols_follow_catalog():
    names = [f.name for f in get_schema(sc.MART_CUSTOMER_SUMMARY).fields]
    expected = ["CBM" if n == "a_user_id" else n for n in names]
    assert sc.IQ_CUSTOMER_SUMMARY_COLS == expected
    assert [f.name for f in sc.IQ_CUSTOMER_SUMMARY_SCHEMA.fields] == expected


# ------------------------------------------------------------------ CASE helpers

def test_band_case_runs_in_sqlite():
    # the CASE text is plain ANSI, sqlite is enough to check the thresholds
    conn = sqlite3.connect(":memory:")
    conn.execute("CREATE TABLE s (cust_id TEXT, score REAL)")
    conn.executemany("INSERT INTO s VALUES (?, ?)",
                     [("C1", 0.95), ("C2", 0.80), ("C3", 0.61), ("C4", 0.40), ("C5", 0.2), ("C6", 0.05)])
    q = " ".join(["SELECT cust_id,", riq.band_case("score"), "AS band FROM s ORDER BY cust_id"])
    got = dict(conn.execute(q).fetchall())
    conn.close()
    assert got == {"C1": "VERY HIGH", "C2": "VERY HIGH", "C3": "HIGH", "C4": "MEDIUM", "C5": "LOW",
                   "C6": "VERY LOW"}


@pytest.mark.parametrize("env,disable,expected", [
    ("dev", "0", True),
    ("prod", "0", False),
    ("dev", "1", False),
])
def test_should_mask(monkeypatch, env, disable, expected):
    monkeypatch.setenv("IQ_DISABLE_MASK", disable)
    assert riq.should_mask(env) is expected


def test_mask_expr(monkeypatch):
    monkeypatch.setenv("IQ_DISABLE_MASK", "0")
    assert riq.mask_expr("cust_id", "dev") == "synth_mask_acct(cust_id) AS cust_id"
    assert riq.mask_expr("cust_id", "prod") == "cust_id"


# ------------------------------------------------------------------ DRY_RUN paths

def test_watermark_dry_run(dry_run, capsys):
    assert riq.read_iq_watermark(None, "dev") == "1900-01-01"
    assert "DRY_RUN" in capsys.readouterr().out


def test_purge_staging_dry_run(dry_run, capsys):
    assert riq.purge_iq_staging("dev", "IQ_JobRuns") is False
    assert "TRUNCATE TABLE stage.IQ_JobRuns" in capsys.readouterr().out


def test_ship_calls_write_then_proc(monkeypatch, in_tmp):
    calls = []
    monkeypatch.setattr(riq, "write_data_to_db_env",
                        lambda df, t, env, home, mode="overwrite": calls.append(("write", t, mode)))
    monkeypatch.setattr(riq, "execute_stored_proc_env",
                        lambda p, env, home, params=None: calls.append(("proc", p, params)))
    riq.ship("df", "IQ_RMBook", "usp_IQ_RMBook_Merge", "dev", params=["2025-07-25"])
    assert calls == [("write", "IQ_RMBook", "overwrite"), ("proc", "usp_IQ_RMBook_Merge", ["2025-07-25"])]
    assert os.listdir(os.path.join(str(in_tmp), "logs", "iq_loads"))


def test_job_run_recorder(fake_spark, monkeypatch):
    written = []
    monkeypatch.setattr(riq, "write_hive_table_from_schema",
                        lambda spark, df, tbl, mode="append": written.append((tbl, mode)))
    rec = riq.JobRunRecorder(fake_spark, "2025-07-25")
    rec.start("rm_book")
    rec.finish("rm_book", True, 42)
    assert rec.flush() == 2
    rows, schema = fake_spark.created[0]
    assert [r[4] for r in rows] == ["S", "C"]
    assert rows[1][5] == 42 and rows[1][6] == "2025-07-25"
    assert schema is sc.JOB_RUN_SCHEMA
    assert written == [(sc.AUD_JOB_RUNS, "append")]
    assert rec.flush() == 0   # nothing left


def test_main_runs_jobs_and_stops_on_required_failure(fake_spark, monkeypatch, dry_run):
    ran = []

    def ok(spark, bd, env, rec):
        ran.append("ok")
        return 1

    def boom(spark, bd, env, rec):
        ran.append("boom")
        raise RuntimeError("load failed")

    monkeypatch.setattr(riq, "JOBS", [("build_rm_book", ok), ("customer_summary", boom), ("rm_book", ok)])
    monkeypatch.setattr(riq, "write_hive_table_from_schema", lambda *a, **k: None)
    res = riq.main(fake_spark, "all", "2025-07-25", "dev")
    assert res == {"build_rm_book": True, "customer_summary": False}
    assert ran == ["ok"] + ["boom"] * (riq.RETRIES + 1)


def test_resolve_dates(monkeypatch):
    monkeypatch.setattr(bcs, "get_most_recent_business_date", lambda spark, as_of=None: as_of or "2025-07-25")
    d = bcs.resolve_dates(None, "2025-07-25")
    assert d["period"] == "202507"
    assert d["prior_business_date"] == "2025-07-24"
    assert d["periods_12m"][-1] == "202408"


# ------------------------------------------------------------------ spark

@pytest.mark.spark
def test_band_case_in_spark_matches_sqlite(spark):
    df = spark.createDataFrame([("C1", 0.95), ("C3", 0.61), ("C6", 0.05)], "cust_id string, score double")
    df.createOrReplaceTempView("v_test_scores")
    q = " ".join(["SELECT cust_id,", riq.band_case("score"), "AS band FROM v_test_scores"])
    got = dict((r["cust_id"], r["band"]) for r in spark.sql(q).collect())
    assert got == {"C1": "VERY HIGH", "C3": "HIGH", "C6": "VERY LOW"}


@pytest.mark.spark
def test_rename_rm_and_duplicate_keys(spark):
    df = spark.createDataFrame([("C1", "U1"), ("C1", "U2"), ("C2", "U1")], "cust_id string, a_user_id string")
    renamed = bcs.rename_rm(df)
    assert "CBM" in renamed.columns and "a_user_id" not in renamed.columns
    assert bcs.duplicate_key_check(renamed, "IQ_CustomerSummary") == 1
    assert riq.duplicate_key_check(renamed, "IQ_JobRuns") == 0   # no keys configured -> no check
