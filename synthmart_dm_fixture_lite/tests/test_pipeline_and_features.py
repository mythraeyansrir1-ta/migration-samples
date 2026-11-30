"""pipeline_loads / feature_builders / customer_360: pure helpers plus a few tiny local Spark tests."""
from decimal import Decimal

import pytest

from synthmart.data_engineering import pipeline_loads as pl
from synthmart.features import feature_builders as fb
from synthmart.features import customer_360 as c360


# ------------------------------------------------------------------ pipeline_loads, no spark

def test_period_bounds():
    assert pl.period_bounds("202507") == ("2025-07-01", "2025-08-01")
    assert pl.period_bounds("202412") == ("2024-12-01", "2025-01-01")


@pytest.mark.parametrize("d,expected", [
    ("2025-07-31", True),
    ("2025-07-27", False),
    ("2024-02-29", True),
    ("2025-02-28", True),
    ("2024-02-28", False),
])
def test_is_month_end(d, expected):
    assert pl._is_month_end(d) is expected


def test_stage_lists_line_up():
    # every rollup has a catalog table core_<name>, every dim has keys
    assert len(pl.ROLLUPS) == 5
    assert set(pl.DIM_KEYS) == {"core_customer_dim", "core_account_dim", "core_household", "core_branch_dim"}
    assert "stg_business_calendar" in pl.STAGE_TABLES
    assert pl.STAGES == ["stage", "core_dims", "daily", "monthly"]


def test_main_dispatch_runs_only_requested_stage(monkeypatch):
    called = []
    monkeypatch.setattr(pl, "run_stage", lambda spark, d: called.append(("stage", d)) or "2025-07-25")
    monkeypatch.setattr(pl, "run_core_dims", lambda spark, d: called.append(("core_dims", d)))
    monkeypatch.setattr(pl, "run_daily", lambda spark, s, e, k: called.append(("daily", e)) or [e])
    monkeypatch.setattr(pl, "run_monthly", lambda spark, p, n: called.append(("monthly", p)) or [p])

    done = pl.main(None, stage="core_dims", load_date="2025-07-27")
    assert called == [("core_dims", "2025-07-27")]
    assert list(done) == ["core_dims"]


def test_main_all_skips_monthly_mid_month(monkeypatch):
    called = []
    monkeypatch.setattr(pl, "run_stage", lambda spark, d: called.append("stage") or "2025-07-25")
    monkeypatch.setattr(pl, "run_core_dims", lambda spark, d: called.append("core_dims"))
    monkeypatch.setattr(pl, "run_daily", lambda spark, s, e, k: called.append("daily:" + e) or [e])
    monkeypatch.setattr(pl, "run_monthly", lambda spark, p, n: called.append("monthly"))
    pl.main(None, stage="all", load_date="2025-07-27")
    # daily picks up the business date the stage returned
    assert called == ["stage", "core_dims", "daily:2025-07-25"]


# ------------------------------------------------------------------ feature_builders, no spark

def test_build_parquet_path():
    p = fb.build_parquet_path("SYNTH_MART", "CREDIT", "2025-07-27", "202507")
    assert p == "/tables/SYNTH_MART/CREDIT/FD_CREDIT_2025-07-27/202507.parquet"


def test_prior_periods_and_sql_list():
    ps = fb.prior_periods("202502", 3)
    assert ps == ["202502", "202501", "202412"]
    assert fb.period_in_list_sql(ps) == "('202502','202501','202412')"


def test_month_range_and_bounds():
    assert fb.month_range("202512") == ("2025-12-01", "2026-01-01")
    assert fb.month_bounds("202402") == ("2024-02-01", "2024-02-29")


def test_config_block():
    assert fb.data_mart_name == "SYNTH_MART"
    assert len(fb.run_dates) == len(fb.periods)
    for d, p in zip(fb.run_dates, fb.periods):
        assert d[:4] + d[5:7] == p
    assert fb.JOB_ORDER == ["digital", "credit", "deposit", "revenue", "txn"]
    # bands must cover 0..31 login days without gaps
    covered = set()
    for lo, hi, _ in fb.ENGAGEMENT_BANDS:
        covered |= set(range(lo, hi + 1))
    assert covered == set(range(0, 32))


def test_feature_main_dispatch(monkeypatch):
    seen = []
    monkeypatch.setitem(fb.JOBS, "credit", lambda spark, rd, p: seen.append((rd, p)) or "/x")
    out = fb.main(None, job="credit", run_date="2025-06-29")
    assert out == {"credit": "/x"}
    assert seen == [("2025-06-29", "202506")]
    with pytest.raises(ValueError):
        fb.main(None, job="nbs", run_date="2025-06-29")


# ------------------------------------------------------------------ customer_360, no spark

def test_c360_path_matches_builders():
    assert c360.path_for("DEPOSIT", "2025-07-27", "202507") == \
        fb.build_parquet_path("SYNTH_MART", "DEPOSIT", "2025-07-27", "202507")


def test_parquet_exists_dry_run(dry_run, capsys):
    assert c360.parquet_exists("/tables/SYNTH_MART/C360/FD_C360_2025-07-27/202507.parquet") is True
    assert "DRY_RUN" in capsys.readouterr().out


# ------------------------------------------------------------------ tiny spark tests

@pytest.mark.spark
def test_carry_forward_and_mtd(spark):
    rows = [
        ("A1", "C1", "DDA", Decimal("100.00"), Decimal("90.00"), "2025-07-01"),
        ("A1", "C1", "DDA", Decimal("300.00"), Decimal("300.00"), "2025-07-03"),
        ("A2", "C2", "SAV", Decimal("50.00"), Decimal("50.00"), "2025-07-02"),
    ]
    bal = spark.createDataFrame(rows, "acct_id string, cust_id string, product_family string, "
                                      "ledger_bal decimal(18,2), avail_bal decimal(18,2), business_date string")
    days = ["2025-07-01", "2025-07-02", "2025-07-03"]
    filled = pl.carry_forward(spark, bal, days)
    out = pl.add_mtd_average(filled).cache()
    got = dict(((r["acct_id"], r["business_date"]), r) for r in out.collect())
    # A1 has no row on the 2nd -> carried forward from the 1st
    assert got[("A1", "2025-07-02")]["ledger_bal"] == Decimal("100.00")
    assert got[("A1", "2025-07-03")]["avg_bal_mtd"] == Decimal("166.67")
    # A2 starts on the 2nd, nothing before it
    assert ("A2", "2025-07-01") not in got
    assert got[("A2", "2025-07-03")]["day_of_month_cnt"] == 2
    out.unpersist()


@pytest.mark.spark
def test_fill_nulls_and_to_int_counts(spark):
    df = spark.createDataFrame(
        [("C1", None, None, "202507"), ("C2", 3.5, "HIGH", "202507")],
        "cust_id string, x double, band string, period string",
    )
    filled = fb.fill_nulls(df)
    r = filled.where("cust_id = 'C1'").first()
    assert r["x"] == 0 and r["band"] == "UNK"
    ints = fb.to_int_counts(df.withColumn("n", df["x"].cast("int")), ["n"])
    assert dict(ints.dtypes)["n"] == "int"
    assert ints.where("cust_id = 'C1'").first()["n"] == 0


@pytest.mark.spark
def test_dpd_buckets_and_slope(spark):
    import pyspark.sql.functions as F
    df = spark.createDataFrame([(0,), (15,), (45,), (95,), (150,), (None,)], "dpd_max int")
    got = [r[0] for r in df.select(fb.dpd_bucket_expr().alias("b")).collect()]
    assert got == ["CURRENT", "DPD_0_30", "DPD_30_60", "DPD_90_120", "DPD_120_PLUS", "CURRENT"]

    hist = spark.createDataFrame([("C1", "202505", 10.0), ("C1", "202506", 20.0), ("C1", "202507", 30.0)],
                                 "cust_id string, period string, total_rev double")
    s = fb.slope_over_window(hist, "total_rev", 3).where(F.col("period") == "202507").first()
    assert s["total_rev_slope"] == pytest.approx(10.0)


@pytest.mark.spark
def test_derive_c360_and_balance_gap(spark):
    wide = spark.createDataFrame(
        [("C1", 100.0, 50.0, None, "NE", 1, 2, 10.0, 300.0),
         ("C2", None, None, "SE", None, None, None, None, None)],
        "cust_id string, dep_bal double, credit_bal double, region_cd string, br_region_cd string, "
        "digital_flag int, product_cnt int, total_rev_12m double, ledger_bal_me double",
    )
    out = c360.derive_c360(wide, "202507")
    r1 = out.where("cust_id = 'C1'").first()
    r2 = out.where("cust_id = 'C2'").first()
    assert r1["total_bal"] == Decimal("150.00") and r1["region_cd"] == "NE"
    assert r2["region_cd"] == "SE" and r2["digital_flag"] == 0 and r2["period"] == "202507"
    gaps = c360.balance_reconcile(out)
    assert gaps.first()["cust_id"] == "C1"   # 100 vs 300 is a 66% gap
