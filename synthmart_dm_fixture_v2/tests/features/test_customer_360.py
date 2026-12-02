from decimal import Decimal
import pytest
pytest.importorskip("pyspark")
from synthmart.features import customer_360 as c360
from synthmart.features.customer_360 import C360Validator


def test_path_for():
    p = c360.path_for("C360", "2025-07-27", "202507")
    assert p == "/tables/SYNTH_MART/C360/FD_C360_2025-07-27/202507.parquet"


def test_c360_cols_key_first():
    assert c360.C360_COLS[0] == "cust_id"
    assert len(c360.C360_COLS) == len(set(c360.C360_COLS))


def test_stages_are_methods():
    for s in c360.STAGES:
        assert callable(getattr(c360.Customer360, s)), s


def test_region_fix_targets_are_upper():
    assert all(v == v.upper() for v in c360.REGION_FIX.values())


@pytest.fixture
def wide(spark):
    rows = [
        ("C1", 100.0, 50.0, None, "NE", 1, 3, 1200.0),
        ("C2", None, None, None, None, None, None, None),
    ]
    schema = ("cust_id string, dep_bal double, credit_bal double, region_cd string, br_region_cd string, "
              "digital_flag int, product_cnt int, total_rev_12m double")
    return spark.createDataFrame(rows, schema)


def test_derive_c360(wide):
    out = {r["cust_id"]: r for r in c360.derive_c360(wide, "202507").take(5)}
    assert out["C1"]["total_bal"] == Decimal("150.00")
    assert out["C1"]["region_cd"] == "NE"
    assert out["C2"]["region_cd"] == "UNK"
    assert out["C2"]["digital_flag"] == 0
    assert out["C2"]["product_cnt"] == 0
    assert out["C2"]["period"] == "202507"


def test_lifecycle_stage(spark):
    rows = [
        ("A", 3, 1, 0.0),
        ("B", 12, 1, 0.0),
        ("C", 12, 3, 0.0),
        ("D", 60, 2, -0.5),
        ("E", 60, 5, 0.1),
        ("F", 60, 2, 0.1),
    ]
    df = spark.createDataFrame(rows, "cust_id string, tenure_months int, product_cnt int, bal_trend_3m double")
    got = {r["cust_id"]: r["lifecycle"] for r in c360.lifecycle_stage(df).take(10)}
    assert got == {"A": "ONBOARDING", "B": "EARLY_SINGLE", "C": "EARLY_MULTI", "D": "DECLINING",
                   "E": "DEEP", "F": "ESTABLISHED"}


def test_balance_reconcile(spark):
    df = spark.createDataFrame([("C1", 100.0, 100.0), ("C2", 100.0, 200.0), ("C3", None, 5.0)],
                               "cust_id string, dep_bal double, ledger_bal_me double")
    out = c360.balance_reconcile(df)
    assert out.count() == 1
    assert out.first()["cust_id"] == "C2"


def test_parquet_exists_dry_run(dry_run, capsys):
    assert c360.parquet_exists("/tables/SYNTH_MART/C360/x.parquet") is True
    assert "DRY_RUN: hdfs dfs -test -d" in capsys.readouterr().out


def test_run_summary():
    txt = c360.run_summary(["/p/1"], {"COMM": {"n": 3, "bal": 10.0, "digital_rate": 0.5}})
    assert "wrote /p/1" in txt
    assert "COMM" in txt


def test_args():
    a = c360._args(["2025-07-27", "--debug"])
    assert a.dates == ["2025-07-27"]
    assert a.debug and not a.only_missing


# ------------------------------------------------------------
# moved in from test_customer_360_validator.py
SCHEMA = "cust_id string, age_yrs int, product_cnt int, tenure_months int, digital_flag int, segment_cd string"


def _df(spark, rows):
    return spark.createDataFrame(rows, SCHEMA)


def test_clean_frame_passes(spark):
    df = _df(spark, [("C1", 40, 2, 24, 1, "CONS"), ("C2", 70, 5, 300, 0, "COMM")])
    v = C360Validator(df, "202507").check_keys().check_ranges().check_flags().check_segments()
    assert v.errors == []
    assert v.warnings == []
    assert v.report() is True


def test_duplicate_and_null_keys(spark):
    df = _df(spark, [("C1", 40, 2, 24, 1, "CONS"), ("C1", 40, 2, 24, 1, "CONS"), (None, 40, 2, 24, 1, "CONS")])
    v = C360Validator(df, "202507").check_keys()
    assert len(v.errors) == 2
    with pytest.raises(ValueError):
        v.report()


def test_ranges(spark):
    df = _df(spark, [("C1", 12, 41, -1, 1, "CONS")])
    v = C360Validator(df, "202507").check_ranges()
    assert any("age out of range" in w for w in v.warnings)
    assert any("negative tenure" in w for w in v.warnings)
    assert any("product_cnt above cap" in e for e in v.errors)


def test_flags_and_segments(spark):
    df = _df(spark, [("C1", 40, 2, 24, 2, "XYZ")])
    v = C360Validator(df, "202507").check_flags().check_segments()
    assert v.errors == ["digital_flag value 2"]
    assert v.warnings == ["unexpected segments: 1"]


def test_report_no_fail(spark, capsys):
    df = _df(spark, [("C1", 40, 2, 24, 7, "CONS")])
    v = C360Validator(df, "202507").check_flags()
    assert v.report(fail=False) is False
    assert "ERROR:" in capsys.readouterr().out


# ------------------------------------------------------------
def test_ratio_features(spark):
    df = spark.createDataFrame(
        [("C1", 1200.0, 6000.0, 3, 1000.0, 5000.0, 20, 4), ("C2", 0.0, 0.0, 0, 0.0, 0.0, 0, 0)],
        "cust_id string, total_rev_12m double, total_bal double, product_cnt int, credit_bal double, "
        "dep_bal double, total_sessions int, login_days int")
    out = {r["cust_id"]: r for r in c360.ratio_features(df).take(5)}
    assert out["C1"]["rev_per_bal"] == pytest.approx(0.2)
    assert out["C1"]["bal_per_product"] == pytest.approx(2000.0)
    assert out["C1"]["credit_share"] == pytest.approx(1 / 6.0)
    assert out["C1"]["sessions_per_login_day"] == 5.0
    for c in ("rev_per_bal", "bal_per_product", "credit_share", "dep_share", "sessions_per_login_day"):
        assert out["C2"][c] is None


def test_mean_drift(spark):
    curr = spark.createDataFrame([(110.0, 5.0), (130.0, 5.0)], ["total_bal", "product_cnt"])
    prev = spark.createDataFrame([(100.0, 0.0), (100.0, 0.0)], ["total_bal", "product_cnt"])
    res = c360.mean_drift(curr, prev, ["total_bal", "product_cnt", "not_here"])
    # product_cnt mean was 0 last month -> skipped
    assert res == {"total_bal": 0.2}


def test_segment_slices(spark):
    df = spark.createDataFrame([("COMM", 100.0, 1), ("COMM", 50.0, 0), ("CONS", 10.0, 1)],
                               ["segment_cd", "total_bal", "digital_flag"])
    sl = c360.segment_slices(df)
    assert set(sl) == {"COMM", "CONS", "WLTH", "UNK"}
    assert sl["COMM"] == {"n": 2, "bal": 150.0, "digital_rate": 0.5}
    assert sl["WLTH"]["n"] == 0 and sl["WLTH"]["bal"] == 0.0


def test_null_report(spark):
    df = spark.createDataFrame([("C1", None), ("C2", 3)], "cust_id string, product_cnt int")
    assert c360.null_report(df, ["cust_id", "product_cnt", "missing_col"]) == {"cust_id": 0, "product_cnt": 1}


def test_schema_check_prints_missing(spark, capsys):
    df = spark.createDataFrame([("C1", "COMM")], ["cust_id", "segment_cd"])
    c360.schema_check(df)
    out = capsys.readouterr().out
    assert "missing total_bal" in out
    assert "missing cust_id" not in out


def test_dates_list():
    assert c360.dates == sorted(c360.dates)
    assert c360.AGE_MIN < c360.AGE_MAX
