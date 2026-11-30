import pytest

pytest.importorskip("pyspark")

import pyspark.sql.functions as F

from synthmart.data_engineering import daily_balances as db


@pytest.fixture(scope="module")
def stage_bal(spark):
    rows = [
        ("A1", "C1", "DDA", "2025-07-01", 100.0, 90.0),
        ("A1", "C1", "DDA", "2025-07-02", 200.0, 190.0),
        ("A1", "C1", "DDA", "2025-07-03", 300.0, 290.0),
        ("A2", "C2", "SAV", "2025-07-01", 50.0, 50.0),
        ("A2", "C2", "SAV", "2025-07-03", -5.0, -5.0),
        ("A1", "C1", "DDA", "2025-06-30", 10.0, 10.0),
    ]
    df = spark.createDataFrame(rows, ["acct_id", "cust_id", "product_family", "business_date", "ledger_bal", "avail_bal"])
    df = df.cache()
    yield df
    df.unpersist()


def test_month_start():
    assert db.month_start("2025-07-27") == "2025-07-01"
    assert db.month_start("2024-12-31") == "2024-12-01"


def test_mtd_average_resets_each_month(stage_bal):
    out = db.add_mtd_average(stage_bal)
    r = out.where("acct_id = 'A1' AND business_date = '2025-07-03'").first()
    # (100 + 200 + 300) / 3, June row not included
    assert float(r["avg_bal_mtd"]) == 200.0
    assert r["day_of_month_cnt"] == 3
    june = out.where("acct_id = 'A1' AND business_date = '2025-06-30'").first()
    assert june["day_of_month_cnt"] == 1


def test_mtd_window_check_clean(stage_bal):
    out = db.add_mtd_average(stage_bal)
    assert db.mtd_window_check(out, "2025-07-03") == 0


def test_flag_jumps(stage_bal):
    # first row of an account has no prev_bal; greatest() skips the null and compares with 1,
    # so A2's opening 50.0 is flagged while A1's opening 10.0 (exactly 10x) is not
    assert db.flag_jumps(stage_bal) == 1
    jumpy = stage_bal.withColumn(
        "ledger_bal", F.when(F.col("business_date") == "2025-07-03", F.lit(99999.0)).otherwise(F.col("ledger_bal")))
    assert db.flag_jumps(jumpy) == 3


def test_negative_non_dda(stage_bal):
    assert db.negative_balance_accounts(stage_bal, "2025-07-03") == 1
    assert db.negative_balance_accounts(stage_bal, "2025-07-01") == 0


def test_carry_forward_fills_gap(spark, stage_bal):
    july = stage_bal.where("business_date >= '2025-07-01'")
    filled = db.carry_forward(spark, july, ["2025-07-01", "2025-07-02", "2025-07-03"])
    a2 = filled.where("acct_id = 'A2' AND business_date = '2025-07-02'").first()
    assert a2 is not None
    assert a2["ledger_bal"] == 50.0
    assert filled.count() == 6


def test_parse_args_defaults():
    a = db.parse_args([])
    assert a.start is None and a.end is None
    assert a.skip_compare is False
    assert db.parse_args(["--skip-compare", "--start", "2025-07-01"]).skip_compare is True


def test_constants():
    assert db.CARRY_FORWARD_DAYS >= 3
    assert db.TARGET.endswith(".core_daily_balances")


def test_product_family_summary(stage_bal, capsys):
    out = db.add_mtd_average(stage_bal)
    rows = db.product_family_summary(out, "2025-07-03")
    fams = [r["product_family"] for r in rows]
    assert fams == ["DDA", "SAV"]
    printed = capsys.readouterr().out
    # both families are far below the ops floors in a 2 account sample
    assert printed.count("below floor") == 2


def test_mtd_window_check_flags_extra_days(spark):
    # 3 rows for an account on the 2nd of the month is impossible -> flagged
    rows = [("A9", "2025-07-02", 3)]
    df = spark.createDataFrame(rows, ["acct_id", "business_date", "day_of_month_cnt"])
    assert db.mtd_window_check(df, "2025-07-02") == 1


def test_jump_threshold_constant():
    assert db.JUMP_THRESHOLD == 10.0
    assert db.SHUFFLE_PARTITIONS.isdigit()
