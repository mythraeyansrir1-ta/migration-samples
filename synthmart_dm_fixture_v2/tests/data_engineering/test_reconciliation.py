from decimal import Decimal

import pytest

pytest.importorskip("pyspark")

from synthmart.data_engineering import reconciliation as rc


@pytest.fixture
def gl(spark):
    schema = "gl_acct_cd string, branch_id string, gl_balance decimal(20,2)"
    src = spark.createDataFrame(
        [("1000", "B1", Decimal("100.00")), ("1000", "B2", Decimal("250.50")), ("2000", "B1", Decimal("-50.00"))],
        schema)
    return src


def test_compare_match(gl):
    row = rc.compare(gl, gl, "gl_daily", "2025-07-25")
    assert row[0] == "gl_daily"
    assert row[2] == row[3] == 3
    assert row[4] == Decimal("300.50")
    assert row[6] == 1


def test_compare_small_diff_within_tolerance(spark, gl):
    tgt = gl.withColumn("gl_balance", (gl["gl_balance"] + Decimal("0.25")).cast("decimal(20,2)"))
    row = rc.compare(gl, tgt.limit(3), "gl_daily", "2025-07-25")
    # 3 x 0.25 = 0.75 <= 1.00
    assert row[6] == 1


def test_compare_count_mismatch(gl):
    row = rc.compare(gl, gl.limit(2), "gl_daily", "2025-07-25")
    assert row[6] == 0
    assert row[3] == 2


def test_compare_empty_target(spark, gl):
    row = rc.compare(gl, gl.limit(0), "gl_daily", "2025-07-25")
    assert row[5] == Decimal("0")
    assert row[6] == 0


def test_tolerance_constant():
    assert rc.SUM_TOLERANCE == Decimal("1.00")
    assert rc.ORACLE_LEDGER_TABLE.startswith("LEDGER.")


def test_count_tables_are_qualified():
    for tbl, part in rc.COUNT_TABLES:
        assert tbl.split(".")[0].startswith("SYNTH_")
        assert part
