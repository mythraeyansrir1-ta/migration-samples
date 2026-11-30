import pytest

pytest.importorskip("pyspark")

from synthmart.iq_pipelines import run_deposit_trends as rdt


@pytest.fixture
def new_rows(spark):
    rows = [("C1", "DOWN", -500.0), ("C2", "UP", 100.0), ("C3", "FLAT", 0.0), ("C4", "DOWN", -10.0)]
    return spark.createDataFrame(rows, ["cust_id", "trend_flag", "bal_change_90d"])


@pytest.fixture
def old_rows(spark):
    # what IQ already has
    rows = [("C1", "DOWN", -500.4), ("C2", "FLAT", 100.0), ("C3", "FLAT", 5.0)]
    return spark.createDataFrame(rows, ["cust_id", "trend_flag", "bal_change_90d"])


def test_delta_only(new_rows, old_rows):
    out = rdt.delta_only(new_rows, old_rows)
    # C1 unchanged (same flag, < 1.0 apart) -> dropped; C2 flag changed; C3 moved 5; C4 is new
    assert sorted(r["cust_id"] for r in out.take(10)) == ["C2", "C3", "C4"]


def test_delta_only_keeps_columns(new_rows, old_rows):
    assert rdt.delta_only(new_rows, old_rows).columns == new_rows.columns


def test_delta_only_empty_old(new_rows, old_rows):
    assert rdt.delta_only(new_rows, old_rows.limit(0)).count() == 4


# def test_row_count_guard(new_rows):
#     rdt.row_count_guard(new_rows, full=True)


def test_row_count_guard(new_rows, capsys):
    rdt.row_count_guard(new_rows, full=True)
    rdt.row_count_guard(new_rows.limit(0), full=False)
    assert "(delta)" in capsys.readouterr().out
    with pytest.raises(AssertionError, match="empty"):
        rdt.row_count_guard(new_rows.limit(0), full=True)


def test_trend_mix_prints(new_rows, capsys):
    rdt.trend_mix(new_rows)
    out = capsys.readouterr().out
    assert "DOWN" in out and "avg_90d" in out
