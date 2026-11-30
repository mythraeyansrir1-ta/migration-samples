import pytest
pytest.importorskip("pyspark")
from synthmart.Scripts import backfill_periods as bp
from synthmart.Scripts import copy_prod_data_down as cp


def test_validate_range_ok():
    assert bp.validate_range("202501", "202507") == 7


@pytest.mark.parametrize("start,end", [("2025-01", "202507"), ("202501", "20250"), ("abcdef", "202507")])
def test_validate_range_bad_format(start, end):
    with pytest.raises(SystemExit):
        bp.validate_range(start, end)


def test_validate_range_reversed():
    with pytest.raises(SystemExit, match="after end"):
        bp.validate_range("202507", "202501")


def test_validate_range_too_long():
    with pytest.raises(SystemExit, match="refusing"):
        bp.validate_range("202201", "202507")


def test_add_partition_dry_run(fake_spark, capsys):
    bp.add_partition(fake_spark, "mart_product_penetration", "202507", dry_run=True)
    assert fake_spark.statements == []
    out = capsys.readouterr().out
    assert "ADD IF NOT EXISTS PARTITION (period='202507')" in out
    assert bp.MART_DB + ".mart_product_penetration" in out


def test_add_partition_runs(fake_spark):
    bp.add_partition(fake_spark, "mart_credit_exposure", "202506", dry_run=False)
    assert len(fake_spark.statements) == 1


def test_jobs_are_callables():
    assert all(callable(fn) for fn in bp.JOBS.values())
    assert set(bp.JOBS) <= {"mart_product_penetration", "mart_revenue_attribution", "mart_credit_exposure"}


# ------------------------------------------------------------
# moved in from test_copy_prod_data_down.py
def test_export_path():
    p = cp.export_path(cp.COPY_TABLES["core_monthly_balances"], "202507")
    assert p.endswith("/synth_core.db/core_monthly_balances/period=202507")
    assert p.startswith(cp.PROD_EXPORT_ROOT)


def test_export_root_on_nameservice():
    assert "synthns" in cp.PROD_EXPORT_ROOT


def test_copy_tables_qualified():
    for short, qualified in cp.COPY_TABLES.items():
        assert qualified.split(".")[1] == short


def test_allowed_envs_exclude_prod():
    assert "prod" not in cp.ALLOWED_ENVS
    assert cp.MAX_PERIODS <= 12


def test_summary(capsys):
    cp.summary({"x.t": [("202507", "ok"), ("202506", "failed")]})
    assert "1/2 partitions copied" in capsys.readouterr().out
