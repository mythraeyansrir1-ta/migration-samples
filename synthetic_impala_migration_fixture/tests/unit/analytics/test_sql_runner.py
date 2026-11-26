import pytest

pytest.importorskip("pyspark")

from synthmart.analytics import sql_runner  # noqa: E402


@pytest.mark.parametrize("path,engine", [
    ("marts/mart_agg_monthly_product_perf_impala.sql", "impala"),
    ("marts/mart_application_funnel.hql", "hive"),
    ("ddl/00_create_databases.hql", "hive"),
])
def test_engine_for(path, engine):
    assert sql_runner.engine_for(path) == engine


def test_engine_for_rejects_non_sql():
    with pytest.raises(ValueError):
        sql_runner.engine_for("README.md")


def test_default_variables(run_date):
    v = sql_runner.default_variables(run_date, retention_days=31)
    assert v["month_key"] == "2024-03"
    assert v["retention_cutoff"] == "2024-02-29"


def test_impala_execute_is_dry_run_command(run_date):
    cmd = sql_runner.execute("marts/q_example_impala.sql", run_date, dry_run=True)
    assert cmd.startswith("impala-shell")
    assert "--var=run_date=2024-03-31" in cmd
    assert cmd.endswith("sql/marts/q_example_impala.sql")
