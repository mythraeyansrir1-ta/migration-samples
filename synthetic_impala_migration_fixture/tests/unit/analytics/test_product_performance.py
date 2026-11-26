import pytest

pytest.importorskip("pyspark")

from synthmart.analytics import product_performance as job  # noqa: E402
from synthmart.common import table_names as tn  # noqa: E402


def test_sql_file_reference():
    assert job.SQL_FILE == "sql/marts/mart_agg_monthly_product_perf_impala.sql"
    assert job.INPUTS == [tn.MART_AGG_MONTHLY_PRODUCT_PERF]


def test_sql_variables_for_month(run_date):
    v = job.sql_variables(run_date)
    assert v["month_key"] == "2024-03"
    assert v["month_start"] == "2024-03-01"
    assert v["month_end"] == "2024-03-31"


def test_build_command_uses_query_file_and_vars(run_date):
    cmd = job.build_command(run_date, sql_root="/opt/synthmart")
    assert cmd[0] == "impala-shell"
    assert "/opt/synthmart/sql/marts/mart_agg_monthly_product_perf_impala.sql" in cmd
    assert "--var=month_key=2024-03" in cmd


def test_validation_failures():
    rows = [{"product_sk": 1, "active_accounts": 5, "total_balance": 1, "revenue_estimate": 2},
            {"product_sk": 2, "active_accounts": -1, "total_balance": 1, "revenue_estimate": -3}]
    problems = job.validation_failures(rows)
    assert len(problems) == 2
    assert all("product_sk=2" in p for p in problems)


def test_dry_run_does_not_touch_spark(run_date):
    assert job.run(None, run_date, dry_run=True) is None
