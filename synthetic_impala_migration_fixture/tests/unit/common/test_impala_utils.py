import pytest

from synthmart.common import impala_utils as iu
from synthmart.common import table_names as tn


def test_metadata_statements():
    assert iu.refresh_statement(tn.MART_CUSTOMER_360) == "REFRESH synth_mart.customer_360"
    assert iu.refresh_statement(tn.MART_AGG_DAILY_TXN_SUMMARY, {"txn_date": "2024-03-31"}) == \
        "REFRESH synth_mart.agg_daily_txn_summary PARTITION (txn_date='2024-03-31')"
    assert iu.invalidate_metadata_statement() == "INVALIDATE METADATA"
    assert iu.invalidate_metadata_statement(tn.MART_CUSTOMER_360) == "INVALIDATE METADATA synth_mart.customer_360"


def test_compute_stats_variants():
    assert iu.compute_stats_statement(tn.MART_CUSTOMER_360) == "COMPUTE STATS synth_mart.customer_360"
    stmt = iu.compute_stats_statement(tn.MART_MERCHANT_RANKINGS, incremental=True, spec={"month_key": "2024-03"})
    assert stmt == "COMPUTE INCREMENTAL STATS synth_mart.merchant_rankings PARTITION (month_key='2024-03')"


def test_shell_command_shape():
    cmd = iu.impala_shell_cmd(query_file="sql/maintenance/refresh_marts_impala.sql",
                              variables={"run_date": "2024-03-31", "db": "synth_mart"},
                              output_file="/tmp/out.csv", delimiter=",")
    assert cmd[:3] == ["impala-shell", "-i", iu.DEFAULT_IMPALA_HOST]
    assert "-k" in cmd and "--ssl" in cmd
    assert cmd.index("--var=db=synth_mart") < cmd.index("--var=run_date=2024-03-31")
    assert cmd[-4:] == ["-B", "-o", "/tmp/out.csv", "--output_delimiter=,"]
    assert iu.DEFAULT_IMPALA_HOST.split(":")[0].endswith(".invalid")


def test_shell_command_requires_exactly_one_source():
    with pytest.raises(ValueError):
        iu.impala_shell_cmd()
    with pytest.raises(ValueError):
        iu.impala_shell_cmd(query="SELECT 1", query_file="x.sql")


def test_dry_run_never_executes():
    out = iu.refresh_tables([tn.MART_CUSTOMER_360, tn.MART_COLLECTIONS_WATCHLIST])
    assert isinstance(out, str)
    assert "REFRESH synth_mart.customer_360;" in out
    assert out.startswith("impala-shell")
