"""Tests for store_analytics.common.impala_utils (impala-shell is never started)."""
from collections import OrderedDict

import pytest

from store_analytics.common import impala_utils, retry
from store_analytics.common.exceptions import ConfigError, ExternalCommandError
from store_analytics.common.hdfs_utils import CommandResult

CONFIG = {
    "impala": {
        "host": "impalad-lb-dev.cdh.synthmart.example",
        "port": 21000,
        "impala_shell_bin": "/usr/bin/impala-shell",
        "use_kerberos": True,
        "use_ssl": True,
        "ca_cert": "/etc/pki/tls/certs/synthmart-ca-bundle.pem",
        "request_pool": "root.synthmart.reporting",
        "retry_attempts": 3,
    }
}


@pytest.fixture
def shell(monkeypatch):
    """Replace run_external_command; scripted outcomes are CommandResults or exceptions."""
    state = {"calls": [], "script": []}

    def fake_run(cmd, timeout=None, check=True, env=None, error_cls=None):
        state["calls"].append(list(cmd))
        outcome = state["script"].pop(0) if state["script"] else CommandResult(0, "", "")
        if isinstance(outcome, Exception):
            raise outcome
        return outcome

    monkeypatch.setattr(impala_utils, "run_external_command", fake_run)
    monkeypatch.setattr(retry.time, "sleep", lambda seconds: None)
    return state


def _query_of(cmd):
    return cmd[cmd.index("-q") + 1]


def test_build_command_with_full_config():
    cmd = impala_utils.build_impala_shell_command(query="REFRESH synth_mart.daily_store_sales", config=CONFIG)
    assert cmd == [
        "/usr/bin/impala-shell", "-i", "impalad-lb-dev.cdh.synthmart.example:21000", "-k", "--ssl",
        "--ca_cert=/etc/pki/tls/certs/synthmart-ca-bundle.pem", "--query_option=REQUEST_POOL=root.synthmart.reporting",
        "--quiet", "-q", "REFRESH synth_mart.daily_store_sales",
    ]


def test_build_command_delimited_file_without_kerberos():
    config = {"impala": {"use_kerberos": False, "use_ssl": False}}
    cmd = impala_utils.build_impala_shell_command(query_file="/tmp/flash.sql", config=config, delimited=True)
    assert cmd[:3] == [impala_utils.DEFAULT_IMPALA_SHELL, "-i", "impalad-lb.cdh.synthmart.example:21000"]
    assert "-k" not in cmd and "--ssl" not in cmd
    assert cmd[-4:] == ["-B", "--print_header", "-f", "/tmp/flash.sql"]


@pytest.mark.parametrize("kwargs", [{}, {"query": "SELECT 1", "query_file": "x.sql"}])
def test_build_command_needs_exactly_one_source(kwargs):
    with pytest.raises(ValueError):
        impala_utils.build_impala_shell_command(**kwargs)


def test_run_query_dry_run(shell):
    assert impala_utils.run_impala_query("COMPUTE STATS synth_mart.daily_store_sales", dry_run=True) == ""
    assert shell["calls"] == []


def test_run_query_returns_stdout(shell):
    shell["script"] = [CommandResult(0, "store_id\tnet_amt\nS0101\t1234.50\n", "")]
    out = impala_utils.run_impala_query("SELECT store_id, net_amt FROM synth_mart.daily_store_sales", config=CONFIG,
                                        delimited=True)
    assert impala_utils.parse_delimited_output(out) == [OrderedDict([("store_id", "S0101"), ("net_amt", "1234.50")])]


def test_transient_errors_are_retried(shell):
    shell["script"] = [
        ExternalCommandError("impala-shell exited with code 1", stderr="Error communicating with impalad: TSocket"),
        CommandResult(0, "ok", ""),
    ]
    assert impala_utils.run_impala_query("REFRESH synth_mart.promo_effectiveness", config=CONFIG) == "ok"
    assert len(shell["calls"]) == 2


def test_non_transient_errors_fail_fast(shell):
    shell["script"] = [ExternalCommandError("impala-shell exited with code 1",
                                            stderr="AnalysisException: Could not resolve table reference")]
    with pytest.raises(ExternalCommandError):
        impala_utils.run_impala_query("REFRESH synth_mart.nope", config=CONFIG)
    assert len(shell["calls"]) == 1


def test_retries_exhausted(shell):
    shell["script"] = [ExternalCommandError("x", stderr="Could not connect to impalad-lb:21000")] * 3
    with pytest.raises(ExternalCommandError):
        impala_utils.run_impala_query("REFRESH synth_mart.daily_store_sales", config=CONFIG)
    assert len(shell["calls"]) == 3


def test_refresh_table_with_and_without_partition(shell):
    assert impala_utils.refresh_table("synth_mart.daily_store_sales") == "REFRESH synth_mart.daily_store_sales"
    stmt = impala_utils.refresh_table("synth_mart.customer_model_scores",
                                      OrderedDict([("score_dt", "2024-01-15"), ("model_family", "churn")]))
    assert stmt == "REFRESH synth_mart.customer_model_scores PARTITION (score_dt='2024-01-15', model_family='churn')"
    assert _query_of(shell["calls"][1]) == stmt


def test_refresh_table_rejects_bad_names(shell):
    with pytest.raises(ValueError):
        impala_utils.refresh_table("synth_mart.daily_store_sales; DROP TABLE x")
    assert shell["calls"] == []


def test_invalidate_metadata(shell):
    assert impala_utils.invalidate_metadata("synth_mart.exec_kpi_dashboard") == \
        "INVALIDATE METADATA synth_mart.exec_kpi_dashboard"
    with pytest.raises(ValueError):
        impala_utils.invalidate_metadata(None)
    with pytest.raises(ValueError):
        impala_utils.invalidate_metadata("")


def test_compute_stats_variants(shell):
    assert impala_utils.compute_stats("synth_core.dim_store") == "COMPUTE STATS synth_core.dim_store"
    assert impala_utils.compute_stats("synth_mart.daily_store_sales", incremental=True,
                                      partition_spec={"sale_dt": "2024-01-15"}) == \
        "COMPUTE INCREMENTAL STATS synth_mart.daily_store_sales PARTITION (sale_dt='2024-01-15')"
    assert impala_utils.compute_stats("synth_mart.daily_store_sales", incremental=True) == \
        "COMPUTE INCREMENTAL STATS synth_mart.daily_store_sales"
    with pytest.raises(ValueError):
        impala_utils.compute_stats("synth_mart.daily_store_sales", partition_spec={"sale_dt": "2024-01-15"})


def test_run_impala_file_with_variables(shell, tmp_path):
    sql_file = tmp_path / "impala_daily_flash_sales.sql"
    sql_file.write_text("SELECT * FROM synth_mart.daily_store_sales WHERE sale_dt = '${var:sale_dt}';")
    impala_utils.run_impala_file(str(sql_file), config=CONFIG, variables={"sale_dt": "2024-01-15", "region": "R01"})
    cmd = shell["calls"][0]
    assert cmd[-2:] == ["-f", str(sql_file)]
    assert cmd[-4:-2] == ["--var=region=R01", "--var=sale_dt=2024-01-15"]


def test_run_impala_file_missing_and_bad_variable(shell, tmp_path):
    with pytest.raises(ConfigError):
        impala_utils.run_impala_file(str(tmp_path / "missing.sql"))
    with pytest.raises(ValueError):
        impala_utils.run_impala_file(str(tmp_path / "missing.sql"), variables={"bad-name": "x"})
    assert impala_utils.run_impala_file(str(tmp_path / "missing.sql"), dry_run=True) == ""


def test_refresh_tables_batches_inline(shell):
    statements = impala_utils.refresh_tables(["synth_mart.daily_store_sales", "synth_mart.inventory_health",
                                              "synth_mart.daily_store_sales"])
    assert statements == ["REFRESH synth_mart.daily_store_sales", "REFRESH synth_mart.inventory_health"]
    assert _query_of(shell["calls"][0]) == "REFRESH synth_mart.daily_store_sales; REFRESH synth_mart.inventory_health"
    impala_utils.refresh_tables(["synth_core.dim_promotion"], invalidate=True)
    assert _query_of(shell["calls"][1]) == "INVALIDATE METADATA synth_core.dim_promotion"


def test_long_batches_go_through_a_script_file(shell, monkeypatch):
    monkeypatch.setattr(impala_utils, "MAX_INLINE_STATEMENTS", 2)
    seen = {}

    def fake_file(path, config=None, dry_run=False, variables=None):
        with open(path) as handle:
            seen["script"] = handle.read()
        seen["path"] = path
        return "done"

    monkeypatch.setattr(impala_utils, "run_impala_file", fake_file)
    tables = ["synth_mart.t%d" % i for i in range(3)]
    impala_utils.refresh_tables(tables)
    assert seen["script"] == "REFRESH synth_mart.t0;\nREFRESH synth_mart.t1;\nREFRESH synth_mart.t2;\n"
    import os
    assert not os.path.exists(seen["path"])
    assert impala_utils.run_impala_statements(["", "  "]) == ""


def test_load_table_list(tmp_path):
    listing = tmp_path / "refresh_tables.txt"
    listing.write_text(
        "# tables refreshed after the daily loads\n"
        "synth_mart.daily_store_sales\n"
        "synth_mart.exec_kpi_dashboard   invalidate   # recreated by the KPI job\n"
        "\n"
        "synth_mart.weekly_category_performance compute_incremental_stats\n"
    )
    assert impala_utils.load_table_list(str(listing)) == [
        ("synth_mart.daily_store_sales", "refresh"),
        ("synth_mart.exec_kpi_dashboard", "invalidate"),
        ("synth_mart.weekly_category_performance", "compute_incremental_stats"),
    ]
    listing.write_text("synth_mart.daily_store_sales vacuum\n")
    with pytest.raises(ConfigError):
        impala_utils.load_table_list(str(listing))


def test_parse_delimited_output():
    text = "kpi_name\tkpi_value\tstatus_rag\nnet_sales\t1250.5\tGREEN\nstockout_rate\tNULL\tAMBER\nbroken\n\n"
    rows = impala_utils.parse_delimited_output(text)
    assert len(rows) == 2
    assert rows[1] == OrderedDict([("kpi_name", "stockout_rate"), ("kpi_value", None), ("status_rag", "AMBER")])
    assert impala_utils.parse_delimited_output("") == []
    assert impala_utils.parse_delimited_output("a|b\n1|2", sep="|") == [OrderedDict([("a", "1"), ("b", "2")])]
