import pytest

from synthmart.reporting import impala_report_queries as q


@pytest.mark.parametrize("name", sorted(q.QUERIES))
def test_queries_render_with_catalog_tables(name):
    sql = q.query_text(name)
    assert "{" not in sql.replace("${var:", "")
    assert "synth_mart." in sql
    assert sql.upper().startswith("SELECT")


def test_impala_variables_survive_formatting():
    assert "'${var:run_date}'" in q.query_text("watchlist_by_segment")


def test_stats_script():
    script = q.stats_script()
    assert script.count("COMPUTE STATS") == len(q.STATS_TABLES)
    assert script.endswith(";")


def test_extract_cmd_dry_run():
    out = q.run_extract("merchant_leaders", "/tmp/out.csv", {"month_key": "2024-03"})
    assert out.startswith("impala-shell")
    assert "-B -o /tmp/out.csv" in out
    assert "--var=month_key=2024-03" in out
