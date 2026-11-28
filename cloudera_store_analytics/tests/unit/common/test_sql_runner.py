"""Tests for store_analytics.common.sql_runner (rendering, splitting, skip rules, execution)."""
import datetime
import textwrap

import pytest

from store_analytics.common import sql_runner as sr
from store_analytics.common.exceptions import ConfigError, JobExecutionError


class FakeSpark(object):
    """Records statements; raises for statements containing FAIL_ME."""

    def __init__(self):
        self.statements = []

    def sql(self, statement):
        if "FAIL_ME" in statement:
            raise RuntimeError("org.apache.spark.sql.AnalysisException: Table or view not found: FAIL_ME\n  at ...")
        self.statements.append(statement)
        return "df:%d" % len(self.statements)


def _sql_file(root, relative, text):
    path = root / relative
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(textwrap.dedent(text))
    return path


# ---------------------------------------------------------------------------------------------
# rendering
# ---------------------------------------------------------------------------------------------
def test_render_namespaces(monkeypatch):
    monkeypatch.setenv("SA_TEST_SCHEMA", "synth_core")
    text = ("SELECT '${hivevar:run_date}', ${hiveconf:hive.exec.parallel}, ${limit}, "
            "'${env:SA_TEST_SCHEMA}', '${system:java.io.tmpdir}'")
    rendered = sr.render_sql("SET hive.exec.parallel=true;\n" + text, {"run_date": datetime.date(2024, 1, 15),
                                                                      "limit": 10})
    assert "'2024-01-15', true, 10, 'synth_core'" in rendered
    assert "${" not in rendered


def test_render_reports_all_unresolved_names():
    with pytest.raises(ConfigError) as excinfo:
        sr.render_sql("SELECT ${hivevar:a}, '${b}', ${hiveconf:c}", {})
    message = str(excinfo.value)
    assert "hivevar:a" in message and "b" in message and "hiveconf:c" in message


def test_render_leaves_unresolved_variables_in_comments():
    text = "-- usage: beeline --hivevar run_date=${hivevar:run_date} --hivevar extra=${hivevar:extra}\n" \
           "/* ${hivevar:also_doc} */ SELECT '${hivevar:run_date}'"
    rendered = sr.render_sql(text, {"run_date": "2024-01-15"})
    assert "run_date=2024-01-15" in rendered
    assert "${hivevar:extra}" in rendered and "${hivevar:also_doc}" in rendered
    assert rendered.endswith("SELECT '2024-01-15'")


def test_render_file_defaults_and_param_precedence():
    text = "SET hivevar:min_lift=1.2;\nSET hivevar:top_n=${hivevar:default_top};\nSET hivevar:default_top=10;\n" \
           "SELECT ${hivevar:min_lift}, ${hivevar:top_n}"
    assert sr.render_sql(text, {}).endswith("SELECT 1.2, 10")
    assert sr.render_sql(text, {"min_lift": 2.5, "hivevar:top_n": 3}).endswith("SELECT 2.5, 3")


def test_render_detects_cycles_and_stringifies_values():
    with pytest.raises(ConfigError):
        sr.render_sql("SET hivevar:a=${hivevar:b};\nSET hivevar:b=${hivevar:a};\nSELECT ${hivevar:a}", {})
    rendered = sr.render_sql("SELECT ${flag}, '${regions}', '${ts}'", {
        "flag": True, "regions": ["R01", "R02"], "ts": datetime.datetime(2024, 1, 15, 2, 0, 0)})
    assert rendered == "SELECT true, 'R01,R02', '2024-01-15 02:00:00'"


# ---------------------------------------------------------------------------------------------
# splitting / classification
# ---------------------------------------------------------------------------------------------
def test_split_statements_is_quote_and_comment_aware():
    text = textwrap.dedent("""
        -- header; with a semicolon
        SET hive.exec.dynamic.partition.mode=nonstrict;
        /* block ; comment */
        SELECT 'a;b' AS x, "c;d" AS y, `odd;col` FROM t WHERE note = 'it\\'s; fine';
        SELECT /*+ BROADCAST(d) */ d.k FROM d   -- trailing comment
        ;
        -- only a comment ;
        ;
        SELECT 'doubled '' quote; still string' FROM t
    """)
    statements = sr.split_statements(text)
    assert len(statements) == 4
    assert statements[0] == "SET hive.exec.dynamic.partition.mode=nonstrict"
    assert "'a;b'" in statements[1] and "`odd;col`" in statements[1] and "'it\\'s; fine'" in statements[1]
    assert statements[2] == "SELECT /*+ BROADCAST(d) */ d.k FROM d"
    assert statements[3].endswith("still string' FROM t")
    assert sr.split_statements("") == [] and sr.split_statements("-- nothing\n;") == []


def test_strip_comments_keeps_hints():
    assert sr.strip_comments("SELECT /*+ MAPJOIN(s) */ 1 /* x */ -- y\n").strip() == "SELECT /*+ MAPJOIN(s) */ 1"


@pytest.mark.parametrize("statement, kind", [
    ("SET a=b", "set"), ("USE synth_core", "use"), ("SELECT 1", "query"), ("(SELECT 1)", "query"),
    ("WITH x AS (SELECT 1) SELECT * FROM x", "query"),
    ("WITH x AS (SELECT 1) INSERT OVERWRITE TABLE t SELECT * FROM x", "insert"),
    ("FROM src INSERT OVERWRITE TABLE a SELECT *", "insert"), ("INSERT INTO t VALUES (1)", "insert"),
    ("CREATE TABLE IF NOT EXISTS t (a INT)", "ddl"), ("CREATE TEMPORARY FUNCTION f AS 'x.Y'", "resource"),
    ("ADD JAR hdfs://ns/x.jar", "resource"), ("DELETE FROM t WHERE 1=1", "dml"), ("SHOW TABLES", "query"),
    ("MSCK REPAIR TABLE t", "ddl"), ("GRANT SELECT ON t TO ROLE r", "other"),
    ("SELECT 'INSERT INTO x' AS s", "query"),
])
def test_statement_kind(statement, kind):
    assert sr.statement_kind(statement) == kind


@pytest.mark.parametrize("statement, rule, with_flag", [
    ("ADD JAR ${x}.jar", "add_resource", True),
    ("add file hdfs://ns/apps/normalize_return_reason.py", "add_resource", True),
    ("CREATE TEMPORARY FUNCTION sa_week AS 'com.synthmart.hive.udf.FiscalWeek'", "temporary_function", True),
    ("MSCK REPAIR TABLE synth_raw.pos_transactions_raw", "msck", False),
    ("COMPUTE INCREMENTAL STATS synth_mart.daily_store_sales", "impala_compute_stats", False),
    ("COMPUTE STATS synth_mart.daily_store_sales", "impala_compute_stats", False),
    ("INVALIDATE METADATA synth_mart.customer_360", "impala_invalidate", False),
    ("REFRESH synth_mart.daily_store_sales", "impala_refresh", False),
    ("ALTER TABLE synth_mart.daily_store_sales SET CACHED IN 'mart_pool'", "impala_cache", False),
    ("ALTER TABLE synth_core.fact_returns PARTITION (return_dt='2024-01-15') CONCATENATE", "hive_concatenate", False),
    ("SET hivevar:run_date=2024-01-15", "hivevar_definition", False),
    ("!connect jdbc:hive2://x", "cli_command", False),
])
def test_skip_rules(statement, rule, with_flag):
    runner = sr.SqlRunner(FakeSpark(), {"spark": {"skip_add_jar": True}}, sql_root=".")
    assert runner.skip_reason(statement).name == rule
    if with_flag:
        assert sr.SqlRunner(FakeSpark(), {"spark": {"skip_add_jar": False}}, sql_root=".").skip_reason(statement) is None


def test_refresh_table_and_plain_statements_are_not_skipped():
    runner = sr.SqlRunner(FakeSpark(), None, sql_root=".")
    for statement in ("REFRESH TABLE synth_mart.daily_store_sales", "SELECT 1", "SET a=b",
                      "ALTER TABLE t ADD IF NOT EXISTS PARTITION (d='x')"):
        assert runner.skip_reason(statement) is None


# ---------------------------------------------------------------------------------------------
# files
# ---------------------------------------------------------------------------------------------
def test_load_sql_file_guards_root(tmp_path, monkeypatch):
    _sql_file(tmp_path, "marts/x.hql", "SELECT 1;")
    assert sr.load_sql_file("marts/x.hql", str(tmp_path)) == "SELECT 1;"
    assert sr.load_sql_file("sql/marts/x.hql", str(tmp_path)) == "SELECT 1;"
    with pytest.raises(ConfigError):
        sr.load_sql_file("../outside.hql", str(tmp_path))
    with pytest.raises(ConfigError):
        sr.load_sql_file("marts/missing.hql", str(tmp_path))
    monkeypatch.setenv("SA_SQL_ROOT", str(tmp_path))
    assert sr.default_sql_root() == str(tmp_path)


# ---------------------------------------------------------------------------------------------
# execution with a fake session
# ---------------------------------------------------------------------------------------------
@pytest.fixture
def sql_dir(tmp_path):
    _sql_file(tmp_path, "staging/load.hql", """
        -- staging load; params: ingest_dt
        SET hivevar:target=${hivevar:stage_db}.stg_demo;
        SET hive.exec.dynamic.partition.mode=nonstrict;
        ADD JAR ${hivevar:udf_jar};
        INSERT OVERWRITE TABLE ${hivevar:target} PARTITION (ingest_dt)
        SELECT a, '${hivevar:ingest_dt}' FROM ${hivevar:raw_db}.demo_raw;
        MSCK REPAIR TABLE ${hivevar:target};
        SELECT COUNT(*) FROM ${hivevar:target};
    """)
    _sql_file(tmp_path, "marts/kpi.hql", """
        SET hive.auto.convert.join=true;
        SELECT kpi, value FROM synth_mart.kpis WHERE report_dt = '${hivevar:report_dt}'
    """)
    _sql_file(tmp_path, "marts/two_queries.hql", "SELECT 1;\nSELECT 2;")
    _sql_file(tmp_path, "marts/with_insert.hql", "INSERT INTO t SELECT 1;\nSELECT 2;")
    _sql_file(tmp_path, "maintenance/purge.hql", "DELETE FROM synth_audit.sla_breach_log WHERE sla_dt < '2020-01-01';")
    _sql_file(tmp_path, "broken.hql", "SELECT 1;\nSELECT * FROM FAIL_ME;")
    return tmp_path


@pytest.fixture
def runner_config():
    return {"env": "dev", "hive": {"databases": {"raw": "synth_raw", "stage": "synth_stage"},
                                   "udf_jar": "hdfs://nameservice1/apps/synthmart/lib/u.jar"},
            "spark": {"skip_add_jar": True}}


def test_run_file_executes_in_order_and_skips(sql_dir, runner_config):
    spark = FakeSpark()
    runner = sr.SqlRunner(spark, runner_config, sql_root=str(sql_dir))
    result = runner.run_file("staging/load.hql", {"ingest_dt": "2024-01-15"})
    assert spark.statements[0] == "SET hive.exec.dynamic.partition.mode=nonstrict"
    assert spark.statements[1].startswith("INSERT OVERWRITE TABLE synth_stage.stg_demo PARTITION (ingest_dt)")
    assert "'2024-01-15' FROM synth_raw.demo_raw" in spark.statements[1]
    assert spark.statements[2] == "SELECT COUNT(*) FROM synth_stage.stg_demo"
    assert result == "df:3"
    actions = [(item.kind, item.action, item.detail) for item in runner.history]
    assert ("set", "skipped", "hivevar_definition") in actions
    assert ("resource", "skipped", "add_resource") in actions
    assert ("ddl", "skipped", "msck") in actions
    assert len(runner.executed_statements()) == 3
    assert runner.default_params()["env"] == "dev"


def test_dry_run_only_runs_read_only_statements(sql_dir, runner_config):
    spark = FakeSpark()
    runner = sr.SqlRunner(spark, runner_config, sql_root=str(sql_dir), dry_run=True)
    runner.run_file("staging/load.hql", {"ingest_dt": "2024-01-15"})
    assert [s.split()[0] for s in spark.statements] == ["SET", "SELECT"]
    assert runner.executed_statements("dry_run")[0].startswith("INSERT OVERWRITE")


def test_query_file(sql_dir, runner_config):
    spark = FakeSpark()
    runner = sr.SqlRunner(spark, runner_config, sql_root=str(sql_dir), dry_run=True)
    assert runner.query_file("marts/kpi.hql", {"report_dt": "2024-01-15"}) == "df:2"
    assert spark.statements[1].endswith("report_dt = '2024-01-15'")
    with pytest.raises(ConfigError):
        runner.query_file("marts/two_queries.hql")
    with pytest.raises(ConfigError):
        runner.query_file("marts/with_insert.hql")


def test_rendering_errors_name_the_file(sql_dir, runner_config):
    runner = sr.SqlRunner(FakeSpark(), runner_config, sql_root=str(sql_dir))
    with pytest.raises(ConfigError) as excinfo:
        runner.rendered("staging/load.hql", {})
    assert "staging/load.hql" in str(excinfo.value) and "ingest_dt" in str(excinfo.value)


def test_failures_and_hive_only_dml(sql_dir, runner_config):
    runner = sr.SqlRunner(FakeSpark(), runner_config, sql_root=str(sql_dir))
    with pytest.raises(JobExecutionError) as excinfo:
        runner.run_file("broken.hql")
    assert "statement 2/2 of broken.hql failed" in str(excinfo.value)
    assert isinstance(excinfo.value.__cause__, RuntimeError)
    assert runner.history[-1].action == "failed"
    with pytest.raises(JobExecutionError) as excinfo:
        runner.run_file("maintenance/purge.hql")
    assert "beeline" in str(excinfo.value)


def test_run_statements_with_and_without_params():
    spark = FakeSpark()
    runner = sr.SqlRunner(spark, None, sql_root=".")
    assert runner.run_statements(["SELECT 1; SELECT 2", "SELECT '${x}'"], params={"x": "y"}) == "df:3"
    assert spark.statements == ["SELECT 1", "SELECT 2", "SELECT 'y'"]
    runner.run_statements(["SELECT 3"])
    assert spark.statements[-1] == "SELECT 3"


# ---------------------------------------------------------------------------------------------
# execution on the local SparkSession
# ---------------------------------------------------------------------------------------------
@pytest.mark.spark
def test_run_file_and_query_file_on_local_spark(spark, tmp_path):
    _sql_file(tmp_path, "demo/build.hql", """
        CREATE DATABASE IF NOT EXISTS ${hivevar:db};
        DROP TABLE IF EXISTS ${hivevar:db}.daily_totals;
        CREATE TABLE ${hivevar:db}.daily_totals (store_id STRING, net_amt DOUBLE, sale_dt STRING)
            USING parquet PARTITIONED BY (sale_dt);
        INSERT INTO ${hivevar:db}.daily_totals
        SELECT store_id, SUM(amt), '${hivevar:sale_dt}'
        FROM VALUES ('S0101', 10.5), ('S0101', 4.5), ('S0102', 7.0) AS t(store_id, amt)  -- inline sample
        GROUP BY store_id;
        SELECT COUNT(*) AS n FROM ${hivevar:db}.daily_totals
    """)
    _sql_file(tmp_path, "demo/report.hql", """
        SET spark.sql.shuffle.partitions=2;
        SELECT store_id, net_amt FROM ${hivevar:db}.daily_totals WHERE sale_dt = '${hivevar:sale_dt}' ORDER BY store_id
    """)
    runner = sr.SqlRunner(spark, {"spark": {"skip_add_jar": True}}, sql_root=str(tmp_path))
    params = {"db": "sa_sqlrunner_test", "sale_dt": "2024-01-15"}
    try:
        count = runner.run_file("demo/build.hql", params)
        assert count.collect()[0]["n"] == 2
        rows = runner.query_file("demo/report.hql", params).collect()
        assert [(r.store_id, r.net_amt) for r in rows] == [("S0101", 15.0), ("S0102", 7.0)]
    finally:
        spark.sql("DROP DATABASE IF EXISTS sa_sqlrunner_test CASCADE")
