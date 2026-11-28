"""Tests for store_analytics.common.hive_utils."""
import datetime
from collections import OrderedDict

import pytest

from store_analytics.common import hive_utils
from store_analytics.common.exceptions import ConfigError
from store_analytics.common.hdfs_utils import CommandResult

CONFIG = {
    "hive": {
        "beeline_bin": "/usr/bin/beeline",
        "hive_bin": "/usr/bin/hive",
        "jdbc_url": "jdbc:hive2://hs2-lb-dev.cdh.synthmart.example:10000/default;principal=hive/_HOST@SYNTHMART.EXAMPLE",
        "dynamic_partition_mode": "nonstrict",
        "max_dynamic_partitions": 7000,
    },
    "spark": {"yarn_queue": "root.synthmart.heavy", "partition_overwrite_mode": "dynamic"},
}


class RecordingSpark(object):
    """Captures spark.sql statements; ``responses`` maps a statement prefix to rows or an exception."""

    def __init__(self, responses=None):
        self.statements = []
        self.responses = responses or {}
        self.conf = _Conf()

    def sql(self, statement):
        self.statements.append(statement)
        for prefix, response in self.responses.items():
            if statement.startswith(prefix):
                if isinstance(response, Exception):
                    raise response
                return _Rows(response)
        return _Rows([])


class _Rows(object):
    def __init__(self, rows):
        self._rows = rows

    def collect(self):
        return list(self._rows)


class _Conf(object):
    def __init__(self, reject=()):
        self.values = OrderedDict()
        self.reject = set(reject)

    def set(self, key, value):
        if key in self.reject:
            raise ValueError("Cannot modify the value of a static config: %s" % key)
        self.values[key] = value


@pytest.fixture
def commands(monkeypatch):
    calls = []

    def fake_run(cmd, timeout=None, check=True, env=None, error_cls=None):
        calls.append({"cmd": list(cmd), "timeout": timeout, "check": check})
        return CommandResult(0, "t.status\tt.cnt\nOK\t3\n", "")

    monkeypatch.setattr(hive_utils, "run_external_command", fake_run)
    return calls


# ---------------------------------------------------------------------------------------
# identifiers and partition specs
# ---------------------------------------------------------------------------------------
@pytest.mark.parametrize("name", ["synth_core.dim_store", "dim_store", "SYNTH_MART.Daily_Store_Sales"])
def test_validate_table_name_accepts(name):
    assert hive_utils.validate_table_name(name) == name


@pytest.mark.parametrize("name", ["", None, "a.b.c", "synth_core.dim store", "x; DROP TABLE y", "db.`t`"])
def test_validate_table_name_rejects(name):
    with pytest.raises(ValueError):
        hive_utils.validate_table_name(name)


def test_split_table_name():
    assert hive_utils.split_table_name("synth_core.dim_store") == ("synth_core", "dim_store")
    assert hive_utils.split_table_name("dim_store", default_db="synth_core") == ("synth_core", "dim_store")


def test_partition_spec_to_sql_variants():
    assert hive_utils.partition_spec_to_sql({"ingest_dt": "2024-01-15"}) == "ingest_dt='2024-01-15'"
    spec = OrderedDict([("ingest_dt", datetime.date(2024, 1, 15)), ("ingest_hour", "03")])
    assert hive_utils.partition_spec_to_sql(spec) == "ingest_dt='2024-01-15', ingest_hour='03'"
    assert hive_utils.partition_spec_to_sql([("score_dt", "2024-01-15"), ("model_family", "churn")]) == \
        "score_dt='2024-01-15', model_family='churn'"
    assert hive_utils.partition_spec_to_sql("ingest_dt=2024-01-15/ingest_hour=03") == \
        "ingest_dt='2024-01-15', ingest_hour='03'"
    assert hive_utils.partition_spec_to_sql({"label": "it's"}) == "label='it\\'s'"


@pytest.mark.parametrize("spec", [None, {}, {"bad col": "x"}, {"ingest_dt": None}, ""])
def test_partition_spec_to_sql_rejects(spec):
    with pytest.raises(ValueError):
        hive_utils.partition_spec_to_sql(spec)


# ---------------------------------------------------------------------------------------
# beeline / hive CLI
# ---------------------------------------------------------------------------------------
def test_build_beeline_command_for_file():
    cmd = hive_utils.build_beeline_command(
        sql_file="/opt/synthmart/store_analytics/sql/marts/mart_daily_store_sales.hql",
        hivevars={"sale_dt": datetime.date(2024, 1, 15), "env": "dev", "history_mode": True},
        config=CONFIG,
    )
    assert cmd[:3] == ["/usr/bin/beeline", "-u", CONFIG["hive"]["jdbc_url"]]
    assert "--outputformat=tsv2" in cmd
    assert cmd[cmd.index("--hiveconf") + 1] == "mapreduce.job.queuename=root.synthmart.heavy"
    hivevars = [cmd[i + 1] for i, part in enumerate(cmd) if part == "--hivevar"]
    assert hivevars == ["env=dev", "history_mode=true", "sale_dt=2024-01-15"]
    assert cmd[-2:] == ["-f", "/opt/synthmart/store_analytics/sql/marts/mart_daily_store_sales.hql"]


def test_build_beeline_command_for_query_with_defaults():
    cmd = hive_utils.build_beeline_command(query="SELECT 1")
    assert cmd[0] == hive_utils.DEFAULT_BEELINE_BIN
    assert cmd[2] == hive_utils.DEFAULT_JDBC_URL
    assert "mapreduce.job.queuename=root.synthmart.etl" in cmd
    assert cmd[-2:] == ["-e", "SELECT 1"]


@pytest.mark.parametrize("kwargs", [{}, {"sql_file": "a.hql", "query": "SELECT 1"}])
def test_build_beeline_command_needs_exactly_one_source(kwargs):
    with pytest.raises(ValueError):
        hive_utils.build_beeline_command(**kwargs)


def test_hivevar_args_validation():
    with pytest.raises(ValueError):
        hive_utils.hivevar_args({"bad name": "x"})
    with pytest.raises(ValueError):
        hive_utils.hivevar_args({"run_date": None})
    assert hive_utils.hivevar_args({"a.b": 1}, flag="--hiveconf") == ["--hiveconf", "a.b=1"]


def test_run_beeline_dry_run_does_not_execute(commands):
    assert hive_utils.run_beeline(query="INSERT INTO synth_audit.sla_breach_log VALUES (1)", dry_run=True) == ""
    assert commands == []


def test_run_beeline_executes_file(commands, tmp_path):
    sql_file = tmp_path / "stg_returns_load.hql"
    sql_file.write_text("SELECT 1;")
    out = hive_utils.run_beeline(sql_file=str(sql_file), hivevars={"return_dt": "2024-01-15"}, config=CONFIG)
    assert out.startswith("t.status")
    assert commands[0]["cmd"][-2:] == ["-f", str(sql_file)]
    assert commands[0]["check"] is True
    assert commands[0]["timeout"] == hive_utils.DEFAULT_BEELINE_TIMEOUT_SECONDS


def test_run_beeline_missing_file(commands, tmp_path):
    with pytest.raises(ConfigError):
        hive_utils.run_beeline(sql_file=str(tmp_path / "missing.hql"))
    assert commands == []


def test_beeline_query_parses_rows(commands):
    rows = hive_utils.beeline_query("SELECT status, COUNT(*) cnt FROM synth_audit.sla_breach_log GROUP BY status")
    assert rows == [OrderedDict([("status", "OK"), ("cnt", "3")])]


def test_parse_beeline_output_handles_null_and_short_rows():
    text = "b.breach_id\tb.ticket_ref\tb.delay_minutes\nBR1\tNULL\t45\nBR2\n\n"
    rows = hive_utils.parse_beeline_output(text)
    assert rows[0] == OrderedDict([("breach_id", "BR1"), ("ticket_ref", None), ("delay_minutes", "45")])
    assert rows[1]["ticket_ref"] is None
    assert hive_utils.parse_beeline_output("") == []


def test_run_hive_cli(commands, tmp_path, caplog):
    sql_file = tmp_path / "legacy.hql"
    sql_file.write_text("SELECT 1;")
    hive_utils.run_hive_cli(str(sql_file), hiveconf={"run_date": "2024-01-15"}, config=CONFIG)
    assert commands[0]["cmd"] == ["/usr/bin/hive", "-S", "-f", str(sql_file), "--hiveconf", "run_date=2024-01-15"]
    assert "deprecated" in caplog.text
    with pytest.raises(ConfigError):
        hive_utils.run_hive_cli(str(tmp_path / "nope.hql"))


# ---------------------------------------------------------------------------------------
# metastore operations
# ---------------------------------------------------------------------------------------
def test_add_partition_statement():
    spark = RecordingSpark()
    stmt = hive_utils.add_partition(spark, "synth_raw.pos_transactions_raw", {"ingest_dt": "2024-01-15"},
                                    location="/data/synthmart/raw/pos_transactions/ingest_dt=2024-01-15")
    assert stmt == ("ALTER TABLE synth_raw.pos_transactions_raw ADD IF NOT EXISTS PARTITION (ingest_dt='2024-01-15') "
                    "LOCATION '/data/synthmart/raw/pos_transactions/ingest_dt=2024-01-15'")
    assert spark.statements == [stmt]
    stmt = hive_utils.add_partition(spark, "synth_raw.clickstream_events_raw",
                                    OrderedDict([("ingest_dt", "2024-01-15"), ("ingest_hour", "03")]),
                                    if_not_exists=False)
    assert stmt == ("ALTER TABLE synth_raw.clickstream_events_raw ADD PARTITION "
                    "(ingest_dt='2024-01-15', ingest_hour='03')")


def test_msck_repair_falls_back_to_recover_partitions():
    spark = RecordingSpark({"MSCK": RuntimeError("Operation not allowed")})
    assert hive_utils.msck_repair(spark, "synth_raw.returns_raw") == "ALTER TABLE synth_raw.returns_raw RECOVER PARTITIONS"
    assert spark.statements == ["MSCK REPAIR TABLE synth_raw.returns_raw",
                                "ALTER TABLE synth_raw.returns_raw RECOVER PARTITIONS"]
    assert hive_utils.msck_repair(RecordingSpark(), "synth_raw.returns_raw") == "MSCK REPAIR TABLE synth_raw.returns_raw"


def test_list_table_partitions_parses_show_partitions():
    spark = RecordingSpark({"SHOW PARTITIONS": [("ingest_dt=2024-01-14/ingest_hour=23",),
                                                 ("ingest_dt=2024-01-15/ingest_hour=00",)]})
    parts = hive_utils.list_table_partitions(spark, "synth_raw.clickstream_events_raw")
    assert parts == [{"ingest_dt": "2024-01-14", "ingest_hour": "23"}, {"ingest_dt": "2024-01-15", "ingest_hour": "00"}]


def test_list_table_partitions_non_partitioned_and_missing():
    spark = RecordingSpark({"SHOW PARTITIONS": RuntimeError(
        "SHOW PARTITIONS is not allowed on a table that is not partitioned: synth_core.dim_store")})
    assert hive_utils.list_table_partitions(spark, "synth_core.dim_store") == []
    spark = RecordingSpark({"SHOW PARTITIONS": RuntimeError("Table or view not found: synth_core.nope")})
    with pytest.raises(RuntimeError):
        hive_utils.list_table_partitions(spark, "synth_core.nope")


def _partitions(values):
    return [("snapshot_dt=%s" % v,) for v in values]


def test_drop_partitions_older_than_dry_run_and_real():
    values = ["2023-01-01", "2023-06-30", "2023-07-01", "2024-01-15", "__HIVE_DEFAULT_PARTITION__"]
    spark = RecordingSpark({"SHOW PARTITIONS": _partitions(values)})
    dropped = hive_utils.drop_partitions_older_than(spark, "synth_core.fact_inventory_daily", "snapshot_dt",
                                                    datetime.date(2023, 7, 1), dry_run=True)
    assert dropped == ["2023-01-01", "2023-06-30"]
    assert not any(s.startswith("ALTER") for s in spark.statements)

    dropped = hive_utils.drop_partitions_older_than(spark, "synth_core.fact_inventory_daily", "snapshot_dt",
                                                    "2023-07-01")
    assert dropped == ["2023-01-01", "2023-06-30"]
    assert spark.statements[-1] == ("ALTER TABLE synth_core.fact_inventory_daily DROP IF EXISTS "
                                    "PARTITION (snapshot_dt='2023-01-01'), PARTITION (snapshot_dt='2023-06-30')")


def test_drop_partitions_batches_large_lists(monkeypatch):
    monkeypatch.setattr(hive_utils, "DROP_PARTITION_BATCH_SIZE", 2)
    spark = RecordingSpark({"SHOW PARTITIONS": _partitions(["2020-01-0%d" % d for d in range(1, 6)])})
    dropped = hive_utils.drop_partitions_older_than(spark, "synth_core.fact_inventory_daily", "snapshot_dt",
                                                    "2021-01-01")
    assert len(dropped) == 5
    assert len([s for s in spark.statements if s.startswith("ALTER")]) == 3


def test_drop_partitions_nothing_expired_and_bad_column():
    spark = RecordingSpark({"SHOW PARTITIONS": _partitions(["2024-01-15"])})
    assert hive_utils.drop_partitions_older_than(spark, "synth_core.fact_inventory_daily", "snapshot_dt",
                                                 "2023-01-01") == []
    with pytest.raises(ValueError):
        hive_utils.drop_partitions_older_than(spark, "synth_core.fact_inventory_daily", "sale_dt", "2023-01-01")


def test_set_dynamic_partition_conf_applies_config_and_skips_rejected():
    spark = RecordingSpark()
    spark.conf = _Conf(reject={"hive.exec.max.dynamic.partitions.pernode"})
    applied = hive_utils.set_dynamic_partition_conf(spark, CONFIG)
    assert applied["hive.exec.dynamic.partition"] == "true"
    assert applied["hive.exec.dynamic.partition.mode"] == "nonstrict"
    assert applied["hive.exec.max.dynamic.partitions"] == "7000"
    assert applied["spark.sql.sources.partitionOverwriteMode"] == "dynamic"
    assert "hive.exec.max.dynamic.partitions.pernode" not in applied


def test_set_dynamic_partition_conf_defaults_without_config():
    spark = RecordingSpark()
    applied = hive_utils.set_dynamic_partition_conf(spark)
    assert applied["hive.exec.max.dynamic.partitions"] == "5000"


def test_compute_hive_stats_best_effort():
    spark = RecordingSpark()
    assert hive_utils.compute_hive_stats(spark, "synth_mart.daily_store_sales", {"sale_dt": "2024-01-15"}) is True
    assert spark.statements[-1] == ("ANALYZE TABLE synth_mart.daily_store_sales PARTITION (sale_dt='2024-01-15') "
                                    "COMPUTE STATISTICS")
    failing = RecordingSpark({"ANALYZE": RuntimeError("not supported")})
    assert hive_utils.compute_hive_stats(failing, "synth_mart.daily_store_sales") is False


def test_describe_table_location():
    rows = [("col_name", "data_type", None), ("Location", "hdfs://nameservice1/data/synthmart/warehouse/core/dim_store", ""),
            ("Provider", "parquet", "")]
    spark = RecordingSpark({"DESCRIBE FORMATTED": rows})
    assert hive_utils.describe_table_location(spark, "synth_core.dim_store") == \
        "hdfs://nameservice1/data/synthmart/warehouse/core/dim_store"
    assert hive_utils.describe_table_location(RecordingSpark(), "synth_core.dim_store") is None


# ---------------------------------------------------------------------------------------
# against the local Spark session (in-memory catalog)
# ---------------------------------------------------------------------------------------
@pytest.fixture
def scratch_db(spark):
    spark.sql("CREATE DATABASE IF NOT EXISTS sa_hive_utils_test")
    yield "sa_hive_utils_test"
    spark.sql("DROP DATABASE IF EXISTS sa_hive_utils_test CASCADE")


@pytest.mark.spark
def test_table_exists_on_local_catalog(spark, scratch_db):
    spark.sql("CREATE TABLE %s.events (event_id STRING, ingest_dt STRING) USING parquet PARTITIONED BY (ingest_dt)"
              % scratch_db)
    assert hive_utils.table_exists(spark, "%s.events" % scratch_db) is True
    assert hive_utils.table_exists(spark, "%s.missing" % scratch_db) is False
    assert hive_utils.table_exists(spark, "no_such_db_xyz.events") is False


@pytest.mark.spark
def test_partition_lifecycle_on_local_catalog(spark, scratch_db):
    table = "%s.raw_events" % scratch_db
    spark.sql("CREATE TABLE %s (event_id STRING, ingest_dt STRING) USING parquet PARTITIONED BY (ingest_dt)" % table)
    for day in ("2024-01-13", "2024-01-14", "2024-01-15"):
        hive_utils.add_partition(spark, table, {"ingest_dt": day})
    parts = hive_utils.list_table_partitions(spark, table)
    assert [p["ingest_dt"] for p in parts] == ["2024-01-13", "2024-01-14", "2024-01-15"]
    dropped = hive_utils.drop_partitions_older_than(spark, table, "ingest_dt", "2024-01-15")
    assert dropped == ["2024-01-13", "2024-01-14"]
    assert [p["ingest_dt"] for p in hive_utils.list_table_partitions(spark, table)] == ["2024-01-15"]


@pytest.mark.spark
def test_set_dynamic_partition_conf_on_real_session(spark):
    previous = spark.conf.get("spark.sql.sources.partitionOverwriteMode")
    try:
        applied = hive_utils.set_dynamic_partition_conf(spark, CONFIG)
        assert spark.conf.get("hive.exec.dynamic.partition.mode") == "nonstrict"
        assert spark.conf.get("spark.sql.sources.partitionOverwriteMode").lower() == "dynamic"
        assert len(applied) == 5
    finally:
        spark.conf.set("spark.sql.sources.partitionOverwriteMode", previous)
