import glob
import os
import re

import pytest

from minimart.common import settings, sql_io
from minimart.common import tables as tn


def test_partition_and_landing_paths():
    assert settings.landing_path("txn_events") == "/data/landing/txn_events"
    assert settings.landing_path("txn_events", "2024-06-30") == "/data/landing/txn_events/load_dt=2024-06-30"
    assert settings.partition_path("/x", load_dt="d", batch_no="b01") == "/x/load_dt=d/batch_no=b01"
    assert settings.hdfs_uri("/data/landing") == "hdfs://minins/data/landing"


def test_dates():
    assert settings.days_back("2024-06-30", 30) == "2024-05-31"
    assert settings.month_id("2024-06-30") == "2024-06"
    with pytest.raises(ValueError):
        settings.to_iso("30/06/2024")


def test_properties_and_secrets(repo_root, monkeypatch):
    props = settings.load_properties(os.path.join(repo_root, "config", "job.properties"))
    assert props["queueName"] == "root.analytics.batch"
    assert props["oozie.coord.application.path"].endswith("dags/coord_daily.xml")
    monkeypatch.delenv("MINI_OPS_DB_PASSWORD", raising=False)
    assert settings.get_secret("MINI_OPS_DB_PASSWORD") == "CHANGE_ME"


def test_catalog_shape():
    assert len(tn.ALL_TABLES) == 40
    assert {tn.schema_of(t) for t in tn.ALL_TABLES} == {
        "synth_raw", "synth_stage", "synth_core", "synth_features", "synth_mart", "synth_audit"}
    assert tn.columns(tn.STG_TXN_EVENTS)[-2:] == ["txn_dt", "batch_no"]
    assert tn.columns(tn.CORE_D_CUSTOMER, with_partitions=False)[0] == "cust_key"


def test_ddl_defines_every_table(repo_root):
    sql = ""
    for path in glob.glob(os.path.join(repo_root, "sql", "ddl", "*")) + \
            glob.glob(os.path.join(repo_root, "sql", "views", "*")):
        with open(path) as fh:
            sql += fh.read()
    defined = set(re.findall(r"CREATE (?:EXTERNAL )?(?:TABLE|VIEW) IF NOT EXISTS (\w+\.\w+)", sql))
    assert defined == set(tn.ALL_TABLES)


def test_sql_builders():
    assert sql_io.refresh_sql("synth_mart.m_risk_bands", {"snap_dt": "2024-06-30"}) == \
        "REFRESH synth_mart.m_risk_bands PARTITION (snap_dt='2024-06-30')"
    assert sql_io.compute_stats_sql("t", incremental=True) == "COMPUTE INCREMENTAL STATS t"
    assert "LOCATION '/p'" in sql_io.add_partition_sql("t", {"load_dt": "d"}, "/p")
    cmd = sql_io.impala_cmd(query_file="sql/marts/mart_monthly_impala.sql", variables={"month_id": "2024-06"})
    assert cmd[:2] == ["impala-shell", "-i"] and "--var=month_id=2024-06" in cmd and cmd[-1].endswith(".sql")
    bl = sql_io.beeline_cmd("x.hql", {"run_dt": "2024-06-30"})
    assert bl[0] == "beeline" and bl[-2:] == ["-f", "x.hql"] and "run_dt=2024-06-30" in bl


def test_run_cmd_is_dry_by_default():
    assert sql_io.run_cmd(["hdfs", "dfs", "-ls", "/data/landing"]) == "hdfs dfs -ls /data/landing"


def test_jdbc_props_use_placeholders(monkeypatch):
    monkeypatch.delenv("MINI_REPORTING_DB_PASSWORD", raising=False)
    props = sql_io.jdbc_props("reporting")
    assert props["password"] == "CHANGE_ME" and props["driver"].startswith("com.microsoft")


def test_job_args():
    args = sql_io.job_args(["--run-dt", "2024-06-30", "--dry-run"])
    assert args.run_dt == "2024-06-30" and args.dry_run


def test_spark_utils_pure_helpers():
    pytest.importorskip("pyspark")
    from minimart.common import spark_utils as su
    assert su.parse_delimited("a|b", "|", 3) == ("a", "b", None)
    assert su.parse_delimited("a|b|c|d", "|", 3) is None
    assert su.mask_email("Jo.Doe@Example.com") == "j***@example.com"
    assert su.normalise_phone("(555) 010-0100") == "+5550100100"
    assert su.normalise_phone("12") is None
