# Table DDL lives in config/schemas/*.yml (applied by hive_apply); it is generated from the catalog and these
# tests catch hand edits that drift. sql/ keeps only DML, maintenance, udf, views and adhoc files.
import csv
import os
import re

import pytest
import yaml

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SQL_DIR = os.path.join(ROOT, "sql")
DDL_DIR = os.path.join(ROOT, "config", "schemas")


def _catalog():
    with open(os.path.join(ROOT, "synthetic_table_catalog.csv")) as fh:
        # oracle sources/mirrors are read over JDBC, no hive DDL for them
        return {r["qualified_name"].upper(): r for r in csv.DictReader(fh) if r["storage_format"] != "ORACLE"}


def _ddl_tables():
    found = {}
    for f in sorted(os.listdir(DDL_DIR)):
        if not f.endswith(".yml"):
            continue
        doc = yaml.safe_load(open(os.path.join(DDL_DIR, f))) or {}
        for t in doc.get("tables", []):
            found[("%s.%s" % (t["database"], t["name"])).upper()] = (f, [c["name"] for c in t.get("fields", [])], t)
    return found


def test_ddl_files_numbered():
    files = sorted(f for f in os.listdir(DDL_DIR) if f.endswith(".yml"))
    assert files[0].startswith("01_")
    assert [f[:2] for f in files] == ["%02d" % i for i in range(1, len(files) + 1)]


def test_every_catalog_table_has_ddl():
    ddl = _ddl_tables()
    missing = sorted(set(_catalog()) - set(ddl))
    assert missing == []


def test_no_ddl_for_unknown_tables():
    extra = sorted(set(_ddl_tables()) - set(_catalog()))
    assert extra == []


def test_ddl_columns_match_catalog():
    cat = _catalog()
    bad = []
    for name, (f, cols, _) in _ddl_tables().items():
        if name not in cat:
            continue
        expected = [c.split(":")[0] for c in cat[name]["columns"].split("|") if c]
        if [c.lower() for c in cols] != [c.lower() for c in expected]:
            bad.append((f, name))
    assert bad == []


def test_one_file_per_layer():
    layers = {}
    for name, (f, _, _) in _ddl_tables().items():
        layers.setdefault(name.split(".")[0], set()).add(f)
    assert all(len(v) == 1 for v in layers.values()), layers


def test_ddl_mentions_partitions():
    mart = [t for n, (f, _, t) in _ddl_tables().items() if n.startswith("SYNTH_MART.")]
    assert sum(1 for t in mart if t.get("partitions")) >= 10


def test_no_hql_ddl_left_behind():
    assert not os.path.isdir(os.path.join(SQL_DIR, "ddl"))


def test_udf_jar_versions_documented():
    # spark side registers synth-hive-udfs-1.4, the permanent functions still point at 1.3
    txt = open(os.path.join(SQL_DIR, "udf", "create_udfs.hql")).read()
    versions = set(re.findall(r"synth-hive-udfs-(\d+\.\d+)\.jar", txt))
    assert versions
    pytest.importorskip("pyspark")
    from synthmart.iq_pipelines.udf_registration import UDF_JAR_VERSION
    print("hive jar versions", versions, "spark side", UDF_JAR_VERSION)
    assert UDF_JAR_VERSION not in versions or len(versions) == 1


@pytest.mark.parametrize("sub", ["adhoc", "dml", "maintenance", "udf", "views"])
def test_sql_subfolders_not_empty(sub):
    d = os.path.join(SQL_DIR, sub)
    assert os.path.isdir(d)
    assert [f for f in os.listdir(d) if f.endswith((".sql", ".hql"))]


def test_no_credentials_in_sql():
    for dirpath, _, files in os.walk(SQL_DIR):
        for f in files:
            txt = open(os.path.join(dirpath, f)).read().lower()
            assert "password=" not in txt.replace(" ", "") or "change_me" in txt, f


def test_hosts_in_sql_are_fake():
    # host names only: java packages like com.synthcorp.hive.udf are followed by another dot
    host_re = re.compile(r"[\w-]+\.synthcorp\.(\w+)(?![\w.])")
    for dirpath, _, files in os.walk(SQL_DIR):
        for f in files:
            for tld in host_re.findall(open(os.path.join(dirpath, f)).read()):
                assert tld.lower() == "invalid", f


# def test_views_compile_in_impala():
#     # needs an impalad; kept as a reminder for the integration suite
#     pass
