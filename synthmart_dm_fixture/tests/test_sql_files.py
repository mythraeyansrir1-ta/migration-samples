# The hql under sql/ddl is generated from the catalog; these tests catch hand edits that drift.
import csv
import os
import re

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SQL_DIR = os.path.join(ROOT, "sql")
DDL_DIR = os.path.join(SQL_DIR, "ddl")

TABLE_RE = re.compile(r"CREATE\s+(?:EXTERNAL\s+)?TABLE\s+IF\s+NOT\s+EXISTS\s+(\w+)\.(\w+)\s*\((.*?)\)\s*\n",
                      re.S | re.I)
PART_RE = re.compile(r"PARTITIONED\s+BY\s*\((.*?)\)", re.S | re.I)


def _catalog():
    with open(os.path.join(ROOT, "synthetic_table_catalog.csv")) as fh:
        return {r["qualified_name"].upper(): r for r in csv.DictReader(fh)}


def _ddl_tables():
    found = {}
    for f in sorted(os.listdir(DDL_DIR)):
        if not f.endswith(".hql"):
            continue
        txt = open(os.path.join(DDL_DIR, f)).read()
        for m in TABLE_RE.finditer(txt):
            db, tbl, cols = m.group(1), m.group(2), m.group(3)
            names = []
            for line in cols.split("\n"):
                line = line.strip().rstrip(",")
                if line and not line.startswith("--"):
                    names.append(line.split()[0])
            found[(db + "." + tbl).upper()] = (f, names)
    return found


def test_ddl_files_numbered():
    files = sorted(f for f in os.listdir(DDL_DIR) if f.endswith(".hql"))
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
    for name, (f, cols) in _ddl_tables().items():
        if name not in cat:
            continue
        expected = [c.split(":")[0] for c in cat[name]["columns"].split("|") if c]
        if [c.lower() for c in cols] != [c.lower() for c in expected]:
            bad.append((f, name))
    assert bad == []


def test_one_file_per_layer():
    layers = {}
    for name, (f, _) in _ddl_tables().items():
        layers.setdefault(name.split(".")[0], set()).add(f)
    assert all(len(v) == 1 for v in layers.values()), layers


def test_ddl_mentions_partitions():
    txt = open(os.path.join(DDL_DIR, "05_create_synth_mart.hql")).read()
    parts = PART_RE.findall(txt)
    assert len(parts) >= 10


def test_udf_jar_versions_documented():
    # spark side registers synth-hive-udfs-1.4, the permanent functions still point at 1.3
    txt = open(os.path.join(SQL_DIR, "udf", "create_udfs.hql")).read()
    versions = set(re.findall(r"synth-hive-udfs-(\d+\.\d+)\.jar", txt))
    assert versions
    pytest.importorskip("pyspark")
    from synthmart.iq_pipelines.udf_registration import UDF_JAR_VERSION
    print("hive jar versions", versions, "spark side", UDF_JAR_VERSION)
    assert UDF_JAR_VERSION not in versions or len(versions) == 1


@pytest.mark.parametrize("sub", ["adhoc", "ddl", "dml", "maintenance", "udf", "views"])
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
