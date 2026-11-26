"""Cross-file consistency: catalog CSV, table_names, data dictionary and SQL references."""

import csv
import glob
import os
import re

import pytest

from synthmart.common import catalog_columns as cc
from synthmart.common import table_names as tn

TABLE_REF = re.compile(r"\b(synth_(?:raw|stage|core|features|mart|audit))\.([a-z0-9_]+)\b", re.I)


@pytest.fixture(scope="module")
def catalog_rows(repo_root):
    with open(os.path.join(repo_root, "synthetic_table_catalog.csv")) as fh:
        return list(csv.DictReader(fh))


def test_csv_matches_table_names(catalog_rows):
    assert {r["fully_qualified_name"] for r in catalog_rows} == set(tn.ALL_TABLES)
    for row in catalog_rows:
        kind = {"EXTERNAL_TABLE": "EXTERNAL", "MANAGED_TABLE": "MANAGED", "VIEW": "VIEW"}[row["object_type"]]
        assert tn.TABLE_TYPES[row["fully_qualified_name"]] == kind


def test_csv_columns_partitions_and_locations_match_module(catalog_rows):
    for row in catalog_rows:
        table = row["fully_qualified_name"]
        names = [c.split(":", 1)[0] for c in row["columns"].split(";")]
        assert names == cc.column_names(table, include_partitions=False)
        parts = [p.split(":", 1)[0] for p in row["partition_columns"].split(";") if p]
        assert parts == cc.PARTITION_COLUMNS.get(table, [])
        assert row["hdfs_location"] == cc.HDFS_LOCATIONS.get(table, "")


def test_ddl_files_in_catalog_exist(catalog_rows, repo_root):
    for row in catalog_rows:
        assert os.path.exists(os.path.join(repo_root, row["ddl_file"])), row["ddl_file"]


def test_hdfs_locations_use_documented_roots():
    roots = ("/data/landing/", "/data/curated/", "/user/analytics/", "/warehouse/tablespace/")
    assert all(loc.startswith(roots) for loc in cc.HDFS_LOCATIONS.values())


def test_data_dictionary_mentions_every_table(repo_root):
    text = ""
    for path in glob.glob(os.path.join(repo_root, "data_dictionary", "synth_*.md")):
        with open(path) as fh:
            text += fh.read()
    for table in tn.ALL_TABLES:
        assert "## %s" % table in text


def test_every_sql_file_references_only_catalog_tables(repo_root):
    known = set(tn.ALL_TABLES)
    unknown = {}
    for path in glob.glob(os.path.join(repo_root, "sql", "**", "*.*"), recursive=True):
        with open(path) as fh:
            for schema, table in TABLE_REF.findall(fh.read()):
                name = "%s.%s" % (schema.lower(), table.lower())
                if name not in known and not table.lower().endswith(".db") and table.lower() != "db":
                    unknown.setdefault(os.path.relpath(path, repo_root), set()).add(name)
    assert unknown == {}
