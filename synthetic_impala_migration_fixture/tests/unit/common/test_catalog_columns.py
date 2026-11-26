import glob
import os
import re

import pytest

from synthmart.common import catalog_columns as cc
from synthmart.common import table_names as tn

CREATE_TABLE = re.compile(r"CREATE\s+(?:EXTERNAL\s+)?TABLE\s+IF\s+NOT\s+EXISTS\s+([\w.]+)\s*\((.*?)\n\)", re.S | re.I)
CREATE_VIEW = re.compile(r"CREATE\s+VIEW\s+IF\s+NOT\s+EXISTS\s+([\w.]+)", re.I)


def _ddl_tables(repo_root):
    found = {}
    for path in sorted(glob.glob(os.path.join(repo_root, "sql", "ddl", "*"))):
        with open(path) as fh:
            for name, body in CREATE_TABLE.findall(fh.read()):
                cols = [line.strip().rstrip(",").split()[0] for line in body.strip().splitlines()]
                found[name.lower()] = cols
    return found


def test_every_table_has_columns():
    assert set(cc.TABLE_COLUMNS) == set(tn.ALL_TABLES)
    assert all(cc.TABLE_COLUMNS[t] for t in tn.ALL_TABLES)


def test_partitions_only_on_tables_and_never_duplicate_columns():
    for table, parts in cc.PARTITION_COLUMNS.items():
        assert not tn.is_view(table)
        assert not set(parts) & {n for n, _ in cc.TABLE_COLUMNS[table]}


def test_views_have_no_location():
    for table in tn.ALL_TABLES:
        assert (table in cc.HDFS_LOCATIONS) != tn.is_view(table)


def test_column_names_and_types():
    names = cc.column_names(tn.STG_TRANSACTIONS)
    assert names[-2:] == ["txn_date", "batch_id"]
    assert cc.column_names(tn.STG_TRANSACTIONS, include_partitions=False)[-1] == "ingest_ts"
    assert cc.column_type(tn.STG_TRANSACTIONS, "amount") == "DECIMAL(18,2)"
    assert cc.column_type(tn.STG_TRANSACTIONS, "txn_date") == "STRING"
    assert cc.column_type(tn.CORE_DIM_CUSTOMER, "address").startswith("STRUCT<")
    with pytest.raises(KeyError):
        cc.column_type(tn.STG_TRANSACTIONS, "no_such_column")


def test_ddl_defines_exactly_the_non_view_catalog_tables(repo_root):
    ddl = _ddl_tables(repo_root)
    expected = {t for t in tn.ALL_TABLES if not tn.is_view(t)}
    assert set(ddl) == expected


def test_ddl_column_order_matches_catalog(repo_root):
    for table, cols in _ddl_tables(repo_root).items():
        assert cols == cc.column_names(table, include_partitions=False), table


def test_view_files_define_exactly_the_catalog_views(repo_root):
    views = set()
    for path in glob.glob(os.path.join(repo_root, "sql", "views", "*")):
        with open(path) as fh:
            views.update(v.lower() for v in CREATE_VIEW.findall(fh.read()))
    assert views == {t for t in tn.ALL_TABLES if tn.is_view(t)}
