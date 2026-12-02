"""Checks on synthetic_table_catalog.csv, the source of truth for lakeio.get_schema.

Plain csv module, no spark: these run everywhere.
"""
import csv
import os
import re
from collections import Counter

import pytest

CATALOG = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "synthetic_table_catalog.csv")
LAYERS = ["SYNTH_RAW", "SYNTH_STAGE", "SYNTH_CORE", "SYNTH_FEATURES", "SYNTH_MART", "SYNTH_AUDIT"]
# schemas added with the retention model (source-system names, Oracle mirrors, sandbox)
RETENTION_LAYERS = ["SYNTH_RAW_REF", "SYNTH_RAW_DEP", "SYNTH_RAW_TM", "SYNTH_RAW_LN", "SYNTH_RAW_DIG", "SYNTH_RAW_CC",
                    "SYNTH_FEAT", "SYNTH_SANDBOX", "SYNTH_ORA", "SYNTH_MDM"]
# the retention model team kept the source-system table names inside the shared layers
RETENTION_TABLES = {"customer", "customer_account", "account", "product_hier", "customer_demograph", "segment_codes",
                    "merchant_services", "customer_monthly_snapshot", "account_fact_profit", "cust_retention_scoring",
                    "cust_retention_score_shap", "cust_retention_score", "cust_retention_traindata"}


def _legacy_naming(r):
    return r["database"] in PREFIX and r["table_name"] not in RETENTION_TABLES
TYPE_RE = re.compile(r"^(string|int|bigint|smallint|tinyint|float|double|date|timestamp|boolean|decimal\(\d+,\d+\))$")
PREFIX = {"SYNTH_RAW": "raw_", "SYNTH_STAGE": "stg_", "SYNTH_CORE": "core_", "SYNTH_FEATURES": "ftr_",
          "SYNTH_MART": "mart_", "SYNTH_AUDIT": "aud_"}


@pytest.fixture(scope="module")
def rows():
    with open(CATALOG) as fh:
        return list(csv.DictReader(fh))


def _specs(row):
    out = [c for c in row["columns"].split("|") if c]
    out += [c for c in row["partition_columns"].split("|") if c]
    return out


def test_catalog_exists():
    assert os.path.exists(CATALOG)


def test_header(rows):
    assert set(rows[0]) >= {"database", "table_name", "qualified_name", "columns", "partition_columns",
                            "produced_by", "hdfs_location"}


def test_table_count(rows):
    assert len(rows) == 97          # 63 before the retention model


def test_qualified_name_consistent(rows):
    for r in rows:
        assert r["qualified_name"] == r["database"] + "." + r["table_name"]


def test_qualified_names_unique(rows):
    dup = [k for k, v in Counter(r["qualified_name"].upper() for r in rows).items() if v > 1]
    assert dup == []


def test_layers(rows):
    assert {r["database"] for r in rows} == set(LAYERS) | set(RETENTION_LAYERS)


def test_table_prefix_matches_layer(rows):
    bad = [r["qualified_name"] for r in rows if _legacy_naming(r) and not r["table_name"].startswith(PREFIX[r["database"]])]
    assert bad == []


def test_types_are_known(rows):
    bad = []
    for r in rows:
        for spec in _specs(r):
            name, typ = spec.split(":", 1)
            if not TYPE_RE.match(typ):
                bad.append((r["qualified_name"], name, typ))
    assert bad == []


def test_no_duplicate_columns(rows):
    bad = []
    for r in rows:
        names = [s.split(":")[0] for s in _specs(r)]
        if len(names) != len(set(names)):
            bad.append(r["qualified_name"])
    assert bad == []


def test_customer_key_name(rows):
    # customer key is cust_id everywhere (never customer_id / cus_id)
    for r in rows:
        names = [s.split(":")[0] for s in _specs(r)]
        assert "customer_id" not in names and "cus_id" not in names


def test_rm_key_is_a_user_id_in_hive(rows):
    # CBM only exists on the SQL Server side
    for r in rows:
        assert "CBM" not in [s.split(":")[0] for s in _specs(r)]


def test_raw_tables_are_landing(rows):
    for r in rows:
        if r["database"].startswith("SYNTH_RAW") or r["database"] in ("SYNTH_ORA", "SYNTH_MDM"):
            assert r["produced_by"].startswith("landing:"), r["qualified_name"]


def test_non_raw_produced_by_module(rows):
    # produced_by is the module path under src/synthmart (no "synthmart." prefix)
    for r in rows:
        if _legacy_naming(r) and r["database"] != "SYNTH_RAW" or r["table_name"].startswith("cust_retention"):
            assert not r["produced_by"].startswith(("landing:", "synthmart.")), r["qualified_name"]
            assert "." in r["produced_by"], r["qualified_name"]


def test_producer_modules_exist(rows, repo_root):
    missing = []
    for r in rows:
        p = r["produced_by"]
        if p.startswith("landing:"):
            continue
        base = os.path.join(repo_root, "src", "synthmart", *p.split("."))
        # a couple of rows name the package (ml_model.delta_features) instead of the module
        if not (os.path.exists(base + ".py") or os.path.isdir(base)):
            missing.append(p)
    assert missing == []


def test_hdfs_locations_have_no_nameservice(rows):
    for r in rows:
        assert not r["hdfs_location"].lower().startswith("hdfs:"), r["qualified_name"]


def test_partitioned_marts(rows):
    # every mart table is partitioned (business_date / period / run_date)
    for r in rows:
        if r["database"] == "SYNTH_MART" and r["table_name"] != "cust_retention_traindata":   # training reference, unpartitioned
            assert r["partition_columns"], r["qualified_name"]


@pytest.mark.parametrize("layer", LAYERS)
def test_each_layer_has_tables(rows, layer):
    assert sum(1 for r in rows if r["database"] == layer) >= 2


def test_decimal_money_columns(rows):
    # balances are decimal, never float
    for r in rows:
        for spec in _specs(r):
            name, typ = spec.split(":", 1)
            if name.endswith("_bal") and name not in ("bal_trend_3m",):
                assert typ.startswith("decimal"), (r["qualified_name"], name, typ)
