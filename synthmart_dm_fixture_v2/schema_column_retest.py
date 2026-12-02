#!/usr/bin/env python3
# schema_column_retest.py - re-test the live Hive schemas against synthetic_table_catalog.csv
#
# For every catalog table (or the ones passed with --table) compare:
#   * column names and order          (catalog vs DESCRIBE FORMATTED)
#   * column types                    (catalog via lakeio.get_schema vs spark.table(...).schema)
#   * partition columns               (catalog partition_columns vs DESCRIBE FORMATTED partition info)
#   * flag columns really are 0/1     (tinyint *_flag / is_* columns)
#
# Written after the 3.12 release when two feature tables were recreated by hand with the wrong types.
#
#   python3 schema_column_retest.py                       # all tables
#   python3 schema_column_retest.py --layer SYNTH_MART
#   python3 schema_column_retest.py --table SYNTH_FEATURES.ftr_model_input --check_flags

import os, sys
import re
import glob
import argparse
import csv
import time
from collections import OrderedDict

from pyspark.sql import SparkSession
import pyspark.sql.functions as F

from sparkprofile import generate_spark_instance
from lakeio.get_schema import get_schema, get_partition_columns, load_catalog

# Creating variables
REPORT = "output/schema_column_retest.csv"
FLAG_PARTITION = "2025-07-27"

# differences that were accepted (ticket numbers in the releasenotes)
KNOWN_EXCEPTIONS = {
    "SYNTH_RAW.raw_branch_ref": {"sq_ft": "landing file has bigint, table kept as int"},
    "SYNTH_FEATURES.ftr_model_input": {"utilization_pct": "double in the rebuilt table, catalog says float"},
}

# spark simpleString differs from hive for a couple of types
HIVE_TO_SPARK_NAME = {
    "int": "int",
    "integer": "int",
    "bigint": "bigint",
    "smallint": "smallint",
    "tinyint": "tinyint",
    "float": "float",
    "double": "double",
    "string": "string",
    "date": "date",
    "timestamp": "timestamp",
    "boolean": "boolean",
}


def norm_type(t):
    t = t.strip().lower().replace(" ", "")
    if t.startswith("decimal"):
        return t
    return HIVE_TO_SPARK_NAME.get(t, t)


def catalog_columns(row, with_parts=True):
    cols = OrderedDict()
    for spec in [c for c in row["columns"].split("|") if c]:
        n, t = spec.split(":", 1)
        cols[n] = norm_type(t)
    if with_parts and row["partition_columns"]:
        for spec in row["partition_columns"].split("|"):
            n, t = spec.split(":", 1)
            cols[n] = norm_type(t)
    return cols


def describe_formatted(spark, tbl):
    # returns (columns in order, partition columns) parsed from DESCRIBE FORMATTED output
    rows = spark.sql(f"DESCRIBE FORMATTED {tbl}").collect()
    cols, parts = OrderedDict(), []
    section = "cols"
    for r in rows:
        name = (r[0] or "").strip()
        dtype = (r[1] or "").strip()
        if name.startswith("# Partition Information"):
            section = "parts"
            continue
        if name.startswith("# Detailed Table Information"):
            break
        if not name or name.startswith("#"):
            continue
        if section == "cols":
            cols[name] = norm_type(dtype)
        else:
            parts.append(name)
    return cols, parts


def compare_columns(tbl, expected, actual):
    issues = []
    exp_names = list(expected)
    act_names = list(actual)
    known = KNOWN_EXCEPTIONS.get(tbl, {})
    for c in exp_names:
        if c not in actual:
            issues.append((tbl, c, "MISSING", expected[c], ""))
        elif expected[c] != actual[c]:
            kind = "KNOWN" if c in known else "TYPE"
            issues.append((tbl, c, kind, expected[c], actual[c]))
    for c in act_names:
        if c not in expected:
            issues.append((tbl, c, "EXTRA", "", actual[c]))
    # order matters for insertInto, which is how most of our jobs write
    common = [c for c in exp_names if c in actual]
    if common != [c for c in act_names if c in expected]:
        issues.append((tbl, "*", "ORDER", ",".join(common[:6]) + "...", ",".join(act_names[:6]) + "..."))
    return issues


def compare_spark_schema(spark, tbl):
    # second opinion through the spark schema objects, catches decimal precision changes
    issues = []
    exp = get_schema(tbl, include_partitions=True)
    df = spark.table(tbl)
    act_fields = dict((f.name, f.dataType.simpleString()) for f in df.schema.fields)
    for f in exp.fields:
        want = f.dataType.simpleString()
        got = act_fields.get(f.name)
        if got is not None and got != want:
            issues.append((tbl, f.name, "SPARK_TYPE", want, got))
    # nullable flags on key columns - the catalog says nullable but the old parquet tables don't
    for f in exp.fields:
        if f.name in ("cust_id", "acct_id") and f.name in df.columns and not df.schema[f.name].nullable:
            issues.append((tbl, f.name, "NULLABLE", "true", "false"))
    return issues


def flag_values(spark, tbl, part_col, part_val):
    # tinyint flags should only hold 0/1 (NULL allowed)
    sch = get_schema(tbl, include_partitions=False)
    flags = [f.name for f in sch.fields if f.dataType.simpleString() == "tinyint"
             and (f.name.endswith("_flag") or f.name.startswith("is_"))]
    if not flags:
        return []
    where = f"WHERE {part_col} = '{part_val}'" if part_col else ""
    df = spark.sql(f"SELECT {', '.join(flags)} FROM {tbl} {where}")
    out = []
    for c in flags:
        bad = df.where(~F.col(c).cast("int").isin(0, 1) & F.col(c).isNotNull()).count()
        if bad:
            out.append((tbl, c, "FLAG_VALUES", "0/1", "%s bad rows" % bad))
    return out


def partitions_ok(tbl, exp_parts, act_parts):
    if list(exp_parts) != list(act_parts):
        return [(tbl, "*", "PARTITIONS", ",".join(exp_parts), ",".join(act_parts))]
    return []


DDL_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "config", "schemas")
# DDL_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "sql", "ddl")   # before the move to schema yml
DDL_TABLE_RE = re.compile(r"CREATE\s+(?:EXTERNAL\s+)?TABLE\s+IF\s+NOT\s+EXISTS\s+(\w+\.\w+)\s*\((.*?)\)\s*\n(?:PARTITIONED\s+BY\s*\((.*?)\))?",
                          re.S | re.I)


def _ddl_cols(block):
    cols = OrderedDict()
    depth, cur = 0, ""
    # split on commas that are not inside DECIMAL(18,2)
    for ch in block:
        if ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
        if ch == "," and depth == 0:
            cur = cur.strip()
            if cur:
                n, t = cur.split(None, 1)
                cols[n.strip("`")] = norm_type(t.split(" COMMENT")[0])
            cur = ""
        else:
            cur += ch
    cur = cur.strip()
    if cur:
        n, t = cur.split(None, 1)
        cols[n.strip("`")] = norm_type(t.split(" COMMENT")[0])
    return cols


def parse_ddl_dir(ddl_dir=DDL_DIR):
    """Parses the checked-in CREATE TABLE files.

    Args:
        ddl_dir (str): folder with the schema *.yml files (old *.hql still read if present)

    Returns:
        dict: TABLE (upper) -> (columns OrderedDict, partition columns OrderedDict)
    """
    out = {}
    for path in sorted(glob.glob(os.path.join(ddl_dir, "*.yml"))):
        import yaml
        doc = yaml.safe_load(open(path)) or {}
        for t in doc.get("tables", []):
            key = ("%s.%s" % (t["database"], t["name"])).upper()
            out[key] = (OrderedDict((f["name"], norm_type(f["type"])) for f in t.get("fields", [])),
                        OrderedDict((f["name"], norm_type(f["type"])) for f in t.get("partitions", [])))
    for path in sorted(glob.glob(os.path.join(ddl_dir, "*.hql"))):
        txt = open(path).read()
        txt = "\n".join(l for l in txt.splitlines() if not l.strip().startswith("--"))
        for m in DDL_TABLE_RE.finditer(txt):
            out[m.group(1).upper()] = (_ddl_cols(m.group(2)), _ddl_cols(m.group(3) or ""))
    return out


def compare_ddl(cat, ddl):
    # catalog vs checked-in DDL, no cluster needed
    issues = []
    for key, row in sorted(cat.items()):
        tbl = row["qualified_name"]
        if key not in ddl:
            issues.append((tbl, "*", "DDL_MISSING", "", ""))
            continue
        cols, parts = ddl[key]
        exp = catalog_columns(row, with_parts=False)
        for c, t in exp.items():
            if c not in cols:
                issues.append((tbl, c, "DDL_COLUMN_MISSING", t, ""))
            elif cols[c] != t:
                issues.append((tbl, c, "DDL_TYPE", t, cols[c]))
        exp_parts = get_partition_columns(tbl)
        if list(parts) != exp_parts:
            issues.append((tbl, "*", "DDL_PARTITIONS", ",".join(exp_parts), ",".join(parts)))
    for key in ddl:
        if key not in cat:
            issues.append((key, "*", "DDL_NOT_IN_CATALOG", "", ""))
    return issues


def write_report(issues, path=REPORT):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["table", "column", "issue", "expected", "actual"])
        for i in issues:
            w.writerow(i)
    print("wrote", path, len(issues), "rows")


def parse_args():
    ap = argparse.ArgumentParser(description="re-test Hive schemas against the table catalog")
    ap.add_argument("--table", action="append", default=[], help="qualified table, repeatable")
    ap.add_argument("--layer", default=None)
    ap.add_argument("--check_flags", action="store_true")
    ap.add_argument("--flag_partition", default=FLAG_PARTITION)
    ap.add_argument("--no_spark_schema", action="store_true", help="skip the spark.table() schema compare")
    ap.add_argument("--report", default=REPORT)
    ap.add_argument("--ddl_only", action="store_true", help="only compare the catalog with config/schemas/*.yml (no Spark)")
    return ap.parse_args()


def main():
    args = parse_args()
    t0 = time.time()
    cat = load_catalog()
    if args.table:
        names = [t.upper() for t in args.table]
    elif args.layer:
        names = [k for k, r in sorted(cat.items()) if r["database"].upper() == args.layer.upper()]
    else:
        names = sorted(cat)
    print("tables to test:", len(names))

    ddl_issues = compare_ddl(dict((k, cat[k]) for k in names if k in cat), parse_ddl_dir())
    for i in ddl_issues:
        print("   ddl: %-40s %-20s %-18s %s -> %s" % i)
    print("ddl issues:", len(ddl_issues))
    if args.ddl_only:
        write_report(ddl_issues, args.report)
        sys.exit(1 if ddl_issues else 0)

    spark = generate_spark_instance(total_memory=8, total_vcpu=2, app_name="schema_column_retest")

    all_issues = []
    tested = 0
    missing_tables = []
    for key in names:
        if key not in cat:
            print("not in catalog:", key)
            continue
        row = cat[key]
        tbl = row["qualified_name"]
        print("\n--", tbl)
        try:
            act_cols, act_parts = describe_formatted(spark, tbl)
        except Exception as e:
            print("   table not found / not readable:", str(e)[:150])
            missing_tables.append(tbl)
            all_issues.append((tbl, "*", "NO_TABLE", "", str(e)[:100]))
            continue
        exp_cols = catalog_columns(row)
        issues = compare_columns(tbl, exp_cols, act_cols)
        issues += partitions_ok(tbl, get_partition_columns(tbl), act_parts)
        if not args.no_spark_schema:
            issues += compare_spark_schema(spark, tbl)
        if args.check_flags:
            parts = get_partition_columns(tbl)
            pc = parts[0] if parts else None
            pv = args.flag_partition if pc in ("run_date", "load_date") else None
            if pc in ("period", "snapshot_month"):
                pv = args.flag_partition[:4] + args.flag_partition[5:7]
            try:
                issues += flag_values(spark, tbl, pc if pv else None, pv)
            except Exception as e:
                print("   flag check failed", str(e)[:120])
        for i in issues:
            print("   %-12s %-22s expected=%-16s actual=%s" % (i[2], i[1], i[3], i[4]))
        if not issues:
            print("   ok")
        all_issues += issues
        tested += 1

    # print(all_issues)
    all_issues += ddl_issues
    write_report(all_issues, args.report)
    by_kind = {}
    for i in all_issues:
        by_kind[i[2]] = by_kind.get(i[2], 0) + 1
    print("\ntested %s tables, %s missing, issues by kind: %s" % (tested, len(missing_tables), by_kind))
    hard = sum(v for k, v in by_kind.items() if k not in ("KNOWN", "NULLABLE"))
    print("hard failures:", hard, "(%.1fs)" % (time.time() - t0))
    spark.stop()
    sys.exit(1 if hard else 0)


if __name__ == "__main__":
    main()
