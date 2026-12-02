#!/usr/bin/env python3
"""Static scan of the code base for Hive table references and the columns used around them.

Pure python, no Spark needed, so it runs anywhere (laptop, CI, edge node):

    python3 find_schema_dependencies.py --root . --out schema_dependencies_output.csv

Writes one row per reference: file, line, table, columns_referenced, access_type (read/write).

How it finds references
  1. literal "<LAYER>.<table>" text anywhere in a .py file (strings, SQL, constants)
  2. module level constants that hold such a literal, e.g. MART_RM_BOOK in iq_pipelines.schema_constants,
     wherever the constant name is used afterwards
  3. f"{DB}.table" style strings where DB was assigned a layer name literal in the same file
Columns are the catalog columns of that table that appear as words within +/- WINDOW lines.
It is a heuristic; it over-reports columns for wide SELECT * blocks and misses fully dynamic names.
"""
import argparse
import ast
import csv
import os
import re
import sys
from collections import defaultdict, OrderedDict

# Creating variables
LAYER_SUFFIXES = ["RAW", "STAGE", "CORE", "FEATURES", "MART", "AUDIT"]
LAYERS = ["SYNTH_" + s for s in LAYER_SUFFIXES]
TABLE_RE = re.compile(r"\b(" + "|".join(LAYERS) + r")\.([A-Za-z_][A-Za-z0-9_]*)\b")
FSTRING_DB_RE = re.compile(r"\{(\w+)\}\.([A-Za-z_][A-Za-z0-9_]*)")
WORD_RE = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")

DEFAULT_SCAN_DIRS = ["src"]
SKIP_DIRS = {".git", "__pycache__", ".tox", "build", "dist", ".ipynb_checkpoints", "Jupyter_Notebooks"}
WINDOW = 12

# a line (or the lines right after it) containing one of these makes the reference a write
WRITE_MARKERS = [
    "insertInto(",
    "saveAsTable(",
    "write_hive_table_from_schema(",
    "write_table_from_schema(",
    ".write.",
    "INSERT INTO",
    "INSERT OVERWRITE",
    "ALTER TABLE",
    "TRUNCATE",
    "MSCK",
]
# read markers are only used for the tie-break when both appear on the same line
READ_MARKERS = ["spark.table(", ".table(", "FROM ", "JOIN ", "spark.sql(", "read."]

# words that look like columns but are SQL / python noise
STOPWORDS = {
    "select", "from", "where", "and", "or", "as", "on", "join", "left", "inner", "group", "by", "order",
    "case", "when", "then", "else", "end", "not", "null", "is", "in", "self", "return", "def", "if",
    "for", "import", "spark", "df", "col", "lit", "sum", "count", "max", "min", "avg", "distinct",
}


def load_catalog(root):
    path = os.path.join(root, "synthetic_table_catalog.csv")
    cat = {}
    if not os.path.exists(path):
        print("no catalog at", path, "- columns will be guessed from F.col() calls", file=sys.stderr)
        return cat
    with open(path, newline="") as fh:
        for row in csv.DictReader(fh):
            cols = [c.split(":", 1)[0] for c in row["columns"].split("|") if c]
            parts = [c.split(":", 1)[0] for c in row["partition_columns"].split("|") if c]
            cat[row["qualified_name"].upper()] = {
                "name": row["qualified_name"],
                "columns": set(cols + parts),
            }
    return cat


def iter_py_files(root, dirs, extra_files=()):
    for d in dirs:
        base = os.path.join(root, d)
        if os.path.isfile(base) and base.endswith(".py"):
            yield base
            continue
        for cur, subdirs, files in os.walk(base):
            subdirs[:] = sorted(x for x in subdirs if x not in SKIP_DIRS)
            for fn in sorted(files):
                if fn.endswith(".py"):
                    yield os.path.join(cur, fn)
    for f in extra_files:
        p = os.path.join(root, f)
        if os.path.isfile(p):
            yield p


def canonical(layer, table, cat):
    key = (layer + "." + table).upper()
    if key in cat:
        return cat[key]["name"]
    return layer.upper() + "." + table


def collect_constants(files):
    """Pass 1: module level NAME = '<LAYER>.<table>' assignments and NAME = '<LAYER>' db names.

    Returns:
        tuple: (table constants {name: (layer, table)}, db constants per file {path: {name: layer}})
    """
    table_consts = {}
    db_consts = defaultdict(dict)
    for path in files:
        try:
            tree = ast.parse(open(path, encoding="utf-8", errors="replace").read())
        except SyntaxError:
            continue
        for node in ast.walk(tree):
            if not isinstance(node, ast.Assign):
                continue
            if not (isinstance(node.value, ast.Constant) and isinstance(node.value.value, str)):
                continue
            val = node.value.value.strip()
            for tgt in node.targets:
                names = []
                if isinstance(tgt, ast.Name):
                    names.append(tgt.id)
                elif isinstance(tgt, ast.Attribute):
                    names.append(tgt.attr)
                for nm in names:
                    m = TABLE_RE.fullmatch(val)
                    if m:
                        table_consts[nm] = (m.group(1), m.group(2))
                    elif val.upper() in LAYERS:
                        db_consts[path][nm] = val.upper()
    return table_consts, db_consts


def access_type(lines, idx, look_ahead=4):
    # write if a write marker is on the line or shortly after (chained .write.insertInto(...))
    chunk = "\n".join(lines[idx: idx + look_ahead + 1])
    first = lines[idx]
    for mk in WRITE_MARKERS:
        if mk in first:
            # "INSERT ... SELECT ... FROM <table>" - the FROM table is a read
            if mk.startswith("INSERT") is False or first.find(mk) < max(first.find("FROM "), 0) or "FROM " not in first:
                return "write"
    for mk in WRITE_MARKERS[:5]:
        if mk in chunk:
            return "write"
    return "read"


def columns_near(lines, idx, table_key, cat, window=WINDOW):
    lo = max(0, idx - window)
    hi = min(len(lines), idx + window + 1)
    text = "\n".join(lines[lo:hi])
    words = set(w for w in WORD_RE.findall(text) if w.lower() not in STOPWORDS)
    if table_key in cat:
        return sorted(words & cat[table_key]["columns"])
    # no catalog entry: F.col("x") / col("x") / ["x"] literals only
    guessed = set(re.findall(r"col\(\s*[\"'](\w+)[\"']", text))
    guessed |= set(re.findall(r"\[\s*[\"'](\w+)[\"']\s*\]", text))
    return sorted(guessed)


def scan_file(path, root, cat, table_consts, db_consts):
    rel = os.path.relpath(path, root)
    try:
        src = open(path, encoding="utf-8", errors="replace").read()
    except OSError as e:
        print("cannot read", rel, e, file=sys.stderr)
        return []
    lines = src.splitlines()
    out = []
    seen = set()

    def add(i, layer, table, how):
        tname = canonical(layer, table, cat)
        key = (i, tname.upper())
        if key in seen:
            return
        seen.add(key)
        cols = columns_near(lines, i, tname.upper(), cat)
        out.append(OrderedDict([
            ("file", rel),
            ("line", i + 1),
            ("table", tname),
            ("columns_referenced", ";".join(cols)),
            ("access_type", access_type(lines, i)),
            ("how", how),
        ]))

    local_dbs = db_consts.get(path, {})
    for i, ln in enumerate(lines):
        stripped = ln.strip()
        if stripped.startswith("#"):
            continue
        for m in TABLE_RE.finditer(ln):
            add(i, m.group(1), m.group(2), "literal")
        for m in FSTRING_DB_RE.finditer(ln):
            var, table = m.group(1), m.group(2)
            if var in local_dbs:
                add(i, local_dbs[var], table, "fstring_db")
    # constant names used anywhere in the file (definition lines are already literal hits)
    if table_consts:
        try:
            tree = ast.parse(src)
        except SyntaxError:
            tree = None
        if tree is not None:
            for node in ast.walk(tree):
                nm = None
                if isinstance(node, ast.Name) and isinstance(node.ctx, ast.Load):
                    nm = node.id
                elif isinstance(node, ast.Attribute) and isinstance(node.ctx, ast.Load):
                    nm = node.attr
                if nm in table_consts:
                    layer, table = table_consts[nm]
                    add(node.lineno - 1, layer, table, "constant:" + nm)
    return out


def scan_sql_file(path, root, cat):
    # .sql / .hql files: literal names only, "--" comments skipped
    rel = os.path.relpath(path, root)
    lines = open(path, encoding="utf-8", errors="replace").read().splitlines()
    out = []
    for i, ln in enumerate(lines):
        if ln.strip().startswith("--"):
            continue
        for m in TABLE_RE.finditer(ln):
            tname = canonical(m.group(1), m.group(2), cat)
            out.append(OrderedDict([
                ("file", rel),
                ("line", i + 1),
                ("table", tname),
                ("columns_referenced", ";".join(columns_near(lines, i, tname.upper(), cat))),
                ("access_type", access_type(lines, i)),
                ("how", "sql_literal"),
            ]))
    return out


def iter_sql_files(root, folder="sql"):
    base = os.path.join(root, folder)
    for cur, subdirs, files in os.walk(base):
        subdirs[:] = sorted(x for x in subdirs if x not in SKIP_DIRS)
        for fn in sorted(files):
            if fn.endswith((".sql", ".hql")):
                yield os.path.join(cur, fn)


def write_csv(rows, out_path, with_how=False):
    fields = ["file", "line", "table", "columns_referenced", "access_type"]
    if with_how:
        fields.append("how")
    d = os.path.dirname(out_path)
    if d:
        os.makedirs(d, exist_ok=True)
    with open(out_path, "w", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=fields, extrasaction="ignore")
        w.writeheader()
        for r in rows:
            w.writerow(r)
    return out_path


def summarize(rows, cat):
    per_table = defaultdict(lambda: {"read": 0, "write": 0, "files": set()})
    for r in rows:
        t = per_table[r["table"]]
        t[r["access_type"]] += 1
        t["files"].add(r["file"])
    print("%-48s %6s %6s %6s" % ("table", "reads", "writes", "files"))
    for tbl in sorted(per_table):
        t = per_table[tbl]
        print("%-48s %6d %6d %6d" % (tbl, t["read"], t["write"], len(t["files"])))
    known = set(v["name"] for v in cat.values())
    unref = sorted(known - set(per_table))
    unknown = sorted(set(per_table) - known)
    if unref:
        print("\ncatalog tables never referenced (%d):" % len(unref))
        for t in unref:
            print("   ", t)
    if unknown:
        print("\nreferenced tables not in the catalog (%d):" % len(unknown))
        for t in unknown:
            print("   ", t)
    never_written = sorted(t for t in per_table if per_table[t]["write"] == 0 and t in known)
    print("\nreferenced but never written in the scanned code: %d" % len(never_written))
    return per_table


def parse_args(argv=None):
    ap = argparse.ArgumentParser(description="find Hive table references and nearby columns (static, no Spark)")
    ap.add_argument("--root", default=".", help="repo root (holds synthetic_table_catalog.csv)")
    ap.add_argument("--dirs", nargs="*", default=DEFAULT_SCAN_DIRS, help="folders under root to scan")
    ap.add_argument("--extra", nargs="*", default=[], help="extra single files under root")
    ap.add_argument("--out", default="schema_dependencies_output.csv")
    ap.add_argument("--window", type=int, default=WINDOW, help="lines either side used for column matching")
    ap.add_argument("--with_how", action="store_true", help="add a column saying how the reference was found")
    ap.add_argument("--include_sql", action="store_true", help="also scan sql/**/*.sql|*.hql (literal names only)")
    ap.add_argument("--quiet", action="store_true")
    return ap.parse_args(argv)


def main(argv=None):
    global WINDOW
    args = parse_args(argv)
    WINDOW = args.window
    root = os.path.abspath(args.root)
    cat = load_catalog(root)
    files = list(iter_py_files(root, args.dirs, args.extra))
    me = os.path.abspath(__file__)
    files = [f for f in files if os.path.abspath(f) != me]
    if not args.quiet:
        print("scanning %d python files under %s (catalog tables: %d)" % (len(files), root, len(cat)))
    table_consts, db_consts = collect_constants(files)
    if not args.quiet:
        print("table constants found: %d" % len(table_consts))
    rows = []
    for f in files:
        rows.extend(scan_file(f, root, cat, table_consts, db_consts))
    if args.include_sql:
        for f in iter_sql_files(root):
            rows.extend(scan_sql_file(f, root, cat))
    rows.sort(key=lambda r: (r["file"], r["line"], r["table"]))
    out = args.out if os.path.isabs(args.out) else os.path.join(root, args.out)
    write_csv(rows, out, args.with_how)
    if not args.quiet:
        summarize(rows, cat)
        print("\n%d references written to %s" % (len(rows), out))
    return 0


if __name__ == "__main__":
    sys.exit(main())
