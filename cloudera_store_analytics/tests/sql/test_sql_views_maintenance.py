"""Static checks of the views (``sql/views``) and maintenance scripts (``sql/maintenance``).

* every object a view or maintenance script touches is declared in ``sql/ddl`` or ``sql/views``, apart from
  the retired objects tracked below
* ``alias.column`` references in the views resolve against the DDL column lists
* every ``${hivevar:...}`` (Hive) / ``${var:...}`` (impala-shell) parameter is documented in the file header
  and every documented parameter is used
* partition specs, INSERT column lists and the legacy dim_date rebuild follow the DDL
"""
import os
import re
from collections import OrderedDict

import pytest

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
SQL_ROOT = os.path.join(REPO_ROOT, "sql")

VIEW_FILES = OrderedDict([
    ("views/v_sales_enriched.hql", "synth_core.v_sales_enriched"),
    ("views/v_customer_current.hql", "synth_core.v_customer_current"),
    ("views/v_product_current.hql", "synth_core.v_product_current"),
    ("views/v_inventory_position_latest.hql", "synth_core.v_inventory_position_latest"),
    ("views/v_customer_features_latest.hql", "synth_features.v_customer_features_latest"),
    ("views/v_exec_kpi_latest.sql", "synth_mart.v_exec_kpi_latest"),
    ("views/v_store_sales_wow.sql", "synth_mart.v_store_sales_wow"),
    ("views/v_dq_failures_recent.hql", "synth_audit.v_dq_failures_recent"),
])
MAINTENANCE_FILES = (
    "maintenance/msck_repair_raw.hql",
    "maintenance/compute_stats_impala.sql",
    "maintenance/invalidate_refresh_impala.sql",
    "maintenance/drop_expired_partitions.hql",
    "maintenance/compact_small_files.hql",
    "maintenance/audit_retention_purge.hql",
    "maintenance/rebuild_dim_date.hql",
)
# Retired objects that are still referenced. Tracked in docs/known_defects_and_legacy.md; when a reference is
# cleaned up remove it here as well, the test insists the list matches the files exactly.
TRACKED_RETIRED_REFERENCES = {
    ("maintenance/drop_expired_partitions.hql", "synth_stage.stg_clickstream_events_old"),
}

TABLE_REF = re.compile(r"(?<![\w.$])(synth_(?:raw|stage|core|features|mart|audit)\.[a-z_][a-z0-9_]*)", re.I)
OBJECT_PATTERNS = [
    re.compile(p, re.I) for p in (
        r"\b(?:FROM|JOIN)\s+([\w.]+)",
        r"\bINSERT\s+(?:OVERWRITE|INTO)\s+TABLE\s+([\w.]+)",
        r"\bALTER\s+TABLE\s+([\w.]+)",
        r"\bMSCK\s+REPAIR\s+TABLE\s+([\w.]+)",
        r"\bCOMPUTE\s+(?:INCREMENTAL\s+)?STATS\s+([\w.]+)",
        r"\bINVALIDATE\s+METADATA\s+([\w.]+)",
        r"^\s*REFRESH\s+([\w.]+)",
        r"^\s*UPDATE\s+([\w.]+)",
        r"\bDELETE\s+FROM\s+([\w.]+)",
        r"\bSHOW\s+(?:PARTITIONS|TABLE\s+STATS|COLUMN\s+STATS)\s+([\w.]+)",
    )
]


# ----------------------------------------------------------------------------------------------------------------
# helpers (kept independent from the DDL catalog test so each file can run on its own)
# ----------------------------------------------------------------------------------------------------------------
def read(rel_path):
    with open(os.path.join(SQL_ROOT, rel_path)) as fh:
        return fh.read()


def strip_comments(text):
    out, i, quote = [], 0, None
    while i < len(text):
        ch = text[i]
        if quote:
            out.append(ch)
            if ch == "\\" and i + 1 < len(text):
                out.append(text[i + 1])
                i += 2
                continue
            if ch == quote:
                quote = None
        elif ch in ("'", '"', "`"):
            quote = ch
            out.append(ch)
        elif text.startswith("--", i):
            end = text.find("\n", i)
            if end < 0:
                break
            i = end
            continue
        else:
            out.append(ch)
        i += 1
    return "".join(out)


def strip_strings(text):
    return re.sub(r"'(?:[^'\\]|\\.)*'", "''", text)


def split_statements(text):
    statements, buf, quote = [], [], None
    for ch in text:
        if quote:
            buf.append(ch)
            if ch == quote:
                quote = None
            continue
        if ch in ("'", '"', "`"):
            quote = ch
        elif ch == ";":
            if "".join(buf).strip():
                statements.append("".join(buf).strip())
            buf = []
            continue
        buf.append(ch)
    if "".join(buf).strip():
        statements.append("".join(buf).strip())
    return statements


def split_top_level(text, sep=","):
    parts, buf, depth, quote = [], [], 0, None
    for ch in text:
        if quote:
            buf.append(ch)
            if ch == quote:
                quote = None
            continue
        if ch in ("'", '"', "`"):
            quote = ch
        elif ch in "(<":
            depth += 1
        elif ch in ")>":
            depth -= 1
        if ch == sep and depth == 0:
            parts.append("".join(buf))
            buf = []
            continue
        buf.append(ch)
    if "".join(buf).strip():
        parts.append("".join(buf))
    return parts


def matching_paren(text, start):
    depth, quote = 0, None
    for idx in range(start, len(text)):
        ch = text[idx]
        if quote:
            if ch == quote:
                quote = None
            continue
        if ch in ("'", '"', "`"):
            quote = ch
        elif ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
            if depth == 0:
                return idx
    raise ValueError("unbalanced parenthesis")


def column_names(block):
    return [re.match(r"\s*`?(\w+)", part).group(1).lower() for part in split_top_level(block) if part.strip()]


def header_block(text):
    lines = []
    for line in text.splitlines():
        if line.startswith("--"):
            lines.append(line)
        elif line.strip():
            break
    return "\n".join(lines)


def documented_parameters(text):
    """Names listed in the 'Parameters' section of the header (lines '--   name   description')."""
    names, in_section = set(), False
    for line in header_block(text).splitlines():
        if re.match(r"^--\s*Parameters\b", line):
            in_section = True
            continue
        if in_section:
            m = re.match(r"^--\s{3}([a-z][a-z0-9_]*)\s{2,}\S", line)
            if m:
                names.add(m.group(1))
            elif not re.match(r"^--\s{4,}\S", line):
                in_section = False
    return names


def used_parameters(text):
    code = strip_comments(text)
    return set(re.findall(r"\$\{hivevar:(\w+)\}", code)) | set(re.findall(r"\$\{var:(\w+)\}", code))


def load_objects():
    """{fq_name: {"columns": [...], "partitions": [...], "kind": table|view}} from sql/ddl and sql/views."""
    objects = OrderedDict()
    ddl_files = []
    for root, _, files in os.walk(os.path.join(SQL_ROOT, "ddl")):
        ddl_files.extend(os.path.join(root, f) for f in files if f.endswith((".hql", ".sql")))
    for path in sorted(ddl_files):
        with open(path) as fh:
            statements = split_statements(strip_comments(fh.read()))
        for stmt in statements:
            m = re.match(r"CREATE\s+(?:EXTERNAL\s+)?TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?([\w.]+)\s*\(", stmt, re.I)
            if m:
                end = matching_paren(stmt, m.end() - 1)
                rest = stmt[end + 1:]
                parts = []
                pm = re.search(r"PARTITIONED\s+BY\s*\(", rest, re.I)
                if pm:
                    parts = column_names(rest[pm.end():matching_paren(rest, pm.end() - 1)])
                objects[m.group(1).lower()] = {"kind": "table", "partitions": parts,
                                               "columns": column_names(stmt[m.end():end])}
                continue
            m = re.match(r"ALTER\s+TABLE\s+([\w.]+)\s+ADD\s+COLUMNS\s*\(", stmt, re.I)
            if m and m.group(1).lower() in objects:
                objects[m.group(1).lower()]["columns"] += column_names(stmt[m.end():matching_paren(stmt, m.end() - 1)])
    for rel_path, view in VIEW_FILES.items():
        if not os.path.isfile(os.path.join(SQL_ROOT, rel_path)):
            continue
        for stmt in split_statements(strip_comments(read(rel_path))):
            m = re.match(r"CREATE\s+VIEW\s+(?:IF\s+NOT\s+EXISTS\s+)?([\w.]+)\s*\(", stmt, re.I)
            if m:
                end = matching_paren(stmt, m.end() - 1)
                objects[m.group(1).lower()] = {"kind": "view", "partitions": [], "file": rel_path,
                                               "columns": column_names(stmt[m.end():end]), "body": stmt[end + 1:]}
    return objects


@pytest.fixture(scope="module")
def objects():
    return load_objects()


def all_columns(obj):
    return obj["columns"] + obj["partitions"]


def referenced_objects(text):
    code = strip_strings(strip_comments(text))
    refs = set()
    for stmt in split_statements(code):
        for rx in OBJECT_PATTERNS:
            for m in rx.finditer(stmt):
                if TABLE_REF.fullmatch(m.group(1)):
                    refs.add(m.group(1).lower())
        refs |= {r.lower() for r in TABLE_REF.findall(stmt)}
    return refs


def alias_map(code):
    aliases = {}
    for m in re.finditer(r"\b(?:FROM|JOIN)\s+(synth_\w+\.\w+)\s+(?:AS\s+)?(\w+)", code, re.I):
        if m.group(2).upper() not in ("ON", "WHERE", "JOIN", "LEFT", "GROUP", "LATERAL"):
            aliases[m.group(2).lower()] = m.group(1).lower()
    return aliases


# ----------------------------------------------------------------------------------------------------------------
# references
# ----------------------------------------------------------------------------------------------------------------
def test_all_files_present():
    missing = [p for p in list(VIEW_FILES) + list(MAINTENANCE_FILES) if not os.path.isfile(os.path.join(SQL_ROOT, p))]
    assert not missing


def test_each_view_file_creates_its_view(objects):
    for rel_path, view in VIEW_FILES.items():
        text = strip_comments(read(rel_path))
        created = re.findall(r"CREATE\s+VIEW\s+(?:IF\s+NOT\s+EXISTS\s+)?([\w.]+)", text, re.I)
        assert [c.lower() for c in created] == [view], rel_path
        assert re.search(r"DROP\s+VIEW\s+IF\s+EXISTS\s+%s\s*;" % re.escape(view), text, re.I), rel_path
        assert objects[view]["columns"], "%s has no documented column list" % view
        assert "${" not in text, "views take no parameters: %s" % rel_path


def test_views_have_column_and_view_comments():
    for rel_path in VIEW_FILES:
        stmt = [s for s in split_statements(strip_comments(read(rel_path))) if re.match(r"CREATE\s+VIEW", s, re.I)][0]
        start = stmt.index("(")
        end = matching_paren(stmt, start)
        for part in split_top_level(stmt[start + 1:end]):
            assert re.search(r"\bCOMMENT\s+'[^']{5,}'", part), "%s: %s" % (rel_path, part.strip())
        # the view comment directly precedes AS, the dictionary generator relies on it
        assert re.match(r"\s*COMMENT\s+'[^']+'\s*AS\b", stmt[end + 1:], re.I), rel_path


def test_only_declared_objects_are_referenced(objects):
    unknown = set()
    for rel_path in list(VIEW_FILES) + list(MAINTENANCE_FILES):
        for ref in referenced_objects(read(rel_path)):
            if ref not in objects:
                unknown.add((rel_path, ref))
    assert unknown == TRACKED_RETIRED_REFERENCES


def test_view_column_references_resolve(objects):
    problems = []
    for rel_path, view in VIEW_FILES.items():
        code = strip_strings(strip_comments(objects[view]["body"]))
        aliases = alias_map(code)
        for alias, column in re.findall(r"\b([a-z_]\w*)\.([a-z_]\w*)\b", code, re.I):
            source = aliases.get(alias.lower())
            if source is None or alias.lower().startswith("synth_"):
                continue
            if column.lower() not in all_columns(objects[source]):
                problems.append("%s: %s.%s (%s)" % (rel_path, alias, column, source))
    assert not problems, "\n".join(problems)


def test_views_read_only_their_documented_sources(objects):
    expected = {
        "synth_core.v_sales_enriched": {"synth_core.fact_sales_line", "synth_core.dim_product", "synth_core.dim_store",
                                        "synth_core.dim_date", "synth_core.dim_promotion"},
        "synth_core.v_customer_current": {"synth_core.dim_customer"},
        "synth_core.v_product_current": {"synth_core.dim_product"},
        "synth_core.v_inventory_position_latest": {"synth_core.fact_inventory_daily", "synth_core.v_product_current",
                                                   "synth_core.dim_store"},
        "synth_features.v_customer_features_latest": {"synth_features.customer_rfm_daily",
                                                      "synth_features.customer_behavior_features",
                                                      "synth_features.customer_ltv_history"},
        "synth_mart.v_exec_kpi_latest": {"synth_mart.exec_kpi_dashboard"},
        "synth_mart.v_store_sales_wow": {"synth_mart.daily_store_sales"},
        "synth_audit.v_dq_failures_recent": {"synth_audit.dq_check_results"},
    }
    for view, sources in expected.items():
        body = strip_strings(objects[view]["body"])
        assert {r.lower() for r in TABLE_REF.findall(body)} == sources, view


# ----------------------------------------------------------------------------------------------------------------
# view contents
# ----------------------------------------------------------------------------------------------------------------
def test_v_sales_enriched_exposes_fact_and_enrichment_columns(objects):
    cols = objects["synth_core.v_sales_enriched"]["columns"]
    fact = objects["synth_core.fact_sales_line"]["columns"]
    assert cols[:len(fact)] == fact
    assert cols[len(fact)] == "sale_dt"
    for col in ("dept_cd", "category_cd", "subcategory_cd", "brand", "private_label_flag", "store_name",
                "store_format", "region_cd", "district_cd", "is_comparable", "fiscal_year", "fiscal_period",
                "fiscal_week", "fiscal_period_id", "week_start_date", "is_holiday", "promo_type"):
        assert col in cols, col
    body = objects["synth_core.v_sales_enriched"]["body"]
    assert re.search(r"LEFT\s+JOIN\s+synth_core\.dim_promotion", body, re.I)
    assert re.search(r"p\.product_sk\s*=\s*f\.product_sk", body, re.I), "hierarchy must be the version at sale time"


def test_current_views_filter_scd2_versions(objects):
    customer = objects["synth_core.v_customer_current"]["body"]
    assert re.search(r"is_current\s*=\s*true", customer, re.I)
    assert re.search(r"COALESCE\(c\.is_deleted,\s*false\)\s*=\s*false", customer, re.I)
    product = objects["synth_core.v_product_current"]["body"]
    assert re.search(r"is_current\s*=\s*true", product, re.I)
    assert objects["synth_core.v_customer_current"]["columns"] == objects["synth_core.dim_customer"]["columns"]
    assert objects["synth_core.v_product_current"]["columns"] == objects["synth_core.dim_product"]["columns"]


def test_v_customer_features_latest_covers_all_feature_columns(objects):
    cols = set(objects["synth_features.v_customer_features_latest"]["columns"])
    for table in ("customer_rfm_daily", "customer_behavior_features", "customer_ltv_history"):
        feature_cols = set(objects["synth_features." + table]["columns"]) - {"load_ts"}
        assert feature_cols <= cols, (table, sorted(feature_cols - cols))
    assert "snapshot_dt" in cols
    body = objects["synth_features.v_customer_features_latest"]["body"]
    assert len(re.findall(r"MAX\(snapshot_dt\)", body, re.I)) == 2
    assert re.search(r"MAX\(snapshot_month\)", body, re.I)
    assert re.search(r"LEFT\s+JOIN\s*\(", body, re.I), "LTV must stay optional"


def test_impala_views(objects):
    kpi = objects["synth_mart.v_exec_kpi_latest"]
    assert re.search(r"MAX\(report_dt\)", kpi["body"], re.I)
    assert "kpi_detail" not in kpi["columns"], "Impala cannot project complex types"
    wow = objects["synth_mart.v_store_sales_wow"]
    assert re.search(r"\bLAG\s*\(", wow["body"], re.I)
    assert {"week_start_dt", "net_amt", "prev_week_net_amt", "wow_growth_pct"} <= set(wow["columns"])
    assert "dim_date" not in wow["body"], "Impala 3.2 cannot read the DATE columns of dim_date"


def test_v_dq_failures_recent_window(objects):
    body = objects["synth_audit.v_dq_failures_recent"]["body"]
    assert re.search(r"status\s+IN\s*\(\s*'FAIL'\s*,\s*'ERROR'\s*\)", body, re.I)
    assert re.search(r"date_sub\(current_date,\s*7\)", body, re.I)


# ----------------------------------------------------------------------------------------------------------------
# maintenance scripts
# ----------------------------------------------------------------------------------------------------------------
@pytest.mark.parametrize("rel_path", MAINTENANCE_FILES)
def test_parameters_documented_in_header(rel_path):
    text = read(rel_path)
    assert re.search(r"RDE-\d{3,5}", header_block(text)), "change history missing"
    used, documented = used_parameters(text), documented_parameters(text)
    assert used == documented, "used=%s documented=%s" % (sorted(used), sorted(documented))
    code = strip_comments(text)
    if rel_path.endswith(".hql"):
        assert not re.search(r"\$\{(?!hivevar:)", code), "beeline files use hivevar parameters only"
    else:
        assert not re.search(r"\$\{(?!var:)", code), "impala-shell files use var parameters only"


def test_msck_covers_every_raw_table(objects):
    code = strip_comments(read("maintenance/msck_repair_raw.hql"))
    repaired = set(t.lower() for t in re.findall(r"MSCK\s+REPAIR\s+TABLE\s+([\w.]+)", code, re.I))
    raw = {n for n, o in objects.items() if n.startswith("synth_raw.") and o["kind"] == "table"}
    assert repaired | {"synth_raw.clickstream_events_raw"} == raw
    hours = re.findall(r"ingest_hour='(\d{2})'", code)
    assert hours == ["%02d" % h for h in range(24)]


def test_partition_specs_use_partition_columns(objects):
    problems = []
    for rel_path in MAINTENANCE_FILES:
        code = strip_comments(read(rel_path))
        for stmt in split_statements(code):
            m = re.match(r"(?:ALTER\s+TABLE|INSERT\s+OVERWRITE\s+TABLE|REFRESH|SHOW\s+PARTITIONS)\s+([\w.]+)", stmt, re.I)
            if not m or m.group(1).lower() not in objects:
                continue
            parts = objects[m.group(1).lower()]["partitions"]
            for spec in re.findall(r"PARTITION\s*\(([^)]*)\)", stmt, re.I):
                for col in re.findall(r"(\w+)\s*(?:<=|>=|<|>|=)", strip_strings(spec)):
                    if col.lower() not in parts:
                        problems.append("%s: %s on %s" % (rel_path, col, m.group(1)))
    assert not problems, "\n".join(problems)


def test_drop_expired_partitions_skips_full_history_tables():
    code = strip_comments(read("maintenance/drop_expired_partitions.hql"))
    for table in ("synth_stage.stg_price_history", "synth_stage.stg_fx_rates"):
        assert not re.search(r"ALTER\s+TABLE\s+%s\b" % re.escape(table), code, re.I), table
    assert re.search(r"DROP\s+IF\s+EXISTS\s+PARTITION", code, re.I)


def test_compact_small_files_rewrites_same_partition_with_ddl_columns(objects):
    code = strip_comments(read("maintenance/compact_small_files.hql"))
    assert re.search(r"SET\s+hive\.merge\.mapfiles\s*=\s*true", code, re.I)
    assert re.search(r"SET\s+hive\.merge\.smallfiles\.avgsize", code, re.I)
    inserts = 0
    for stmt in split_statements(code):
        m = re.match(r"INSERT\s+OVERWRITE\s+TABLE\s+([\w.]+)\s+PARTITION\s*\((\w+)\s*=", stmt, re.I)
        if not m:
            continue
        inserts += 1
        target, part_col = m.group(1).lower(), m.group(2).lower()
        select = re.search(r"\bSELECT\b(.*?)\bFROM\s+([\w.]+)\s+WHERE\s+(\w+)\s*=", stmt, re.I | re.S)
        assert select.group(2).lower() == target, "compaction must read the partition it overwrites"
        assert select.group(3).lower() == part_col
        assert column_names(select.group(1)) == objects[target]["columns"], target
    assert inserts >= 5


def test_audit_purge_uses_acid_dml():
    code = strip_comments(read("maintenance/audit_retention_purge.hql"))
    assert re.search(r"SET\s+hive\.txn\.manager\s*=\s*org\.apache\.hadoop\.hive\.ql\.lockmgr\.DbTxnManager", code)
    assert re.search(r"SET\s+hive\.support\.concurrency\s*=\s*true", code)
    assert re.search(r"^UPDATE\s+synth_audit\.sla_breach_log\s+SET\b", code, re.M)
    assert len(re.findall(r"^DELETE\s+FROM\s+synth_audit\.sla_breach_log\b", code, re.M)) >= 1
    # close before delete, an open breach must not disappear without a ticket trail
    assert code.index("UPDATE synth_audit.sla_breach_log") < code.index("DELETE FROM synth_audit.sla_breach_log")


def test_impala_maintenance_statements():
    stats = strip_comments(read("maintenance/compute_stats_impala.sql"))
    assert re.search(r"COMPUTE\s+INCREMENTAL\s+STATS\s+synth_mart\.daily_store_sales", stats, re.I)
    assert re.search(r"ALTER\s+TABLE\s+[\w.]+\s+SET\s+CACHED\s+IN\s+'mart_pool'", stats, re.I)
    refresh = strip_comments(read("maintenance/invalidate_refresh_impala.sql"))
    assert re.search(r"INVALIDATE\s+METADATA\s+synth_core\.v_inventory_position_latest", refresh, re.I)
    assert re.search(r"^REFRESH\s+synth_core\.fact_sales_line\s*;", refresh, re.I | re.M)
    for text in (stats, refresh):
        assert "sla_breach_log" not in text, "Impala does not read the ACID audit table"


def test_rebuild_dim_date_matches_ddl(objects):
    code = strip_comments(read("maintenance/rebuild_dim_date.hql"))
    assert re.search(r"posexplode\(\s*split\(\s*space\(", code, re.I)
    stmt = [s for s in split_statements(code) if re.match(r"INSERT\s+OVERWRITE\s+TABLE\s+synth_core\.dim_date", s, re.I)][0]
    select_list = stmt[:re.search(r"^FROM\b", stmt, re.M).start()]
    aliases = re.findall(r"\bAS\s+(\w+),?\s*$", select_list, re.M)
    assert aliases == objects["synth_core.dim_date"]["columns"]


def test_hive_maintenance_renders_with_sql_runner():
    pytest.importorskip("store_analytics")
    sql_runner = pytest.importorskip("store_analytics.common.sql_runner")
    sample = {"ingest_dt": "2024-01-15", "raw_cutoff_dt": "2022-12-11", "stage_cutoff_dt": "2023-09-17",
              "core_cutoff_dt": "2017-01-16", "snapshot_cutoff_dt": "2022-12-11", "period_cutoff_id": "FY2016P12",
              "month_cutoff": "2017-01", "compact_dt": "2024-01-14", "run_dt": "2024-02-04",
              "audit_cutoff_dt": "2022-02-05", "info_cutoff_dt": "2023-11-06", "auto_close_before_dt": "2024-01-05",
              "start_dt": "2015-01-01", "end_dt": "2030-12-31"}
    for rel_path in MAINTENANCE_FILES:
        if not rel_path.endswith(".hql"):
            continue
        text = read(rel_path)
        params = {k: v for k, v in sample.items() if k in used_parameters(text)}
        rendered = sql_runner.render_sql(text, params)
        assert "${hivevar:" not in strip_comments(rendered), rel_path
        statements = sql_runner.split_statements(rendered)
        assert statements and all(s.strip() for s in statements), rel_path
