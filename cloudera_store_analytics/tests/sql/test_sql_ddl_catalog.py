"""Static checks of the Hive DDL under ``sql/ddl``.

The DDL is the source of the data dictionary (column comments) and has to stay in line with
``store_analytics.common.schema_registry`` (Spark schemas used by the jobs and tests) and
``store_analytics.common.table_registry`` (partitioning / bucketing metadata used by the purge and
compaction jobs).  Nothing here needs Hive: the files are parsed with a small quote-aware splitter.

Schema changes are expected to be folded into the CREATE statement.  ALTER statements in the DDL files
may only append columns (ADD COLUMNS, the way Hive applies them), re-document a column (CHANGE with
the same name and type) or touch table properties.
"""
import os
import re
from collections import OrderedDict

import pytest

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
DDL_ROOT = os.path.join(REPO_ROOT, "sql", "ddl")

DDL_FILES = OrderedDict([
    ("000_create_databases.hql", ()),
    ("raw/010_raw_pos_ecom.hql", ("pos_transactions_raw", "pos_line_items_raw", "ecom_orders_raw")),
    ("raw/020_raw_customer_digital.hql", ("customer_master_raw", "loyalty_events_raw", "clickstream_events_raw")),
    ("raw/030_raw_merchandising.hql", ("product_catalog_raw", "price_history_raw", "promotions_raw")),
    ("raw/040_raw_supply_chain.hql", ("inventory_snapshot_raw", "shipments_raw", "returns_raw")),
    ("stage/100_stage_sales_digital.hql", ("stg_pos_transactions", "stg_pos_line_items", "stg_ecom_orders",
                                           "stg_clickstream_events", "stg_returns")),
    ("stage/110_stage_customer_merch_supply.hql", ("stg_customer_cdc", "stg_loyalty_events", "stg_product",
                                                   "stg_price_history", "stg_promotions", "stg_inventory_snapshot",
                                                   "stg_shipments", "stg_store", "stg_fx_rates")),
    ("core/200_core_dimensions.hql", ("dim_date", "dim_store", "dim_product", "dim_customer", "dim_supplier",
                                      "dim_promotion")),
    ("core/210_core_facts.hql", ("fact_sales_line", "fact_sales_txn", "fact_returns", "fact_inventory_daily",
                                 "fact_loyalty_ledger", "fact_web_sessions", "bridge_price_promo_daily")),
    ("features/300_feature_tables.hql", ("customer_rfm_daily", "customer_behavior_features", "customer_ltv_history",
                                         "product_demand_features", "store_performance_features",
                                         "basket_affinity_pairs", "price_elasticity_features")),
    ("mart/400_mart_tables.hql", ("daily_store_sales", "weekly_category_performance", "customer_360",
                                  "customer_model_scores", "demand_forecast", "promo_effectiveness",
                                  "inventory_health", "margin_summary", "market_basket_recommendations",
                                  "exec_kpi_dashboard")),
    ("audit/500_audit_tables.hql", ("job_run_log", "dq_check_results", "row_count_reconciliation",
                                    "sla_breach_log")),
])
LAYER_DB = {"raw": "synth_raw", "stage": "synth_stage", "core": "synth_core", "features": "synth_features",
            "mart": "synth_mart", "audit": "synth_audit"}
LAYER_COUNTS = {"synth_raw": 12, "synth_stage": 14, "synth_core": 13, "synth_features": 7, "synth_mart": 10,
                "synth_audit": 4}

EXPECTED_PARTITIONS = {
    "synth_raw.pos_transactions_raw": ["ingest_dt"], "synth_raw.pos_line_items_raw": ["ingest_dt"],
    "synth_raw.ecom_orders_raw": ["ingest_dt"], "synth_raw.clickstream_events_raw": ["ingest_dt", "ingest_hour"],
    "synth_raw.customer_master_raw": ["ingest_dt"], "synth_raw.loyalty_events_raw": ["ingest_dt"],
    "synth_raw.product_catalog_raw": ["ingest_dt"], "synth_raw.price_history_raw": ["ingest_dt"],
    "synth_raw.inventory_snapshot_raw": ["snapshot_dt"], "synth_raw.shipments_raw": ["ingest_dt"],
    "synth_raw.promotions_raw": ["ingest_dt"], "synth_raw.returns_raw": ["ingest_dt"],
    "synth_stage.stg_pos_transactions": ["business_dt"], "synth_stage.stg_pos_line_items": ["business_dt"],
    "synth_stage.stg_ecom_orders": ["order_dt"], "synth_stage.stg_clickstream_events": ["event_dt"],
    "synth_stage.stg_customer_cdc": ["ingest_dt"], "synth_stage.stg_loyalty_events": ["event_dt"],
    "synth_stage.stg_product": [], "synth_stage.stg_price_history": ["ingest_dt"],
    "synth_stage.stg_inventory_snapshot": ["snapshot_dt"], "synth_stage.stg_shipments": ["ship_dt"],
    "synth_stage.stg_promotions": [], "synth_stage.stg_returns": ["return_dt"], "synth_stage.stg_store": [],
    "synth_stage.stg_fx_rates": ["rate_dt"],
    "synth_core.dim_date": [], "synth_core.dim_store": [], "synth_core.dim_product": [],
    "synth_core.dim_customer": [], "synth_core.dim_supplier": [], "synth_core.dim_promotion": [],
    "synth_core.fact_sales_line": ["sale_dt"], "synth_core.fact_sales_txn": ["sale_dt"],
    "synth_core.fact_returns": ["return_dt"], "synth_core.fact_inventory_daily": ["snapshot_dt"],
    "synth_core.fact_loyalty_ledger": ["event_dt"], "synth_core.fact_web_sessions": ["session_dt"],
    "synth_core.bridge_price_promo_daily": ["calendar_dt"],
    "synth_features.customer_rfm_daily": ["snapshot_dt"], "synth_features.customer_behavior_features": ["snapshot_dt"],
    "synth_features.customer_ltv_history": ["snapshot_month"], "synth_features.product_demand_features": ["week_start_dt"],
    "synth_features.store_performance_features": ["fiscal_period_id"], "synth_features.basket_affinity_pairs": ["period_id"],
    "synth_features.price_elasticity_features": ["as_of_week"],
    "synth_mart.daily_store_sales": ["sale_dt"], "synth_mart.weekly_category_performance": ["week_start_dt"],
    "synth_mart.customer_360": ["snapshot_dt"], "synth_mart.customer_model_scores": ["score_dt", "model_family"],
    "synth_mart.demand_forecast": ["forecast_run_dt"], "synth_mart.promo_effectiveness": ["promo_end_month"],
    "synth_mart.inventory_health": ["snapshot_dt"], "synth_mart.margin_summary": ["fiscal_period_id"],
    "synth_mart.market_basket_recommendations": ["period_id"], "synth_mart.exec_kpi_dashboard": ["report_dt"],
    "synth_audit.job_run_log": ["run_dt"], "synth_audit.dq_check_results": ["check_dt"],
    "synth_audit.row_count_reconciliation": ["business_dt"], "synth_audit.sla_breach_log": ["sla_dt"],
}
# (bucket columns, sort columns, number of buckets)
EXPECTED_BUCKETS = {
    "synth_core.dim_customer": (["loyalty_id"], ["loyalty_id"], 64),
    "synth_features.customer_rfm_daily": (["customer_sk"], [], 32),
    "synth_features.basket_affinity_pairs": (["antecedent_sku"], [], 256),
    "synth_audit.sla_breach_log": (["breach_id"], [], 4),
}
RAW_DIRS = {
    "pos_transactions_raw": "pos_transactions", "pos_line_items_raw": "pos_line_items", "ecom_orders_raw": "ecom_orders",
    "clickstream_events_raw": "clickstream", "customer_master_raw": "customer_master",
    "loyalty_events_raw": "loyalty_events", "product_catalog_raw": "product_catalog",
    "price_history_raw": "price_history", "inventory_snapshot_raw": "inventory_snapshot", "shipments_raw": "shipments",
    "promotions_raw": "promotions", "returns_raw": "returns",
}
RAW_WITH_HEADER = {"pos_transactions_raw", "pos_line_items_raw", "customer_master_raw", "product_catalog_raw",
                   "price_history_raw", "shipments_raw", "returns_raw"}
JSON_SERDE = "org.apache.hive.hcatalog.data.JsonSerDe"
INVENTORY_REGEX = "^(.{5})(.{10})(.{7})(.{7})(.{7})(.{7})(.{7})(.{19})(.{5})$"
TYPE_SYNONYMS = {"INTEGER": "INT", "LONG": "BIGINT", "SHORT": "SMALLINT", "BYTE": "TINYINT", "DEC": "DECIMAL"}


# ----------------------------------------------------------------------------------------------------------------
# parsing helpers
# ----------------------------------------------------------------------------------------------------------------
def strip_comments(text):
    """Drop -- comments outside quoted strings, keep line breaks."""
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


def split_statements(text):
    statements, buf, quote, i = [], [], None, 0
    while i < len(text):
        ch = text[i]
        if quote:
            buf.append(ch)
            if ch == "\\" and i + 1 < len(text):
                buf.append(text[i + 1])
                i += 2
                continue
            if ch == quote:
                quote = None
        elif ch in ("'", '"', "`"):
            quote = ch
            buf.append(ch)
        elif ch == ";":
            stmt = "".join(buf).strip()
            if stmt:
                statements.append(stmt)
            buf = []
        else:
            buf.append(ch)
        i += 1
    tail = "".join(buf).strip()
    if tail:
        statements.append(tail)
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
    raise ValueError("unbalanced parenthesis at %d" % start)


def normalize_type(type_text):
    t = re.sub(r"\s+", "", type_text.upper())
    for alias, canonical in TYPE_SYNONYMS.items():
        t = re.sub(r"\b%s\b" % alias, canonical, t)
    return t


COLUMN_RE = re.compile(r"^\s*`?(\w+)`?\s+(.+?)(?:\s+COMMENT\s+'([^']*)')?\s*$", re.S | re.I)


def parse_columns(block):
    columns = []
    for part in split_top_level(block):
        if not part.strip():
            continue
        m = COLUMN_RE.match(part)
        assert m, "cannot parse column definition: %r" % part.strip()
        columns.append({"name": m.group(1).lower(), "type": normalize_type(m.group(2)), "comment": m.group(3) or ""})
    return columns


def parse_properties(block):
    return dict(re.findall(r"'([^']+)'\s*=\s*'((?:[^'\\]|\\.)*)'", block))


def parse_create_table(stmt, rel_path):
    m = re.match(r"CREATE\s+(EXTERNAL\s+)?TABLE\s+(IF\s+NOT\s+EXISTS\s+)?([\w.]+)\s*\(", stmt, re.I)
    start = m.end() - 1
    end = matching_paren(stmt, start)
    rest = stmt[end + 1:]
    table = {
        "name": m.group(3).lower(), "file": rel_path, "external": bool(m.group(1)),
        "if_not_exists": bool(m.group(2)), "columns": parse_columns(stmt[start + 1:end]),
        "partitions": [], "buckets": None, "serde": None, "serde_properties": {}, "field_delimiter": None,
        "stored_as": None, "location": None, "properties": {}, "comment": None,
    }
    com = re.match(r"\s*COMMENT\s+'([^']*)'", rest, re.I)
    if com:
        table["comment"] = com.group(1)
    pm = re.search(r"PARTITIONED\s+BY\s*\(", rest, re.I)
    if pm:
        table["partitions"] = parse_columns(rest[pm.end():matching_paren(rest, pm.end() - 1)])
    bm = re.search(r"CLUSTERED\s+BY\s*\(([^)]*)\)(?:\s*SORTED\s+BY\s*\(([^)]*)\))?\s*INTO\s+(\d+)\s+BUCKETS", rest, re.I)
    if bm:
        table["buckets"] = ([c.strip().lower() for c in bm.group(1).split(",")],
                            [c.strip().split()[0].lower() for c in (bm.group(2) or "").split(",") if c.strip()],
                            int(bm.group(3)))
    sm = re.search(r"ROW\s+FORMAT\s+SERDE\s+'([^']+)'", rest, re.I)
    if sm:
        table["serde"] = sm.group(1)
    spm = re.search(r"WITH\s+SERDEPROPERTIES\s*\(", rest, re.I)
    if spm:
        table["serde_properties"] = parse_properties(rest[spm.end():matching_paren(rest, spm.end() - 1)])
    fm = re.search(r"FIELDS\s+TERMINATED\s+BY\s+'([^']+)'", rest, re.I)
    if fm:
        table["field_delimiter"] = fm.group(1)
    stm = re.search(r"STORED\s+AS\s+(\w+)", rest, re.I)
    if stm:
        table["stored_as"] = stm.group(1).upper()
    lm = re.search(r"LOCATION\s+'([^']+)'", rest, re.I)
    if lm:
        table["location"] = lm.group(1)
    tm = re.search(r"TBLPROPERTIES\s*\(", rest, re.I)
    if tm:
        table["properties"] = parse_properties(rest[tm.end():matching_paren(rest, tm.end() - 1)])
    return table


def load_catalog():
    """Return (tables, alters, databases, raw texts) with ALTER statements applied like Hive does."""
    tables, alters, databases, texts = OrderedDict(), [], [], {}
    for rel_path in DDL_FILES:
        with open(os.path.join(DDL_ROOT, rel_path)) as fh:
            raw = fh.read()
        texts[rel_path] = raw
        for stmt in split_statements(strip_comments(raw)):
            if re.match(r"CREATE\s+(EXTERNAL\s+)?TABLE\b", stmt, re.I):
                table = parse_create_table(stmt, rel_path)
                assert table["name"] not in tables, "%s declared twice" % table["name"]
                tables[table["name"]] = table
            elif re.match(r"CREATE\s+DATABASE\b", stmt, re.I):
                databases.append(re.match(r"CREATE\s+DATABASE\s+(?:IF\s+NOT\s+EXISTS\s+)?(\w+)", stmt, re.I).group(1))
            elif re.match(r"ALTER\s+TABLE\b", stmt, re.I):
                alters.append((rel_path, stmt))
    for rel_path, stmt in alters:
        name = re.match(r"ALTER\s+TABLE\s+([\w.]+)", stmt, re.I).group(1).lower()
        add = re.match(r"ALTER\s+TABLE\s+[\w.]+\s+ADD\s+COLUMNS\s*\(", stmt, re.I)
        change = re.match(r"ALTER\s+TABLE\s+[\w.]+\s+CHANGE\s+(?:COLUMN\s+)?(\w+)\s+(\w+)\s+(\S+)\s+COMMENT\s+'([^']*)'",
                          stmt, re.I)
        if name in tables and add:
            block = stmt[add.end():matching_paren(stmt, add.end() - 1)]
            tables[name]["columns"].extend(parse_columns(block))
        elif name in tables and change:
            for col in tables[name]["columns"]:
                if col["name"] == change.group(1).lower():
                    col["comment"] = change.group(4)
    return tables, alters, databases, texts


@pytest.fixture(scope="module")
def catalog():
    return load_catalog()


@pytest.fixture(scope="module")
def tables(catalog):
    return catalog[0]


def registry_columns(schema_text):
    columns = []
    for part in split_top_level(schema_text or ""):
        if part.strip():
            name, type_text = part.strip().split(None, 1)
            columns.append((name.strip("`").lower(), normalize_type(type_text)))
    return columns


def import_registry(module_name):
    pytest.importorskip("store_analytics")
    return pytest.importorskip(module_name)


# ----------------------------------------------------------------------------------------------------------------
# catalog shape
# ----------------------------------------------------------------------------------------------------------------
def test_all_ddl_files_present():
    missing = [p for p in DDL_FILES if not os.path.isfile(os.path.join(DDL_ROOT, p))]
    assert not missing


def test_catalog_has_sixty_tables_split_by_layer(tables):
    assert len(tables) == 60
    per_layer = {}
    for name in tables:
        per_layer[name.split(".")[0]] = per_layer.get(name.split(".")[0], 0) + 1
    assert per_layer == LAYER_COUNTS
    assert set(tables) == set(EXPECTED_PARTITIONS)


def test_each_file_declares_exactly_its_tables(tables):
    for rel_path, expected in DDL_FILES.items():
        declared = sorted(t["name"] for t in tables.values() if t["file"] == rel_path)
        if expected:
            db = LAYER_DB[rel_path.split("/")[0]]
            assert declared == sorted("%s.%s" % (db, t) for t in expected), rel_path


def test_databases_created_once(catalog):
    assert sorted(catalog[2]) == sorted(LAYER_DB.values())


def test_create_statements_are_idempotent_and_qualified(tables):
    for name, table in tables.items():
        assert table["if_not_exists"], name
        assert "." in name


def test_layer_files_switch_database_and_carry_change_history(catalog):
    texts = catalog[3]
    for rel_path, raw in texts.items():
        assert re.search(r"RDE-\d{3,5}", raw), "%s has no change history" % rel_path
        assert "${" not in raw, "%s uses variables, DDL must run without hivevars" % rel_path
        if rel_path != "000_create_databases.hql":
            db = LAYER_DB[rel_path.split("/")[0]]
            assert re.search(r"^USE\s+%s\s*;" % db, raw, re.M), rel_path


# ----------------------------------------------------------------------------------------------------------------
# documentation (the data dictionary is generated from these comments)
# ----------------------------------------------------------------------------------------------------------------
def test_every_table_and_column_has_a_comment(tables):
    undocumented = []
    for name, table in tables.items():
        if not (table["comment"] or "").strip():
            undocumented.append(name)
        for col in table["columns"] + table["partitions"]:
            if len(col["comment"].strip()) < 8:
                undocumented.append("%s.%s" % (name, col["name"]))
    assert not undocumented


def test_column_names_unique_and_snake_case(tables):
    for name, table in tables.items():
        names = [c["name"] for c in table["columns"]] + [c["name"] for c in table["partitions"]]
        assert len(names) == len(set(names)), name
        assert all(re.match(r"^[a-z][a-z0-9_]*$", n) for n in names), name


def test_every_table_has_tblproperties(tables):
    assert [n for n, t in tables.items() if not t["properties"]] == []


# ----------------------------------------------------------------------------------------------------------------
# partitions, buckets, storage
# ----------------------------------------------------------------------------------------------------------------
def test_partition_columns(tables):
    for name, expected in EXPECTED_PARTITIONS.items():
        partitions = tables[name]["partitions"]
        assert [c["name"] for c in partitions] == expected, name
        assert all(c["type"] == "STRING" for c in partitions), name


def test_bucketing(tables):
    bucketed = {n: t["buckets"] for n, t in tables.items() if t["buckets"]}
    assert bucketed == EXPECTED_BUCKETS


@pytest.mark.parametrize("name", sorted(EXPECTED_PARTITIONS))
def test_storage_conventions(tables, name):
    table = tables[name]
    db, short = name.split(".")
    props = table["properties"]
    if db == "synth_raw":
        assert table["external"]
        assert table["location"] == "/data/synthmart/raw/" + RAW_DIRS[short]
        assert ("skip.header.line.count" in props) == (short in RAW_WITH_HEADER)
        if short in RAW_WITH_HEADER:
            assert props["skip.header.line.count"] == "1"
    elif db in ("synth_stage", "synth_mart"):
        assert not table["external"] and table["location"] is None
        assert table["stored_as"] == "PARQUET" and props.get("parquet.compression") == "SNAPPY"
    elif db in ("synth_core", "synth_features"):
        layer = "core" if db == "synth_core" else "features"
        assert table["external"]
        assert table["location"] == "/data/synthmart/warehouse/%s/%s" % (layer, short)
        assert table["stored_as"] == "PARQUET" and props.get("parquet.compression") == "SNAPPY"
    elif short == "sla_breach_log":
        assert not table["external"] and table["location"] is None
        assert table["stored_as"] == "ORC" and props.get("transactional") == "true"
    else:
        assert table["external"] and table["location"] == "/data/synthmart/audit/" + short
        assert table["stored_as"] == "PARQUET" and props.get("parquet.compression") == "SNAPPY"
    assert not (table["location"] or "").startswith("hdfs://"), "locations must stay cluster independent"


def test_raw_formats_and_serdes(tables):
    def raw(short):
        return tables["synth_raw." + short]

    for short in ("ecom_orders_raw", "clickstream_events_raw", "promotions_raw"):
        assert raw(short)["serde"] == JSON_SERDE, short
    for short in ("pos_transactions_raw", "pos_line_items_raw", "customer_master_raw", "returns_raw"):
        assert raw(short)["field_delimiter"] == "|" and raw(short)["stored_as"] == "TEXTFILE", short
    for short in ("price_history_raw", "shipments_raw"):
        assert raw(short)["field_delimiter"] == ",", short
    csv = raw("product_catalog_raw")
    assert csv["serde"] == "org.apache.hadoop.hive.serde2.OpenCSVSerde"
    assert csv["serde_properties"]["separatorChar"] == "," and csv["serde_properties"]["quoteChar"] == '"'
    inv = raw("inventory_snapshot_raw")
    assert inv["serde"] == "org.apache.hadoop.hive.serde2.RegexSerDe"
    assert inv["serde_properties"]["input.regex"] == INVENTORY_REGEX
    widths = [int(w) for w in re.findall(r"\{(\d+)\}", INVENTORY_REGEX)]
    assert sum(widths) == 74 and len(widths) == len(inv["columns"])
    avro = raw("loyalty_events_raw")
    assert avro["stored_as"] == "AVRO"
    assert avro["properties"]["avro.schema.url"].endswith("/apps/synthmart/schemas/loyalty_event.avsc")
    # RegexSerDe and OpenCSVSerde hand every column over as text
    for short in ("inventory_snapshot_raw", "product_catalog_raw"):
        assert {c["type"] for c in raw(short)["columns"]} == {"STRING"}, short


def test_alter_statements_keep_the_create_schema(catalog):
    tables, alters = catalog[0], catalog[1]
    for rel_path, stmt in alters:
        name = re.match(r"ALTER\s+TABLE\s+([\w.]+)", stmt, re.I).group(1).lower()
        assert name in tables, "%s alters unknown table %s" % (rel_path, name)
        assert tables[name]["file"] == rel_path, "%s altered outside its own DDL file" % name
        assert not re.search(r"\bREPLACE\s+COLUMNS\b", stmt, re.I), stmt
        change = re.match(r"ALTER\s+TABLE\s+[\w.]+\s+CHANGE\s+(?:COLUMN\s+)?(\w+)\s+(\w+)\s+(\S+)", stmt, re.I)
        if change:
            old, new, type_text = change.groups()
            assert old == new, "renames must go into the CREATE statement: %s" % stmt
            current = {c["name"]: c["type"] for c in tables[name]["columns"]}
            assert current[old.lower()] == normalize_type(type_text), stmt
        if re.search(r"\bADD\s+COLUMNS\b", stmt, re.I):
            assert re.search(r"\bCASCADE\s*$", stmt, re.I), "partitioned tables need CASCADE: %s" % stmt


# ----------------------------------------------------------------------------------------------------------------
# registries
# ----------------------------------------------------------------------------------------------------------------
def test_columns_match_schema_registry(tables):
    registry = import_registry("store_analytics.common.schema_registry")
    schemas = getattr(registry, "TABLE_SCHEMAS", None)
    if not schemas:
        pytest.skip("schema_registry.TABLE_SCHEMAS not available")
    assert set(schemas) == set(tables)
    mismatches = []
    for name, table in tables.items():
        ddl = [(c["name"], c["type"]) for c in table["columns"]]
        reg = registry_columns(schemas[name])
        if ddl != reg:
            diff = [(i, a, b) for i, (a, b) in enumerate(zip(ddl, reg)) if a != b][:3]
            mismatches.append("%s ddl=%d registry=%d %s" % (name, len(ddl), len(reg), diff))
    assert not mismatches, "\n".join(mismatches)


def test_partitions_match_schema_registry(tables):
    registry = import_registry("store_analytics.common.schema_registry")
    partitions = getattr(registry, "PARTITION_SCHEMAS", None)
    if partitions is None:
        pytest.skip("schema_registry.PARTITION_SCHEMAS not available")
    for name, table in tables.items():
        assert [(c["name"], c["type"]) for c in table["partitions"]] == registry_columns(partitions.get(name, "")), name


def test_layout_matches_table_registry(tables):
    registry = import_registry("store_analytics.common.table_registry")
    metadata = getattr(registry, "TABLE_METADATA", None)
    if not metadata:
        pytest.skip("table_registry.TABLE_METADATA not available")
    for name, table in tables.items():
        meta = metadata.get(name)
        assert meta is not None, "%s missing from TABLE_METADATA" % name
        if "partition_cols" in meta:
            assert list(meta["partition_cols"]) == [c["name"] for c in table["partitions"]], name
        if "external" in meta:
            assert bool(meta["external"]) == table["external"], name
        if meta.get("num_buckets") or table["buckets"]:
            cols, _, buckets = table["buckets"]
            assert int(meta.get("num_buckets") or 0) == buckets, name
            assert list(meta.get("bucket_cols") or ()) == cols, name
