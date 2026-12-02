"""Registers table schemas for jobs before they write (stub; prints only).

Two call styles exist in the repo:
    apply_hive(spark, database, tables)            # older jobs, DDL by table name
    apply_hive(schema_config, env)                 # newer jobs, schema yml loaded with lakeio.config.get_schema
"""
import os

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
DDL_DIR = os.path.join(REPO_ROOT, "src", "synthmart", "retention_model")


def _apply_schema_config(schema_config, env, dry_run):
    tables = schema_config.get("tables", []) if isinstance(schema_config, dict) else []
    for t in tables:
        db = t.get("database", "default")
        if env == "dr" and db.startswith("synth_mart"):
            db = db.replace("synth_mart", "synth_sandbox")
        print("apply_hive: CREATE %sTABLE IF NOT EXISTS %s.%s (%d fields) LOCATION %s [env=%s dry_run=%s]" % (
            "EXTERNAL " if str(t.get("external", "false")).lower() == "true" else "", db, t.get("name"),
            len(t.get("fields", [])), t.get("location"), env, dry_run))
    return len(tables)


def apply_hive(spark=None, database=None, tables=None, ddl_dir=DDL_DIR, dry_run=None):
    if dry_run is None:
        dry_run = os.getenv("DRY_RUN", "1") != "0"
    # newer style: apply_hive(schema_config, env)
    if isinstance(spark, dict):
        return _apply_schema_config(spark, database or "dev", dry_run)
    # Grabbing the list of tables to register
    tables = tables or []
    for tbl in tables:
        print("apply_hive: would register %s.%s using schemas in %s (dry_run=%s)" % (database, tbl, ddl_dir, dry_run))
    return len(tables)
