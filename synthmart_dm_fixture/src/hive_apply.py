"""Registers table schemas for jobs before they write (stub; prints only)."""
import os

DDL_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "sql", "ddl")


def apply_hive(spark=None, database=None, tables=None, ddl_dir=DDL_DIR, dry_run=None):
    # Grabbing the list of tables to register
    tables = tables or []
    if dry_run is None:
        dry_run = os.getenv("DRY_RUN", "1") != "0"
    for tbl in tables:
        print("apply_hive: would register %s.%s using DDL in %s (dry_run=%s)" % (database, tbl, ddl_dir, dry_run))
    return len(tables)
