import importlib
import os

import yaml


def _package_dir(pkg):
    if hasattr(pkg, "__file__"):
        return os.path.dirname(os.path.abspath(pkg.__file__))
    if isinstance(pkg, str) and os.path.isdir(pkg):
        return pkg
    mod = importlib.import_module(pkg)
    return os.path.dirname(os.path.abspath(mod.__file__))


def get_config(pkg, filename):
    """Loads a yml file that ships inside a package (or a directory)."""
    path = os.path.join(_package_dir(pkg), filename)
    with open(path) as fh:
        return yaml.safe_load(fh) or {}


def get_schema(pkg, filename):
    """Loads a schema yml (databases + tables with fields/partitions) for apply_hive and the writers."""
    cfg = get_config(pkg, filename)
    cfg.setdefault("databases", [])
    cfg.setdefault("tables", [])
    return cfg


def find_table(schema_config, database, table):
    for t in schema_config.get("tables", []):
        if t.get("name") == table and t.get("database", database) == database:
            return t
    raise KeyError("%s.%s not in schema config" % (database, table))
