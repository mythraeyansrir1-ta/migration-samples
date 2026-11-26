"""Render the SQL files under sql/ with ${var} / ${hivevar:var} substitution."""

import os
import re

from synthmart.common.config import REPO_ROOT

SQL_ROOT = os.path.join(REPO_ROOT, "sql")
_VAR = re.compile(r"\$\{(?:hivevar:|hiveconf:|var:)?([A-Za-z0-9_]+)\}")


def render(text, variables):
    missing = sorted({m.group(1) for m in _VAR.finditer(text)} - set(variables))
    if missing:
        raise KeyError("unbound SQL variables: %s" % ", ".join(missing))
    return _VAR.sub(lambda m: str(variables[m.group(1)]), text)


def load_sql(relative_path):
    with open(os.path.join(SQL_ROOT, relative_path)) as fh:
        return fh.read()


def split_statements(text):
    """Split on ';' at end of line, dropping comment-only chunks and SET lines."""
    out = []
    for chunk in re.split(r";\s*(?:\n|$)", text):
        lines = [l for l in chunk.splitlines() if l.strip() and not l.strip().startswith("--")]
        if not lines:
            continue
        stmt = "\n".join(lines).strip()
        if stmt.upper().startswith(("SET ", "ADD JAR")):
            continue
        out.append(stmt)
    return out


def render_file(relative_path, variables):
    return split_statements(render(load_sql(relative_path), variables))


def run_sql_file(spark, relative_path, variables, dry_run=False):
    statements = render_file(relative_path, variables)
    if not dry_run:
        for stmt in statements:
            spark.sql(stmt)
    return statements
