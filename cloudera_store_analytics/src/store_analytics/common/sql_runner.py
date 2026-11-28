"""
Run the HiveQL files under ``sql/`` through Spark SQL.

The same ``.hql`` files are executed by beeline in the legacy/DR paths and by Spark in the
daily jobs, so this module reproduces the bits of Hive CLI behaviour the files rely on:

* ``${hivevar:x}``, ``${hiveconf:x}``, ``${env:X}``, ``${system:user.name}`` and plain ``${x}``
  substitution.  Explicit parameters win; ``SET hivevar:x=...`` lines inside a file act as
  defaults.  Unresolved variables in code or string literals raise ConfigError; inside
  comments they are left alone (headers document usage like ``--hivevar run_date=...``).
* statement splitting on ``;`` that ignores semicolons in quotes and comments and keeps
  Spark hint comments (``/*+ BROADCAST(d) */``).
* statements Spark cannot run are skipped with a warning: MSCK, Impala COMPUTE STATS /
  INVALIDATE METADATA / REFRESH / SET CACHED, Hive CONCATENATE, and resource statements
  (ADD JAR/FILE, CREATE TEMPORARY FUNCTION) when ``spark.skip_add_jar`` is set.  Hive ACID
  DML (DELETE/UPDATE/MERGE) raises -- those files must go through beeline.

Paths are relative to the SQL root, e.g. ``runner.run_file("staging/stg_price_history_load.hql",
{"ingest_dt": "2024-01-15"})``.
"""
import datetime
import getpass
import io
import logging
import os
import re
import tempfile
import time
from collections import namedtuple

from store_analytics.common.exceptions import ConfigError, JobExecutionError

LOGGER = logging.getLogger(__name__)

ENV_SQL_ROOT = "SA_SQL_ROOT"
_EDGE_NODE_SQL_ROOT = "/opt/synthmart/store_analytics/sql"
_MAX_RENDER_DEPTH = 10
_PREVIEW_CHARS = 160

_VAR_RE = re.compile(r"\$\{(?:(hivevar|hiveconf|env|system):)?([A-Za-z_][A-Za-z0-9_.\-]*)\}")
_SET_RE = re.compile(r"^\s*SET\s+(hivevar:|hiveconf:)?([A-Za-z_][A-Za-z0-9_.\-]*)\s*=\s*(.*?)\s*$",
                     re.IGNORECASE | re.DOTALL)
_INSERT_RE = re.compile(r"\bINSERT\s+(INTO|OVERWRITE)\b", re.IGNORECASE)

READ_ONLY_KINDS = ("set", "use", "query")

SkipRule = namedtuple("SkipRule", "name pattern reason flag log_level")
ExecutedStatement = namedtuple("ExecutedStatement", "source index kind action sql seconds detail")

SKIP_RULES = (
    SkipRule("add_resource", re.compile(r"^ADD\s+(JARS?|FILES?|ARCHIVES?)\b", re.I),
             "resource statements disabled (spark.skip_add_jar)", "skip_add_jar", logging.WARNING),
    SkipRule("temporary_function", re.compile(r"^CREATE\s+TEMPORARY\s+FUNCTION\b", re.I),
             "UDF jar not added (spark.skip_add_jar)", "skip_add_jar", logging.WARNING),
    SkipRule("msck", re.compile(r"^MSCK\b", re.I),
             "MSCK REPAIR runs in maintenance through beeline", None, logging.WARNING),
    SkipRule("impala_compute_stats", re.compile(r"^COMPUTE\s+(INCREMENTAL\s+)?STATS\b", re.I),
             "Impala-only statement", None, logging.WARNING),
    SkipRule("impala_invalidate", re.compile(r"^INVALIDATE\s+METADATA\b", re.I),
             "Impala-only statement", None, logging.WARNING),
    SkipRule("impala_refresh", re.compile(r"^REFRESH\s+(?!TABLE\b|FUNCTION\b)[\w`]", re.I),
             "Impala REFRESH (Spark uses REFRESH TABLE)", None, logging.WARNING),
    SkipRule("impala_cache", re.compile(r"^ALTER\s+TABLE\s+.+\bSET\s+(UN)?CACHED\b", re.I | re.S),
             "Impala HDFS caching directive", None, logging.WARNING),
    SkipRule("hive_concatenate", re.compile(r"^ALTER\s+TABLE\s+.+\bCONCATENATE\b", re.I | re.S),
             "Hive-only file merge", None, logging.WARNING),
    SkipRule("hivevar_definition", re.compile(r"^SET\s+hivevar:", re.I),
             "hivevar definitions are applied while rendering", None, logging.DEBUG),
    SkipRule("cli_command", re.compile(r"^(!|dfs\s|source\s)", re.I),
             "beeline / Hive CLI command", None, logging.WARNING),
)
_HIVE_ONLY_DML = re.compile(r"^(DELETE\s+FROM|UPDATE\s+[\w.`]+\s+SET|MERGE\s+INTO)\b", re.I)


# ---------------------------------------------------------------------------------------
# Files
# ---------------------------------------------------------------------------------------
def default_sql_root():
    """``SA_SQL_ROOT`` > repository ``sql/`` > edge-node checkout > ``./sql``."""
    explicit = os.environ.get(ENV_SQL_ROOT)
    if explicit:
        return os.path.abspath(explicit)
    here = os.path.dirname(os.path.abspath(__file__))
    repo_sql = os.path.normpath(os.path.join(here, "..", "..", "..", "sql"))
    for candidate in (repo_sql, _EDGE_NODE_SQL_ROOT, os.path.join(os.getcwd(), "sql")):
        if os.path.isdir(candidate):
            return candidate
    return repo_sql


def resolve_sql_path(relative_path, sql_root=None):
    root = os.path.abspath(sql_root or default_sql_root())
    rel = str(relative_path).replace("\\", "/").strip()
    if rel.startswith("sql/"):
        rel = rel[4:]
    full = os.path.abspath(os.path.join(root, rel))
    if full != root and not full.startswith(root.rstrip(os.sep) + os.sep):
        raise ConfigError("SQL path %r escapes the SQL root %s" % (relative_path, root))
    return full


def load_sql_file(relative_path, sql_root=None):
    """Read a SQL file relative to the SQL root (a leading ``sql/`` is tolerated)."""
    full = resolve_sql_path(relative_path, sql_root)
    if not os.path.isfile(full):
        raise ConfigError("SQL file not found: %s (sql_root=%s)" % (relative_path, os.path.dirname(full)))
    with io.open(full, "r", encoding="utf-8") as handle:
        return handle.read()


# ---------------------------------------------------------------------------------------
# Lexing
# ---------------------------------------------------------------------------------------
def _scan(text):
    """Split SQL text into (kind, chunk) with kind in code|string|comment|hint|semicolon."""
    index, length, code = 0, len(text), []
    while index < length:
        char = text[index]
        nxt = text[index + 1] if index + 1 < length else ""
        if char == "-" and nxt == "-":
            end = text.find("\n", index)
            end = length if end == -1 else end
            if code:
                yield "code", "".join(code)
                code = []
            yield "comment", text[index:end]
            index = end
        elif char == "/" and nxt == "*":
            end = text.find("*/", index + 2)
            end = length if end == -1 else end + 2
            if code:
                yield "code", "".join(code)
                code = []
            yield ("hint" if text.startswith("/*+", index) else "comment"), text[index:end]
            index = end
        elif char in ("'", '"', "`"):
            cursor = index + 1
            while cursor < length:
                if text[cursor] == "\\" and char != "`":
                    cursor += 2
                    continue
                if text[cursor] == char:
                    if cursor + 1 < length and text[cursor + 1] == char:
                        cursor += 2
                        continue
                    break
                cursor += 1
            end = min(cursor + 1, length)
            if code:
                yield "code", "".join(code)
                code = []
            yield "string", text[index:end]
            index = end
        elif char == ";":
            if code:
                yield "code", "".join(code)
                code = []
            yield "semicolon", ";"
            index += 1
        else:
            code.append(char)
            index += 1
    if code:
        yield "code", "".join(code)


def strip_comments(sql_text):
    """Remove ``--`` and ``/* */`` comments (hint comments ``/*+ ... */`` are kept)."""
    parts = []
    for kind, chunk in _scan(sql_text):
        if kind == "comment":
            parts.append(" " if chunk.startswith("/*") else "")
        else:
            parts.append(chunk)
    return "".join(parts)


def _code_only(statement):
    return " ".join(chunk for kind, chunk in _scan(statement) if kind == "code")


def split_statements(sql_text):
    """Split on top-level semicolons; returns comment-free, non-empty statements."""
    statements, current = [], []

    def finish():
        if any(kind in ("code", "string", "hint") and chunk.strip() for kind, chunk in current):
            text = "".join(" " if kind == "comment" and chunk.startswith("/*") else
                           ("" if kind == "comment" else chunk) for kind, chunk in current)
            text = "\n".join(line.rstrip() for line in text.strip().splitlines() if line.strip())
            if text:
                statements.append(text)

    for kind, chunk in _scan(sql_text or ""):
        if kind == "semicolon":
            finish()
            current = []
        else:
            current.append((kind, chunk))
    finish()
    return statements


def statement_kind(statement):
    """Classify a statement: set, use, query, insert, ddl, resource, dml or other."""
    code = _code_only(statement).strip().lstrip("(").strip()
    first = code.split(None, 1)[0].upper() if code else ""
    if first in ("SET", "RESET"):
        return "set"
    if first == "USE":
        return "use"
    if first == "WITH":
        return "insert" if _INSERT_RE.search(code) else "query"
    if first in ("SELECT", "VALUES", "TABLE", "SHOW", "DESCRIBE", "DESC", "EXPLAIN"):
        return "query"
    if first in ("INSERT", "FROM"):
        return "insert"
    if first in ("CREATE", "DROP", "ALTER", "TRUNCATE", "MSCK", "ANALYZE", "LOAD", "REFRESH",
                 "CACHE", "UNCACHE", "COMPUTE", "INVALIDATE"):
        return "resource" if re.match(r"CREATE\s+TEMPORARY\s+FUNCTION\b", code, re.I) else "ddl"
    if first == "ADD":
        return "resource"
    if first in ("DELETE", "UPDATE", "MERGE"):
        return "dml"
    return "other"


# ---------------------------------------------------------------------------------------
# Rendering
# ---------------------------------------------------------------------------------------
def _stringify(value):
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, datetime.datetime):
        return value.strftime("%Y-%m-%d %H:%M:%S")
    if isinstance(value, datetime.date):
        return value.isoformat()
    if isinstance(value, (list, tuple, set)):
        return ",".join(_stringify(item) for item in value)
    return str(value)


def _normalize_params(params):
    normalized = {}
    for key, value in (params or {}).items():
        name = str(key)
        for prefix in ("hivevar:", "hiveconf:"):
            if name.lower().startswith(prefix):
                name = name[len(prefix):]
        if value is not None:
            normalized[name] = _stringify(value)
    return normalized


def _file_definitions(sql_text):
    """``SET hivevar:x=..`` and ``SET x=..`` values declared in the file (defaults)."""
    hivevars, hiveconf = {}, {}
    for statement in split_statements(sql_text):
        match = _SET_RE.match(statement)
        if not match:
            continue
        namespace, name, value = match.group(1), match.group(2), match.group(3)
        if namespace and namespace.lower() == "hivevar:":
            hivevars.setdefault(name, value)
        else:
            hiveconf.setdefault(name, value)
    return hivevars, hiveconf


class _Resolver(object):
    def __init__(self, params, hivevars, hiveconf):
        self.params = params
        self.hivevars = hivevars
        self.hiveconf = hiveconf

    def _raw(self, namespace, name):
        if namespace == "env":
            return os.environ.get(name)
        if namespace == "system":
            if name == "user.name":
                try:
                    return getpass.getuser()
                except Exception:  # pylint: disable=broad-except
                    return None
            if name == "java.io.tmpdir":
                return tempfile.gettempdir()
            return None
        if name in self.params:
            return self.params[name]
        if namespace == "hiveconf":
            return self.hiveconf.get(name)
        if namespace == "hivevar":
            return self.hivevars.get(name)
        return self.hivevars.get(name, self.hiveconf.get(name))

    def resolve(self, namespace, name, seen=()):
        key = (namespace, name)
        if key in seen or len(seen) > _MAX_RENDER_DEPTH:
            return None
        raw = self._raw(namespace, name)
        if raw is None or "${" not in raw:
            return raw
        unresolved = []
        rendered = self.substitute(raw, unresolved, seen + (key,))
        return None if unresolved else rendered

    def substitute(self, text, unresolved, seen=()):
        def replace(match):
            namespace, name = match.group(1), match.group(2)
            value = self.resolve(namespace, name, seen)
            if value is None:
                unresolved.append("%s:%s" % (namespace, name) if namespace else name)
                return match.group(0)
            return value
        return _VAR_RE.sub(replace, text)


def render_sql(sql_text, params):
    """Substitute variables (see module docstring); raises ConfigError listing unresolved names."""
    hivevars, hiveconf = _file_definitions(sql_text)
    resolver = _Resolver(_normalize_params(params), hivevars, hiveconf)
    unresolved, pieces = [], []
    for kind, chunk in _scan(sql_text):
        if "${" not in chunk:
            pieces.append(chunk)
        elif kind == "comment":
            pieces.append(resolver.substitute(chunk, []))
        else:
            pieces.append(resolver.substitute(chunk, unresolved))
    if unresolved:
        names = sorted(set(unresolved))
        raise ConfigError("unresolved SQL variable(s): %s" % ", ".join(names), key=names[0])
    return "".join(pieces)


def _preview(statement, limit=_PREVIEW_CHARS):
    flat = " ".join(statement.split())
    return flat if len(flat) <= limit else flat[: limit - 3] + "..."


# ---------------------------------------------------------------------------------------
# Runner
# ---------------------------------------------------------------------------------------
class SqlRunner(object):
    """Execute SQL files and statements on a SparkSession with Hive-style rendering."""

    def __init__(self, spark, config=None, sql_root=None, dry_run=False):
        self.spark = spark
        self.config = config
        configured_root = self._config("paths.sql_root")
        self.sql_root = os.path.abspath(sql_root or configured_root or default_sql_root())
        self.dry_run = bool(dry_run)
        self.skip_add_jar = bool(self._config("spark.skip_add_jar", False))
        self.history = []

    def _config(self, key, default=None):
        if self.config is None:
            return default
        if isinstance(self.config, dict):
            node = self.config
            for part in key.split("."):
                if not isinstance(node, dict) or part not in node:
                    return default
                node = node[part]
            return node
        return self.config.get(key, default)

    def default_params(self):
        """Database names, UDF jar and env exposed to every file as hivevars."""
        params = {}
        for layer, database in (self._config("hive.databases") or {}).items():
            params["%s_db" % layer] = database
        if self._config("hive.udf_jar"):
            params["udf_jar"] = self._config("hive.udf_jar")
        env = getattr(self.config, "env", None) or self._config("env")
        if env:
            params["env"] = env
        return params

    def _merged_params(self, params):
        merged = self.default_params()
        merged.update(params or {})
        return merged

    def rendered(self, relative_path, params=None):
        text = load_sql_file(relative_path, self.sql_root)
        try:
            return render_sql(text, self._merged_params(params))
        except ConfigError as exc:
            raise ConfigError("%s: %s" % (relative_path, exc.message), key=exc.key)

    def statements(self, relative_path, params=None):
        return split_statements(self.rendered(relative_path, params))

    def run_file(self, relative_path, params=None):
        """Execute every statement of a file; returns the DataFrame of the last executed one."""
        statements = self.statements(relative_path, params)
        LOGGER.info("Running %s: %d statement(s)%s", relative_path, len(statements),
                    " [dry-run]" if self.dry_run else "")
        started = time.time()
        result = self._execute_all(statements, relative_path)
        LOGGER.info("Finished %s in %.1fs", relative_path, time.time() - started)
        return result

    def query_file(self, relative_path, params=None):
        """Run a file holding exactly one query (plus optional SET/USE) and return its DataFrame.

        The query is executed in dry-run mode too, it only reads.
        """
        statements = self.statements(relative_path, params)
        queries = [stmt for stmt in statements if statement_kind(stmt) == "query"]
        if len(queries) != 1:
            raise ConfigError("%s must contain exactly one query, found %d" % (relative_path, len(queries)))
        others = [stmt for stmt in statements if statement_kind(stmt) not in READ_ONLY_KINDS]
        if others:
            raise ConfigError("%s is used with query_file but contains %d non-query statement(s), e.g. %s"
                              % (relative_path, len(others), _preview(others[0], 80)))
        for index, statement in enumerate(statements, 1):
            if statement is queries[0]:
                continue
            self._execute_one(statement, relative_path, index, len(statements), force=True)
        return self._execute_one(queries[0], relative_path, statements.index(queries[0]) + 1,
                                 len(statements), force=True)

    def run_statements(self, statements, params=None, source="<inline>"):
        """Execute a list of SQL strings (rendered with ``params`` when given)."""
        prepared = []
        for statement in statements or []:
            text = render_sql(statement, self._merged_params(params)) if params is not None else statement
            prepared.extend(split_statements(text))
        return self._execute_all(prepared, source)

    def skip_reason(self, statement):
        code = _code_only(statement).strip()
        for rule in SKIP_RULES:
            if rule.flag == "skip_add_jar" and not self.skip_add_jar:
                continue
            if rule.pattern.match(code):
                return rule
        return None

    def _execute_all(self, statements, source):
        result = None
        total = len(statements)
        for index, statement in enumerate(statements, 1):
            outcome = self._execute_one(statement, source, index, total)
            if outcome is not None:
                result = outcome
        return result

    def _execute_one(self, statement, source, index, total, force=False):
        kind = statement_kind(statement)
        rule = self.skip_reason(statement)
        if rule is not None:
            LOGGER.log(rule.log_level, "Skipping statement %d/%d of %s (%s): %s", index, total, source,
                       rule.reason, _preview(statement))
            self._record(source, index, kind, "skipped", statement, 0.0, rule.name)
            return None
        if _HIVE_ONLY_DML.match(_code_only(statement).strip()):
            raise JobExecutionError("statement %d/%d of %s needs Hive ACID and must run through beeline "
                                    "(hive_utils.run_beeline): %s" % (index, total, source, _preview(statement)))
        if self.dry_run and not force and kind not in READ_ONLY_KINDS:
            LOGGER.info("[dry-run] would execute statement %d/%d of %s: %s", index, total, source,
                        _preview(statement))
            self._record(source, index, kind, "dry_run", statement, 0.0, None)
            return None
        LOGGER.info("Executing statement %d/%d of %s [%s]: %s", index, total, source, kind, _preview(statement))
        started = time.time()
        try:
            result = self.spark.sql(statement)
        except Exception as exc:
            message = str(exc).strip().splitlines()[0] if str(exc).strip() else type(exc).__name__
            self._record(source, index, kind, "failed", statement, time.time() - started, message)
            raise JobExecutionError("statement %d/%d of %s failed: %s | %s"
                                    % (index, total, source, message, _preview(statement, 300))) from exc
        elapsed = time.time() - started
        self._record(source, index, kind, "executed", statement, elapsed, None)
        if elapsed > 60:
            LOGGER.info("Statement %d/%d of %s took %.1fs", index, total, source, elapsed)
        return result

    def _record(self, source, index, kind, action, statement, seconds, detail):
        self.history.append(ExecutedStatement(source, index, kind, action, statement, round(seconds, 3), detail))

    def executed_statements(self, action="executed"):
        return [item.sql for item in self.history if item.action == action]
