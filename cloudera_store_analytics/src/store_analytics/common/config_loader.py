"""
Configuration loading for store_analytics jobs.

Merge order (later wins)::

    config/base.yaml
    config/<domain files>          feeds.yaml, dq_rules.yaml, models.yaml, reports.yaml,
                                   heavy_jobs.yaml, sla.yaml, spark/job_profiles.yaml
    config/environments/<env>.yaml
    ``overrides`` argument         nested dict and/or dotted keys ({"audit.enabled": False})
    SA_CONF__<section>__<key>      environment variables, e.g. SA_CONF__spark__shuffle_partitions=80

``SA_ENV`` selects the environment (default ``dev``) and ``SA_CONFIG_DIR`` the directory.
On the cluster the Oozie actions ship the config directory next to the job and
scripts/env_setup.sh exports SA_CONFIG_DIR; on the edge node the checkout lives in
/opt/synthmart/store_analytics.

String values may reference other keys as ``${section.key}`` (resolved once at load time;
unknown references such as Hive ``${hivevar:x}`` are left untouched) and ``${env}`` is
the environment name.

YAML files are always read with ``yaml.safe_load`` -- configuration is data, not code.
Secrets never live in these files; only credential aliases resolved by common.secrets.
"""
import copy
import io
import logging
import os
import re
from collections import OrderedDict

import yaml

from store_analytics.common.constants import DEFAULT_ENV, VALID_ENVS
from store_analytics.common.exceptions import ConfigError

LOGGER = logging.getLogger(__name__)

ENV_VAR_ENV = "SA_ENV"
ENV_VAR_CONFIG_DIR = "SA_CONFIG_DIR"
ENV_OVERRIDE_PREFIX = "SA_CONF__"

# (relative path, merge key) -- each domain file carries one top-level key equal to its merge key
DOMAIN_FILES = (
    ("feeds.yaml", "feeds"),
    ("dq_rules.yaml", "dq_rules"),
    ("models.yaml", "models"),
    ("reports.yaml", "reports"),
    ("heavy_jobs.yaml", "heavy_jobs"),
    ("sla.yaml", "sla"),
    (os.path.join("spark", "job_profiles.yaml"), "spark_profiles"),
)

REQUIRED_SECTIONS = ("project", "hdfs", "hive", "spark")
REQUIRED_DATABASE_LAYERS = ("raw", "stage", "core", "features", "mart", "audit")

_EDGE_NODE_CONFIG_DIR = "/opt/synthmart/store_analytics/config"
_MISSING = object()
_TRUE_WORDS = ("true", "yes", "y", "on", "1")
_FALSE_WORDS = ("false", "no", "n", "off", "0")
_INT_RE = re.compile(r"^[-+]?(0|[1-9][0-9]*)$")
_FLOAT_RE = re.compile(r"^[-+]?([0-9]+\.[0-9]*|\.[0-9]+)([eE][-+]?[0-9]+)?$|^[-+]?[0-9]+[eE][-+]?[0-9]+$")
_REFERENCE_RE = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_.\-]*)\}")
_PROPERTY_REF_RE = re.compile(r"\$\{([^${}:]+)\}")


# ---------------------------------------------------------------------------------------
# JobConfig
# ---------------------------------------------------------------------------------------
class JobConfig(object):
    """Read-mostly view over the merged configuration dictionary.

    Keys are addressed with dots (``config.get("hive.databases.core")``).  Keys that
    themselves contain dots -- Spark properties under ``spark.extra_conf`` or the profile
    blocks -- are resolved too: ``config.get("spark.extra_conf.spark.serializer")``.
    Containers are returned as deep copies so callers cannot mutate the shared config.
    """

    def __init__(self, data=None, env=None, sources=None, config_dir=None):
        if data is not None and not isinstance(data, dict):
            raise ConfigError("configuration root must be a mapping, got %s" % type(data).__name__)
        self._data = copy.deepcopy(data) if data else {}
        self.env = env or self._data.get("env") or DEFAULT_ENV
        self.sources = list(sources or [])
        self.config_dir = config_dir

    # -- lookups ---------------------------------------------------------------------
    def get(self, dotted_key, default=None):
        value = _lookup(self._data, _split_key(dotted_key))
        if value is _MISSING:
            return default
        return copy.deepcopy(value) if isinstance(value, (dict, list)) else value

    def require(self, dotted_key):
        value = _lookup(self._data, _split_key(dotted_key))
        if value is _MISSING or value is None or (isinstance(value, str) and not value.strip()):
            raise ConfigError("missing required configuration key %r (env=%s)" % (dotted_key, self.env),
                              key=dotted_key)
        return copy.deepcopy(value) if isinstance(value, (dict, list)) else value

    def section(self, dotted_key):
        value = _lookup(self._data, _split_key(dotted_key))
        if value is _MISSING or value is None:
            return JobConfig({}, self.env, self.sources, self.config_dir)
        if not isinstance(value, dict):
            raise ConfigError("configuration key %r is not a section" % (dotted_key,), key=dotted_key)
        return JobConfig(value, self.env, self.sources, self.config_dir)

    def get_bool(self, dotted_key, default=False):
        value = self.get(dotted_key, _MISSING)
        if value is _MISSING or value is None:
            return default
        try:
            return parse_bool(value)
        except ValueError:
            raise ConfigError("configuration key %r must be a boolean, got %r" % (dotted_key, value),
                              key=dotted_key)

    def get_int(self, dotted_key, default=None):
        value = self.get(dotted_key, None)
        if value is None:
            return default
        try:
            return int(value)
        except (TypeError, ValueError):
            raise ConfigError("configuration key %r must be an integer, got %r" % (dotted_key, value),
                              key=dotted_key)

    def get_float(self, dotted_key, default=None):
        value = self.get(dotted_key, None)
        if value is None:
            return default
        try:
            return float(value)
        except (TypeError, ValueError):
            raise ConfigError("configuration key %r must be a number, got %r" % (dotted_key, value),
                              key=dotted_key)

    def get_list(self, dotted_key, default=None):
        """Lists stay lists; a comma separated string is split; a scalar becomes ``[scalar]``."""
        value = self.get(dotted_key, None)
        if value is None:
            return list(default or [])
        if isinstance(value, (list, tuple)):
            return list(value)
        if isinstance(value, str):
            return [item.strip() for item in value.split(",") if item.strip()]
        return [value]

    # -- derivation ----------------------------------------------------------------------
    def with_overrides(self, overrides):
        """New JobConfig with ``overrides`` (nested and/or dotted keys) applied on top."""
        data = copy.deepcopy(self._data)
        for key, value in (overrides or {}).items():
            _apply_override(data, str(key), value)
        return JobConfig(data, self.env, self.sources, self.config_dir)

    def as_dict(self):
        return copy.deepcopy(self._data)

    # -- mapping protocol --------------------------------------------------------------------
    def __getitem__(self, dotted_key):
        value = _lookup(self._data, _split_key(dotted_key))
        if value is _MISSING:
            raise KeyError(dotted_key)
        return copy.deepcopy(value) if isinstance(value, (dict, list)) else value

    def __contains__(self, dotted_key):
        return _lookup(self._data, _split_key(dotted_key)) is not _MISSING

    def __iter__(self):
        return iter(self._data)

    def __len__(self):
        return len(self._data)

    def keys(self):
        return list(self._data.keys())

    def items(self):
        return [(key, copy.deepcopy(value)) for key, value in self._data.items()]

    def __eq__(self, other):
        if isinstance(other, JobConfig):
            return self.env == other.env and self._data == other._data
        return NotImplemented

    def __ne__(self, other):
        result = self.__eq__(other)
        return result if result is NotImplemented else not result

    def __repr__(self):
        return "JobConfig(env=%r, sections=%s)" % (self.env, sorted(self._data))


def as_job_config(config, env=None):
    """Normalize ``None`` / dict / JobConfig into a JobConfig (None loads the default config)."""
    if isinstance(config, JobConfig):
        return config
    if config is None:
        return load_config(env)
    if isinstance(config, dict):
        return JobConfig(config, env or config.get("env"))
    raise ConfigError("unsupported configuration object: %s" % type(config).__name__)


# ---------------------------------------------------------------------------------------
# Key helpers
# ---------------------------------------------------------------------------------------
def _split_key(dotted_key):
    if dotted_key is None or str(dotted_key).strip() == "":
        raise ConfigError("configuration key must not be empty")
    return str(dotted_key).strip().split(".")


def _lookup(node, parts):
    """Resolve ``parts`` below ``node``; segments may be re-joined for keys containing dots."""
    if not parts:
        return node
    if not isinstance(node, dict):
        return _MISSING
    for end in range(1, len(parts) + 1):
        candidate = ".".join(parts[:end])
        if candidate in node:
            found = _lookup(node[candidate], parts[end:])
            if found is not _MISSING:
                return found
    return _MISSING


def _assign(node, parts, value):
    """Set ``value`` at ``parts`` below ``node``, following existing (possibly dotted) keys."""
    remainder = ".".join(parts)
    if len(parts) == 1 or remainder in node:
        node[remainder] = value
        return
    for end in range(1, len(parts)):
        child = node.get(".".join(parts[:end]))
        if isinstance(child, dict):
            _assign(child, parts[end:], value)
            return
    if node and all("." in str(key) for key in node):
        # a block of Spark/Hadoop properties: keep the rest of the path as one key
        node[remainder] = value
        return
    child = node.get(parts[0])
    if not isinstance(child, dict):
        child = {}
        node[parts[0]] = child
    _assign(child, parts[1:], value)


def _apply_override(data, dotted_key, value):
    parts = _split_key(dotted_key)
    existing = _lookup(data, parts)
    if isinstance(value, dict) and isinstance(existing, dict):
        value = deep_merge(existing, value)
    _assign(data, parts, copy.deepcopy(value))


def deep_merge(base, override):
    """Recursively merge ``override`` into a copy of ``base`` (dicts merge, everything else replaces)."""
    result = copy.deepcopy(base) if base else {}
    for key, value in (override or {}).items():
        if isinstance(value, dict) and isinstance(result.get(key), dict):
            result[key] = deep_merge(result[key], value)
        else:
            result[key] = copy.deepcopy(value)
    return result


# ---------------------------------------------------------------------------------------
# Value coercion (environment overrides)
# ---------------------------------------------------------------------------------------
def parse_bool(value):
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return bool(value)
    text = str(value).strip().lower()
    if text in _TRUE_WORDS:
        return True
    if text in _FALSE_WORDS:
        return False
    raise ValueError("not a boolean: %r" % (value,))


def _guess_scalar(text):
    lowered = text.lower()
    if lowered in ("true", "yes", "on"):
        return True
    if lowered in ("false", "no", "off"):
        return False
    if lowered in ("null", "none", "~"):
        return None
    if _INT_RE.match(text):
        return int(text)
    if _FLOAT_RE.match(text):
        return float(text)
    if text[:1] in ("[", "{"):
        try:
            return yaml.safe_load(text)
        except yaml.YAMLError:
            return text
    return text


def coerce_value(raw, existing=None):
    """Convert an override string to the type of the value it replaces.

    Without an existing value the type is guessed (bool / null / int / float / YAML
    list or mapping / string).  Leading zeros keep a value a string ("0750").
    """
    if not isinstance(raw, str):
        return raw
    text = raw.strip()
    try:
        if isinstance(existing, bool):
            return parse_bool(text)
        if isinstance(existing, int):
            return int(text)
        if isinstance(existing, float):
            return float(text)
    except ValueError:
        raise ConfigError("cannot convert %r to %s" % (raw, type(existing).__name__))
    if isinstance(existing, (list, tuple)):
        if text.startswith("["):
            parsed = yaml.safe_load(text)
            if isinstance(parsed, list):
                return parsed
        return [item.strip() for item in text.split(",") if item.strip()]
    if isinstance(existing, dict):
        parsed = yaml.safe_load(text) if text.startswith("{") else None
        if not isinstance(parsed, dict):
            raise ConfigError("cannot replace a configuration section with scalar %r" % (raw,))
        return parsed
    if isinstance(existing, str):
        return raw
    return _guess_scalar(text)


def _env_overrides(environ, data):
    """Collect ``SA_CONF__a__b=value`` pairs as (path parts, coerced value), sorted for determinism."""
    overrides = []
    for name in sorted(environ):
        if not name.startswith(ENV_OVERRIDE_PREFIX):
            continue
        segments = [segment for segment in name[len(ENV_OVERRIDE_PREFIX):].split("__") if segment]
        if not segments:
            LOGGER.warning("Ignoring malformed config override variable %s", name)
            continue
        parts, node = [], data
        for segment in segments:
            match = None
            if isinstance(node, dict):
                match = next((key for key in node if str(key).lower() == segment.lower()), None)
            parts.append(match if match is not None else segment.lower())
            node = node.get(match) if (isinstance(node, dict) and match is not None) else None
        existing = _lookup(data, parts)
        value = coerce_value(environ[name], None if existing is _MISSING else existing)
        overrides.append((parts, value))
    return overrides


# ---------------------------------------------------------------------------------------
# Files
# ---------------------------------------------------------------------------------------
def get_env(default=DEFAULT_ENV):
    """Environment name from ``SA_ENV`` (validated against VALID_ENVS)."""
    env = (os.environ.get(ENV_VAR_ENV) or default or DEFAULT_ENV).strip().lower()
    if env not in VALID_ENVS:
        raise ConfigError("unknown environment %r (expected one of %s)" % (env, ", ".join(VALID_ENVS)),
                          key=ENV_VAR_ENV)
    return env


def default_config_dir():
    """``SA_CONFIG_DIR`` > repository checkout > edge-node install > ./config."""
    explicit = os.environ.get(ENV_VAR_CONFIG_DIR)
    if explicit:
        return os.path.abspath(explicit)
    here = os.path.dirname(os.path.abspath(__file__))
    repo_config = os.path.normpath(os.path.join(here, "..", "..", "..", "config"))
    candidates = (repo_config, _EDGE_NODE_CONFIG_DIR, os.path.join(os.getcwd(), "config"))
    for candidate in candidates:
        if os.path.isfile(os.path.join(candidate, "base.yaml")):
            return candidate
    return repo_config


def load_yaml(path):
    """Parse a YAML file with ``yaml.safe_load``; empty files yield ``{}``."""
    if not os.path.isfile(path):
        raise ConfigError("configuration file not found: %s" % path)
    try:
        with io.open(path, "r", encoding="utf-8") as handle:
            data = yaml.safe_load(handle)
    except yaml.YAMLError as exc:
        raise ConfigError("invalid YAML in %s: %s" % (path, exc))
    return {} if data is None else data


def _logical_property_lines(handle):
    """Yield logical lines of a .properties file (comments dropped, continuations joined)."""
    pending = None
    for raw in handle:
        line = raw.rstrip("\r\n")
        stripped = line.lstrip()
        if pending is None:
            if not stripped or stripped[0] in "#!":
                continue
            current = stripped
        else:
            current = pending + stripped
        trailing = len(current) - len(current.rstrip("\\"))
        if trailing % 2 == 1:
            pending = current[:-1]
            continue
        pending = None
        yield current
    if pending is not None:
        yield pending


_ESCAPES = {"t": "\t", "n": "\n", "r": "\r", "f": "\f"}


def _unescape(text):
    out, index = [], 0
    while index < len(text):
        char = text[index]
        if char == "\\" and index + 1 < len(text):
            nxt = text[index + 1]
            if nxt == "u" and re.match(r"[0-9a-fA-F]{4}", text[index + 2:index + 6] or ""):
                out.append(chr(int(text[index + 2:index + 6], 16)))
                index += 6
                continue
            out.append(_ESCAPES.get(nxt, nxt))
            index += 2
            continue
        out.append(char)
        index += 1
    return "".join(out)


def _split_property(line):
    """Split a logical line into (key, value) following java.util.Properties rules."""
    index, length = 0, len(line)
    while index < length:
        char = line[index]
        if char == "\\":
            index += 2
            continue
        if char in "=: \t\f":
            break
        index += 1
    key = line[:index]
    rest = line[index:].lstrip(" \t\f")
    if rest[:1] in ("=", ":") and (index >= length or line[index] in " \t\f=:"):
        rest = rest[1:].lstrip(" \t\f")
    return _unescape(key), _unescape(rest)


def _substitute_property(value, props, variables, stack):
    def replace(match):
        name = match.group(1)
        if name in stack:
            raise ConfigError("circular ${%s} reference in properties" % name, key=name)
        if name in props:
            return _substitute_property(props[name], props, variables, stack + (name,))
        if variables and name in variables:
            return str(variables[name])
        if name in os.environ:
            return os.environ[name]
        return match.group(0)  # leave ${nameNode}-style placeholders for Oozie/log4j
    return _PROPERTY_REF_RE.sub(replace, value)


def load_properties(path, variables=None):
    """Read a Java ``.properties`` file into an ordered dict.

    Supports ``=``, ``:`` and whitespace separators, ``#``/``!`` comments, backslash line
    continuations, the usual escapes and ``${name}`` substitution from keys of the same
    file, then ``variables``, then the process environment.  Unresolvable placeholders
    and EL expressions (``${coord:current(0)}``, ``${wf:id()}``) are kept verbatim.
    """
    if not os.path.isfile(path):
        raise ConfigError("properties file not found: %s" % path)
    props = OrderedDict()
    with io.open(path, "r", encoding="utf-8", errors="replace") as handle:
        for line in _logical_property_lines(handle):
            key, value = _split_property(line)
            if key:
                props[key] = value
    return OrderedDict((key, _substitute_property(value, props, variables, (key,)))
                       for key, value in props.items())


# ---------------------------------------------------------------------------------------
# Interpolation and validation
# ---------------------------------------------------------------------------------------
def _interpolate(node, root, env, depth=0):
    if isinstance(node, dict):
        return dict((key, _interpolate(value, root, env, depth)) for key, value in node.items())
    if isinstance(node, list):
        return [_interpolate(item, root, env, depth) for item in node]
    if not isinstance(node, str) or "${" not in node or depth > 5:
        return node

    def replace(match):
        name = match.group(1)
        if name == "env":
            return env
        value = _lookup(root, name.split("."))
        if value is _MISSING or isinstance(value, (dict, list)) or value is None:
            return match.group(0)
        return str(value)

    rendered = _REFERENCE_RE.sub(replace, node)
    if rendered != node and "${" in rendered:
        return _interpolate(rendered, root, env, depth + 1)
    return rendered


def _validate(data, env):
    problems = ["missing section %r" % name for name in REQUIRED_SECTIONS if not isinstance(data.get(name), dict)]
    databases = (data.get("hive") or {}).get("databases") or {}
    missing_layers = [layer for layer in REQUIRED_DATABASE_LAYERS if not databases.get(layer)]
    if missing_layers:
        problems.append("hive.databases lacks layers %s" % ", ".join(missing_layers))
    partitions = (data.get("spark") or {}).get("shuffle_partitions")
    if partitions is not None and (not isinstance(partitions, int) or partitions <= 0):
        problems.append("spark.shuffle_partitions must be a positive integer, got %r" % (partitions,))
    if problems:
        raise ConfigError("invalid configuration for env %s: %s" % (env, "; ".join(problems)))


def load_config(env=None, config_dir=None, overrides=None):
    """Load and merge the configuration for ``env``; see the module docstring for the order."""
    env = (env or get_env()).strip().lower()
    if env not in VALID_ENVS:
        raise ConfigError("unknown environment %r (expected one of %s)" % (env, ", ".join(VALID_ENVS)))
    config_dir = os.path.abspath(config_dir or default_config_dir())
    if not os.path.isdir(config_dir):
        raise ConfigError("configuration directory does not exist: %s" % config_dir)

    sources = []
    base_path = os.path.join(config_dir, "base.yaml")
    merged = load_yaml(base_path)
    if not isinstance(merged, dict):
        raise ConfigError("%s must contain a mapping at the top level" % base_path)
    sources.append(base_path)

    for relative, merge_key in DOMAIN_FILES:
        path = os.path.join(config_dir, relative)
        if not os.path.isfile(path):
            LOGGER.debug("Domain config %s not present; section %r left as is", path, merge_key)
            continue
        data = load_yaml(path)
        if not isinstance(data, dict):
            raise ConfigError("%s must contain a mapping at the top level" % path)
        if data and merge_key not in data:
            LOGGER.warning("%s has no top-level %r key; merging it under %r", path, merge_key, merge_key)
            data = {merge_key: data}
        merged = deep_merge(merged, data)
        sources.append(path)

    env_path = os.path.join(config_dir, "environments", "%s.yaml" % env)
    if os.path.isfile(env_path):
        env_data = load_yaml(env_path)
        if not isinstance(env_data, dict):
            raise ConfigError("%s must contain a mapping at the top level" % env_path)
        merged = deep_merge(merged, env_data)
        sources.append(env_path)
    else:
        LOGGER.warning("No environment file %s; using base settings for env %s", env_path, env)

    for key, value in (overrides or {}).items():
        _apply_override(merged, str(key), value)
    if overrides:
        sources.append("<overrides>")

    env_overrides = _env_overrides(os.environ, merged)
    for parts, value in env_overrides:
        _assign(merged, parts, value)
    if env_overrides:
        LOGGER.info("Applied %d SA_CONF__ environment override(s): %s", len(env_overrides),
                    ", ".join(".".join(parts) for parts, _ in env_overrides))
        sources.append("<environment>")

    merged["env"] = env
    merged = _interpolate(merged, merged, env)
    _validate(merged, env)
    LOGGER.debug("Loaded configuration for %s from %s", env, ", ".join(sources))
    return JobConfig(merged, env, sources=sources, config_dir=config_dir)
