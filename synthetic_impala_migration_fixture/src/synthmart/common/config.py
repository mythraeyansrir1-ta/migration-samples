"""Configuration loading.

Jobs read Java-style ``.properties`` files from ``config/`` (the same files the
Oozie workflows use) and overlay environment variables prefixed ``SYNTH_``.
"""

import os
import re

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", ".."))
CONFIG_DIR = os.path.join(REPO_ROOT, "config")
_VAR = re.compile(r"\$\{([A-Za-z0-9_.]+)\}")


def parse_properties(text):
    """Parse key=value lines. Supports '#'/'!' comments and '\\' continuation."""
    props = {}
    pending = ""
    for raw in text.splitlines():
        line = raw.strip()
        if not pending and (not line or line[0] in "#!"):
            continue
        if line.endswith("\\"):
            pending += line[:-1]
            continue
        line = pending + line
        pending = ""
        if "=" in line:
            key, value = line.split("=", 1)
        elif ":" in line:
            key, value = line.split(":", 1)
        else:
            key, value = line, ""
        props[key.strip()] = value.strip()
    return props


def load_properties(path):
    with open(path) as fh:
        return parse_properties(fh.read())


def resolve_placeholders(value, mapping, max_depth=5):
    """Expand ${name} references using ``mapping``; unknown names are left as-is."""
    for _ in range(max_depth):
        new = _VAR.sub(lambda m: str(mapping.get(m.group(1), m.group(0))), value)
        if new == value:
            break
        value = new
    return value


def get_env_config(env="dev", config_dir=CONFIG_DIR, environ=None):
    """job.properties + env/<env>.properties + SYNTH_* environment overrides."""
    environ = os.environ if environ is None else environ
    props = {}
    base = os.path.join(config_dir, "job.properties")
    if os.path.exists(base):
        props.update(load_properties(base))
    env_file = os.path.join(config_dir, "env", "%s.properties" % env)
    if os.path.exists(env_file):
        props.update(load_properties(env_file))
    for key, value in environ.items():
        if key.startswith("SYNTH_"):
            props[key[len("SYNTH_"):].lower().replace("__", ".")] = value
    return {k: resolve_placeholders(v, props) for k, v in props.items()}
