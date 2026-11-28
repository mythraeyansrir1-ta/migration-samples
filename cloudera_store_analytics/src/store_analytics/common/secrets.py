"""Runtime resolution of credentials referenced by alias.

Configuration never contains a credential.  ``config/base.yaml`` and the environment files
refer to *aliases* (``crm.db.password``, ``pagerduty.routing.key``, ``tableau.pat.secret``)
and this module resolves them when a job needs them, in this order:

1. Environment variable ``SA_SECRET_<ALIAS>`` - the alias upper-cased with every run of
   non-alphanumeric characters replaced by ``_`` (``crm.db.password`` ->
   ``SA_SECRET_CRM_DB_PASSWORD``).  Used on developer laptops and by the CI smoke run.
2. The Hadoop credential provider, i.e. the JCEKS keystore maintained by the platform team
   at ``jceks://hdfs/apps/synthmart/secrets/synthmart.jceks`` (``jdbc.credential_provider_path``),
   read through ``Configuration.getPassword(alias)`` of the active Spark context.
3. The ``CHANGE_ME`` placeholder.  A dev run without keystore access still starts and then
   fails with an authentication error that is easy to recognise in the logs.

Values coming from the keystore are cached for the lifetime of the process;
:func:`clear_cache` drops them (unit tests, long-running drivers after a key rotation).
Nothing in here ever logs a resolved value - use :func:`mask` / :func:`redact_dict` when an
options dictionary has to be printed.
"""
import logging
import os
import re
import threading

LOG = logging.getLogger(__name__)

PLACEHOLDER = "CHANGE_ME"
ENV_PREFIX = "SA_SECRET_"
CREDENTIAL_PROVIDER_KEY = "hadoop.security.credential.provider.path"
DEFAULT_PROVIDER_PATH = "jceks://hdfs/apps/synthmart/secrets/synthmart.jceks"

#: Minimum length of service-account passwords required by the platform security standard
#: (SEC-STD-004).  Only used to warn about obviously stale developer overrides.
password_policy_min_length = 12

_MASK = "********"
_SENSITIVE_KEY_RE = re.compile(
    r"(passw(or)?d|passwd|pwd|secret|token|api[_-]?key|private[_-]?key|credential|routing[_-]?key)",
    re.IGNORECASE,
)
# keys that *mention* a secret but only hold a reference to it (alias, file, header name...)
_REFERENCE_KEY_SUFFIXES = ("_alias", "_name", "_path", "_file", "_url", "_header", "_min_length")
_INLINE_SECRET_RE = re.compile(r"((?:password|passwd|pwd|secret|token)\s*[=:]\s*)([^;&\s,'\"]+)",
                               re.IGNORECASE)

_cache = {}
_cache_lock = threading.Lock()


def env_var_name(alias):
    """Environment variable consulted for ``alias`` (``crm.db.password`` -> ``SA_SECRET_CRM_DB_PASSWORD``)."""
    if not alias or not str(alias).strip():
        raise ValueError("secret alias must not be empty")
    return ENV_PREFIX + re.sub(r"[^A-Za-z0-9]+", "_", str(alias).strip()).strip("_").upper()


def _provider_path(config):
    if config is None:
        return None
    section = config.get("jdbc")
    path = section.get("credential_provider_path") if section else None
    return path or None


def _active_spark_context():
    """Return the running SparkContext without creating one (pyspark may be absent)."""
    try:
        from pyspark import SparkContext
    except ImportError:
        return None
    return getattr(SparkContext, "_active_spark_context", None)


def _chars_to_str(chars):
    # Configuration.getPassword returns a Java char[]; py4j hands it over as a sequence
    if chars is None:
        return None
    if isinstance(chars, str):
        return chars
    return "".join(str(c) for c in chars)


def _from_credential_provider(alias, config=None, spark=None):
    """Look ``alias`` up in the Hadoop credential provider; ``None`` when unavailable."""
    ctx = spark if spark is not None else _active_spark_context()
    if ctx is None:
        LOG.debug("No Spark context available; skipping credential provider for %s", alias)
        return None
    try:
        hadoop_conf = ctx._jsc.hadoopConfiguration()
        provider = _provider_path(config)
        if provider and not hadoop_conf.get(CREDENTIAL_PROVIDER_KEY):
            hadoop_conf.set(CREDENTIAL_PROVIDER_KEY, provider)
        return _chars_to_str(hadoop_conf.getPassword(alias))
    except Exception as exc:  # py4j errors, keystore not readable, provider misconfigured
        LOG.warning("Credential provider lookup failed for alias %s: %s", alias, type(exc).__name__)
        return None


def get_password(alias, config=None, spark=None):
    """Resolve ``alias`` to its secret value (env var -> credential provider -> placeholder).

    :param alias: alias name as used in config, e.g. ``erp.db.password``.
    :param config: JobConfig or dict; ``jdbc.credential_provider_path`` is applied to the
        Hadoop configuration when it does not define a provider path yet.
    :param spark: SparkSession or SparkContext; defaults to the active context, if any.
    """
    name = env_var_name(alias)
    value = os.environ.get(name)
    if value:
        if is_placeholder(value) or not meets_password_policy(value):
            LOG.warning("Secret for alias %s comes from %s and looks like a placeholder or does "
                        "not meet the password policy; fine for dev, not for qa/prod", alias, name)
        return value

    with _cache_lock:
        cached = _cache.get(alias)
    if cached is not None:
        return cached

    value = _from_credential_provider(alias, config=config, spark=spark)
    if value:
        with _cache_lock:
            _cache[alias] = value
        LOG.debug("Resolved alias %s from the credential provider", alias)
        return value

    LOG.warning("No secret found for alias %s (checked %s and the credential provider); "
                "using the %s placeholder", alias, name, PLACEHOLDER)
    return PLACEHOLDER


#: Tokens and API keys are resolved exactly like passwords.
get_secret = get_password


def clear_cache():
    """Forget every secret cached from the credential provider."""
    with _cache_lock:
        _cache.clear()


def is_placeholder(value):
    """True for ``CHANGE_ME``-style placeholders and empty values."""
    return not value or str(value).strip().upper().startswith(PLACEHOLDER)


def meets_password_policy(value, min_length=None):
    """Check a password against the platform policy (length + at least two character classes)."""
    if not value:
        return False
    min_len = password_policy_min_length if min_length is None else int(min_length)
    if len(value) < min_len:
        return False
    classes = [
        any(c.islower() for c in value),
        any(c.isupper() for c in value),
        any(c.isdigit() for c in value),
        any(not c.isalnum() for c in value),
    ]
    return sum(classes) >= 2


def mask(value, visible=0):
    """Mask a sensitive value for logging.

    The mask has a fixed length so it does not leak the length of the secret.  ``visible``
    keeps that many trailing characters (useful for tokens and account numbers) but only
    when the value is at least three times as long.
    """
    if value is None:
        return None
    text = str(value)
    if not text:
        return ""
    if visible and len(text) >= 3 * int(visible):
        return _MASK + text[-int(visible):]
    return _MASK


def is_sensitive_key(key):
    """True when ``key`` names a secret value (but not an alias/path/name pointing to one)."""
    if key is None:
        return False
    lowered = str(key).lower()
    if lowered.endswith(_REFERENCE_KEY_SUFFIXES):
        return False
    return bool(_SENSITIVE_KEY_RE.search(lowered))


def redact_text(text):
    """Mask ``password=...`` / ``token: ...`` fragments inside free text such as JDBC URLs."""
    if not text:
        return text
    return _INLINE_SECRET_RE.sub(lambda m: m.group(1) + _MASK, str(text))


def redact_dict(d):
    """Return a deep copy of ``d`` that is safe to log.

    Values of sensitive keys are masked, nested dicts/lists are processed recursively and
    inline ``password=...`` fragments in string values (JDBC URLs) are masked as well.
    """
    if isinstance(d, dict):
        redacted = type(d)() if type(d) is not dict else {}
        for key, value in d.items():
            if is_sensitive_key(key) and not isinstance(value, (dict, list, tuple)):
                redacted[key] = mask(value)
            else:
                redacted[key] = redact_dict(value)
        return redacted
    if isinstance(d, (list, tuple)):
        return type(d)(redact_dict(item) for item in d)
    if isinstance(d, str):
        return redact_text(d)
    return d
