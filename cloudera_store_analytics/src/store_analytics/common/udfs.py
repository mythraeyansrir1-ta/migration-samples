"""Row-level helper functions and their Spark SQL UDF registrations (``sa_*``).

The plain functions are pure Python - the staging jobs use them through UDFs, while the
ingestion validators, the notebooks and the unit tests call them directly.  Every
function must accept ``None`` and malformed input without raising: an exception inside a
Python UDF fails the whole Spark task (and, after four attempts, the job).

Registered names (``UDF_REGISTRY``)::

    sa_normalize_phone  sa_hash_pii  sa_email_domain  sa_page_type  sa_device_type
    sa_browser          sa_is_bot    sa_age_band      sa_referrer_domain

Usage from a job::

    from store_analytics.common.udfs import get_udf, register_udfs
    df = df.withColumn("device_type", get_udf("sa_device_type")(F.col("user_agent")))
    register_udfs(spark)   # then: spark.sql("SELECT sa_page_type(page_url) ...")

The Python UDFs are slow compared to built-in functions (row-at-a-time pickling through
the Python worker).  Clickstream staging was profiled in 2022: the UDFs cost ~18 % of the
job runtime, acceptable for ~120M events a day.
"""
import hashlib
import logging
import re
from collections import OrderedDict

try:  # Python 3
    from urllib.parse import parse_qs, urlparse
except ImportError:  # pragma: no cover - Python 2 tooling on the old edge node
    from urlparse import parse_qs, urlparse

LOG = logging.getLogger(__name__)

AGE_BANDS = (
    (18, 24, "18-24"),
    (25, 34, "25-34"),
    (35, 44, "35-44"),
    (45, 54, "45-54"),
    (55, 64, "55-64"),
)
AGE_UNKNOWN = "UNKNOWN"
MIN_MEMBER_AGE = 18
MAX_PLAUSIBLE_AGE = 110

_BOT_RE = re.compile(
    r"bot\b|bot/|crawl|spider|slurp|archiver|facebookexternalhit|bingpreview|headlesschrome|"
    r"phantomjs|python-requests|python-urllib|curl/|wget/|java/|go-http-client|okhttp|"
    r"apache-httpclient|pingdom|uptimerobot|newrelicpinger|datadog|synthmart-monitor",
    re.IGNORECASE,
)
_TABLET_RE = re.compile(r"ipad|tablet|kindle|silk/|playbook|sm-t\d+|android(?!.*mobile)", re.IGNORECASE)
_MOBILE_RE = re.compile(r"mobi|iphone|ipod|android.*mobile|windows phone|blackberry|opera mini|synthmartapp",
                        re.IGNORECASE)
_BROWSER_RULES = (
    (re.compile(r"SynthMartApp/", re.IGNORECASE), "SynthMart App"),
    (re.compile(r"Edg(e|A|iOS)?/"), "Edge"),
    (re.compile(r"OPR/|Opera"), "Opera"),
    (re.compile(r"SamsungBrowser/"), "Samsung Internet"),
    (re.compile(r"CriOS/"), "Chrome"),
    (re.compile(r"FxiOS/|Firefox/"), "Firefox"),
    (re.compile(r"Chrome/|Chromium/"), "Chrome"),
    (re.compile(r"Version/[\d.]+.*Safari/"), "Safari"),
    (re.compile(r"MSIE |Trident/"), "Internet Explorer"),
)
_EMAIL_DOMAIN_RE = re.compile(r"^(?=.{4,253}$)([a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\.)+[a-z]{2,63}$")
_EXTENSION_RE = re.compile(r"\s*(?:ext\.?|extension|x|#)\s*\d{1,6}\s*$", re.IGNORECASE)
_PRODUCT_PATH_RE = re.compile(r"/(p|product|products)/|/sku\d{7}", re.IGNORECASE)


def _clean(value):
    if value is None:
        return None
    text = str(value).strip()
    return text or None


def normalize_phone(raw):
    """Normalise a North American phone number to E.164 (``+15555550123``).

    Extensions are dropped, a leading country code 1 is accepted, and numbers that are
    not valid NANP numbers (area code or exchange starting with 0/1, all digits equal)
    return ``None``.  Numbers written with a ``+`` and another country code are kept as
    E.164 when they have 8 to 15 digits.
    """
    text = _clean(raw)
    if text is None:
        return None
    text = _EXTENSION_RE.sub("", text)
    international = text.startswith("+") or text.startswith("00")
    digits = re.sub(r"\D", "", text)
    if text.startswith("00"):
        digits = digits[2:]
    if len(digits) == 11 and digits.startswith("1"):
        digits = digits[1:]
    elif international and not digits.startswith("1"):
        return "+" + digits if 8 <= len(digits) <= 15 else None
    if len(digits) != 10:
        return None
    if digits[0] in "01" or digits[3] in "01" or len(set(digits)) == 1:
        return None
    return "+1" + digits


def hash_pii(value, salt=""):
    """SHA-256 hex digest of a trimmed, lower-cased PII value prefixed with ``salt``.

    Used for ``email_hash``/``phone_hash`` in staging; the salt is resolved from the
    ``pii.hash.salt`` alias so hashes cannot be reproduced outside the platform.
    Empty values give ``None`` so they do not all collide on the hash of "".
    """
    text = _clean(value)
    if text is None:
        return None
    payload = "%s%s" % (salt or "", text.lower())
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def email_domain(email):
    """Lower-cased domain of an e-mail address, ``None`` when the address is malformed."""
    text = _clean(email)
    if text is None or "@" not in text:
        return None
    local, _, domain = text.lower().rpartition("@")
    domain = domain.strip().rstrip(".")
    if not local or not _EMAIL_DOMAIN_RE.match(domain):
        return None
    return domain


def classify_page_type(url):
    """Map a page URL (absolute or path) to the ``page_type`` code list.

    HOME, CATEGORY, PRODUCT, SEARCH, CART, CHECKOUT, CONFIRMATION, ACCOUNT or OTHER.
    The rules follow the web store's routing table (ecom-webstore ``routes.yaml``, 2023).
    """
    text = _clean(url)
    if text is None:
        return None
    if "://" not in text and not text.startswith("/"):
        # the app SDK logs "www.synthmart.example/cart"; older pages log "cart?x=1"
        first_segment = text.split("/", 1)[0]
        text = ("//" if "." in first_segment else "/") + text
    try:
        parsed = urlparse(text)
    except ValueError:
        return "OTHER"
    path = (parsed.path or "/").lower().rstrip("/") or "/"
    query = parse_qs(parsed.query or "")
    if path in ("/", "/index.html", "/home"):
        return "SEARCH" if "q" in query else "HOME"
    if path.startswith(("/checkout/confirmation", "/order-confirmation", "/order/confirmation")) \
            or "/thank-you" in path:
        return "CONFIRMATION"
    if path.startswith("/checkout"):
        return "CHECKOUT"
    if path.startswith(("/cart", "/basket")):
        return "CART"
    if path.startswith(("/search", "/s/")) or path == "/s":
        return "SEARCH"
    if _PRODUCT_PATH_RE.search(path + "/"):
        return "PRODUCT"
    if path.startswith(("/c/", "/category/", "/dept/", "/shop/")):
        return "CATEGORY"
    if path.startswith(("/account", "/login", "/signin", "/register", "/my-", "/orders")):
        return "ACCOUNT"
    return "OTHER"


def is_bot_user_agent(ua):
    """True for crawlers, monitoring probes and scripted HTTP clients."""
    text = _clean(ua)
    if text is None:
        return False
    return bool(_BOT_RE.search(text))


def device_type_from_user_agent(ua):
    """``desktop``, ``mobile``, ``tablet`` or ``bot``; ``None`` when the user agent is missing."""
    text = _clean(ua)
    if text is None:
        return None
    if _BOT_RE.search(text):
        return "bot"
    if _TABLET_RE.search(text):
        return "tablet"
    if _MOBILE_RE.search(text):
        return "mobile"
    return "desktop"


def browser_from_user_agent(ua):
    """Browser family (Chrome, Safari, Firefox, Edge, ...); ``Bot`` for crawlers, ``Other`` otherwise."""
    text = _clean(ua)
    if text is None:
        return None
    if _BOT_RE.search(text):
        return "Bot"
    for pattern, family in _BROWSER_RULES:
        if pattern.search(text):
            return family
    return "Other"


def parse_user_agent(ua):
    """``(device_type, browser, is_bot)`` in one call - for the pure-Python validators."""
    return device_type_from_user_agent(ua), browser_from_user_agent(ua), is_bot_user_agent(ua)


def age_band(birth_year, as_of_year):
    """Age band for marketing segmentation.

    Members must be 18+, so ages under 18 (and above 110) indicate a bad birth year and
    map to ``UNKNOWN`` like missing values do.
    """
    try:
        age = int(as_of_year) - int(birth_year)
    except (TypeError, ValueError):
        return AGE_UNKNOWN
    if age < MIN_MEMBER_AGE or age > MAX_PLAUSIBLE_AGE:
        return AGE_UNKNOWN
    for low, high, label in AGE_BANDS:
        if low <= age <= high:
            return label
    return "65+"


def referrer_domain(url):
    """Host of a referrer URL without ``www.``, credentials or port; ``None`` if unusable."""
    text = _clean(url)
    if text is None:
        return None
    try:
        parsed = urlparse(text if "://" in text else "//" + text)
        host = (parsed.hostname or "").lower()
    except ValueError:
        return None
    if host.startswith("www."):
        host = host[4:]
    if not host or "." not in host:
        return None
    return host


def bucket_for_key(key, buckets):
    """Deterministic bucket ``0..buckets-1`` for ``key`` (A/B holdouts, salting hot keys).

    Takes the first 32 bits of the MD5 digest - the same scheme as ``synth_bucket()`` in
    synth-hive-udfs, so holdout groups assigned in Hive and in Spark agree.  This is a
    distribution hash, not a security control.
    """
    buckets = int(buckets)
    if buckets < 1:
        raise ValueError("buckets must be >= 1")
    if key is None:
        return 0
    digest = hashlib.md5(str(key).encode("utf-8")).hexdigest()
    return int(digest[:8], 16) % buckets


#: SQL name -> (python function, Spark return type as DDL string)
UDF_REGISTRY = OrderedDict([
    ("sa_normalize_phone", (normalize_phone, "string")),
    ("sa_hash_pii", (hash_pii, "string")),
    ("sa_email_domain", (email_domain, "string")),
    ("sa_page_type", (classify_page_type, "string")),
    ("sa_device_type", (device_type_from_user_agent, "string")),
    ("sa_browser", (browser_from_user_agent, "string")),
    ("sa_is_bot", (is_bot_user_agent, "boolean")),
    ("sa_age_band", (age_band, "string")),
    ("sa_referrer_domain", (referrer_domain, "string")),
])

_UDF_CACHE = {}


def get_udf(sql_name):
    """Column-level UDF for ``sql_name`` (built lazily so importing needs no pyspark)."""
    if sql_name not in UDF_REGISTRY:
        raise KeyError("unknown UDF %r (known: %s)" % (sql_name, ", ".join(UDF_REGISTRY)))
    if sql_name not in _UDF_CACHE:
        from pyspark.sql.functions import udf

        func, return_type = UDF_REGISTRY[sql_name]
        _UDF_CACHE[sql_name] = udf(func, return_type)
    return _UDF_CACHE[sql_name]


def register_udfs(spark, names=None):
    """Register the ``sa_*`` functions for Spark SQL; returns the registered names."""
    selected = list(names) if names else list(UDF_REGISTRY)
    registered = []
    for name in selected:
        if name not in UDF_REGISTRY:
            raise KeyError("unknown UDF %r" % name)
        func, return_type = UDF_REGISTRY[name]
        spark.udf.register(name, func, return_type)
        registered.append(name)
    LOG.debug("Registered UDFs: %s", ", ".join(registered))
    return registered
