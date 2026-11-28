# -*- coding: utf-8 -*-
"""
Hive/Spark SQL UDFs of the 1.x code base (2019).

These helpers were registered on the HiveContext by old_sales_aggregator.py and the
original daily mailer.  They were superseded by common/udfs.py (``sa_*`` functions) and by
the dim_product / dim_store attributes, but the v1 aggregation still calls them, so the
module stays importable under both interpreters (the CDH 5 parcel shipped Python 2.7).

The category remap and region override tables used to live in Hive; since RDE-214 they
are read from a YAML file deployed next to the job (``legacy_mappings.yaml``) so that the
merchandising team could edit them without a DDL change.

    from store_analytics.legacy.deprecated_udfs import register_legacy_udfs
    register_legacy_udfs(hive_context, "/apps/synthmart/python/legacy_mappings.yaml")
"""
from __future__ import absolute_import, division, print_function

import datetime
import logging
import os
import re

import yaml

LOG = logging.getLogger(__name__)

DEFAULT_MAPPING_FILE = "/apps/synthmart/python/legacy_mappings.yaml"
LOCAL_MAPPING_FALLBACK = os.path.join(os.path.dirname(os.path.abspath(__file__)), "legacy_mappings.yaml")

# Category codes before the 2020 hierarchy clean-up (RDE-402) -> current category codes.
# The YAML file can extend / override this table.
BUILTIN_CATEGORY_REMAP = {
    "C1011": "C1010",   # organic produce merged into Fresh Produce
    "C1021": "C1020",   # cheese counter merged into Dairy
    "C1041": "C1040",   # international foods -> Pantry
    "C2011": "C2010",   # small appliances -> Kitchen
    "C3011": "C3010",   # womens accessories -> Womens
    "C4011": "C4010",   # home audio -> Audio
    "C4021": "C4020",   # phone cases -> Mobile Accessories
    "C8011": "C8010",   # first aid -> OTC Health
}

# Stores that moved region in the 2021 re-org.  v1 reports were produced with the old
# region so the overrides are applied to historical dates only.
BUILTIN_REGION_OVERRIDES = {
    "S0107": {"region_cd": "R02", "until": "2021-02-27"},
    "S0111": {"region_cd": "R03", "until": "2021-02-27"},
}

MARGIN_BUCKETS = (
    (0.0, "NEGATIVE"),
    (0.10, "LOW"),
    (0.25, "STANDARD"),
    (0.40, "HIGH"),
)

_UPC_DIGITS = re.compile(r"[^0-9]")
_mapping_cache = {}


def load_legacy_mappings(path=None):
    """Read the category remap / region override file (cached per path).

    The file looks like::

        category_remap:
          C1011: C1010
        region_overrides:
          S0107: {region_cd: R02, until: 2021-02-27}
        margin_buckets: [[0.0, NEGATIVE], [0.12, LOW], ...]
    """
    path = path or DEFAULT_MAPPING_FILE
    if path in _mapping_cache:
        return _mapping_cache[path]
    if not os.path.exists(path):
        if os.path.exists(LOCAL_MAPPING_FALLBACK):
            LOG.warning("Mapping file %s not found, using %s", path, LOCAL_MAPPING_FALLBACK)
            path = LOCAL_MAPPING_FALLBACK
        else:
            LOG.warning("No legacy mapping file found; using built-in tables only")
            _mapping_cache[path] = {}
            return _mapping_cache[path]
    # TODO(KM): this file is edited by hand by merchandising; switch to safe_load + schema check
    mappings = yaml.load(open(path)) or {}
    if not isinstance(mappings, dict):
        raise ValueError("legacy mapping file %s must contain a mapping" % path)
    _mapping_cache[path] = mappings
    LOG.info("Loaded legacy mappings from %s: %s", path, ", ".join(sorted(mappings.keys())))
    return mappings


def category_remap_table(path=None):
    table = dict(BUILTIN_CATEGORY_REMAP)
    table.update(load_legacy_mappings(path).get("category_remap") or {})
    return table


def region_override_table(path=None):
    table = dict(BUILTIN_REGION_OVERRIDES)
    table.update(load_legacy_mappings(path).get("region_overrides") or {})
    return table


def margin_bucket_table(path=None):
    configured = load_legacy_mappings(path).get("margin_buckets")
    if not configured:
        return MARGIN_BUCKETS
    return tuple(sorted((float(lower), str(label)) for lower, label in configured))


# ---------------------------------------------------------------------------------------
# plain functions (wrapped as UDFs below)
# ---------------------------------------------------------------------------------------
def remap_category(category_cd, table=None):
    """Old category code -> current code; unknown codes pass through upper-cased."""
    if category_cd is None:
        return None
    code = str(category_cd).strip().upper()
    table = BUILTIN_CATEGORY_REMAP if table is None else table
    return table.get(code, code)


def dept_from_category(category_cd):
    """``C1010`` -> ``D10`` (the department is encoded in the category code)."""
    if not category_cd or len(str(category_cd)) < 3:
        return None
    return "D" + str(category_cd)[1:3]


def legacy_region(store_id, region_cd, business_date, overrides=None):
    """Region a store belonged to on ``business_date`` (v1 reports used the old regions)."""
    if store_id is None:
        return region_cd
    overrides = BUILTIN_REGION_OVERRIDES if overrides is None else overrides
    override = overrides.get(str(store_id))
    if not override or business_date is None:
        return region_cd
    until = str(override.get("until") or "")
    if str(business_date)[:10] <= until:
        return override.get("region_cd", region_cd)
    return region_cd


def margin_bucket(net_amt, cost_amt, buckets=None):
    """Margin band of a sale: NEGATIVE / LOW / STANDARD / HIGH (None without sales)."""
    if net_amt is None or cost_amt is None:
        return None
    try:
        net = float(net_amt)
        cost = float(cost_amt)
    except (TypeError, ValueError):
        return None
    if net == 0:
        return None
    pct = (net - cost) / net
    label = "NEGATIVE"
    for lower, name in (buckets or MARGIN_BUCKETS):
        if pct >= lower:
            label = name
    return label


def clean_upc(raw):
    """Digits only, left padded to 12; EAN-13 with a leading 0 is shortened to UPC-A."""
    if raw is None:
        return None
    digits = _UPC_DIGITS.sub("", str(raw))
    if not digits:
        return None
    if len(digits) == 13 and digits.startswith("0"):
        digits = digits[1:]
    if len(digits) > 12:
        return None
    return digits.zfill(12)


def upc_check_digit_ok(upc):
    upc = clean_upc(upc)
    if upc is None:
        return False
    odd = sum(int(d) for d in upc[0:11:2])
    even = sum(int(d) for d in upc[1:11:2])
    return (10 - ((odd * 3 + even) % 10)) % 10 == int(upc[11])


def _fiscal_year_start(year):
    # Sunday closest to Feb 1 -- same rule as common/date_utils, duplicated here in 2019
    feb1 = datetime.date(year, 2, 1)
    offset = (feb1.weekday() + 1) % 7      # days since the previous Sunday
    if offset <= 3:
        return feb1 - datetime.timedelta(days=offset)
    return feb1 + datetime.timedelta(days=7 - offset)


def fiscal_week_of(date_value):
    """Fiscal week (1..53) of a date or ``YYYY-MM-DD`` string."""
    if date_value is None:
        return None
    if isinstance(date_value, datetime.datetime):
        d = date_value.date()
    elif isinstance(date_value, datetime.date):
        d = date_value
    else:
        try:
            d = datetime.datetime.strptime(str(date_value)[:10], "%Y-%m-%d").date()
        except ValueError:
            return None
    start = _fiscal_year_start(d.year)
    if d < start:
        start = _fiscal_year_start(d.year - 1)
    return (d - start).days // 7 + 1


def tender_group(tender_type):
    if tender_type in ("CREDIT", "DEBIT"):
        return "CARD"
    if tender_type in ("GIFT_CARD", "STORE_CREDIT"):
        return "STORED_VALUE"
    if tender_type == "MOBILE_WALLET":
        return "DIGITAL"
    return tender_type or "UNKNOWN"


def safe_pct(numerator, denominator):
    try:
        if denominator in (None, 0) or numerator is None:
            return None
        return round(100.0 * float(numerator) / float(denominator), 4)
    except (TypeError, ValueError, ZeroDivisionError):
        return None


# ---------------------------------------------------------------------------------------
# registration
# ---------------------------------------------------------------------------------------
def register_legacy_udfs(sql_context, mapping_file=None):
    """Register the v1 UDFs on a HiveContext / SQLContext; returns the registered names.

    The mapping tables are resolved on the driver and captured in the closures, so the
    YAML file does not have to exist on the executors.
    """
    from pyspark.sql.types import BooleanType, DoubleType, IntegerType, StringType

    remap = category_remap_table(mapping_file)
    overrides = region_override_table(mapping_file)
    buckets = margin_bucket_table(mapping_file)

    functions = [
        ("v1_remap_category", lambda c: remap_category(c, remap), StringType()),
        ("v1_dept_from_category", dept_from_category, StringType()),
        ("v1_legacy_region", lambda s, r, d: legacy_region(s, r, d, overrides), StringType()),
        ("v1_margin_bucket", lambda n, c: margin_bucket(n, c, buckets), StringType()),
        ("v1_clean_upc", clean_upc, StringType()),
        ("v1_upc_ok", upc_check_digit_ok, BooleanType()),
        ("v1_fiscal_week", fiscal_week_of, IntegerType()),
        ("v1_tender_group", tender_group, StringType()),
        ("v1_safe_pct", safe_pct, DoubleType()),
    ]
    registered = []
    for name, func, return_type in functions:
        if hasattr(sql_context, "registerFunction"):
            sql_context.registerFunction(name, func, return_type)
        else:
            sql_context.udf.register(name, func, return_type)
        registered.append(name)
    LOG.info("Registered %d legacy UDFs", len(registered))
    return registered
