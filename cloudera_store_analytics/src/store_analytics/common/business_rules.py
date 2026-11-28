"""Reference implementation of the retail business rules.

These rules are shared by three consumers and must stay in step:

* the Spark jobs (called directly, through UDFs or re-expressed as column expressions),
* the HiveQL/Impala marts under ``sql/marts`` (re-implemented in SQL - see the notes on
  each rule for the file that duplicates it), and
* the reports, which print the same bands and statuses.

When a rule changes, change it here first, update the SQL duplicate in the same pull
request and mention the rule id (``BR-xx``) in the CHANGELOG.  Finance signed off the
rounding and allocation rules in 2020 (RDE-640); the scoring bands belong to the data
science team (models.yaml can override them per model).

Conventions
-----------
* Money is :class:`decimal.Decimal`, rounded half-up to cents (``ROUND_HALF_UP``) - the
  same as Hive's ``round()`` and the POS receipts.  Floats are converted through their
  string form first so that ``2.675`` rounds to ``2.68`` and not ``2.67``.
* Percentages are in percent units (``31.25`` means 31.25 %) with four decimals, matching
  the ``DECIMAL(9,4)`` mart columns.  Shares and ratios used for classification (ABC
  cumulative share, coefficient of variation) are plain fractions.
* Missing inputs produce ``None`` (or the documented "unknown" value) instead of raising,
  because these functions also run inside Spark UDFs where an exception kills the task.

This module is pure Python and must not import pyspark.
"""
import datetime
import math
from collections import OrderedDict
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation

from store_analytics.common.constants import LOYALTY_TIERS, RETURN_REASON_GROUPS, SOURCE_SYSTEM_CHANNEL

CENT = Decimal("0.01")
PCT_QUANTUM = Decimal("0.0001")
ZERO = Decimal("0")
HUNDRED = Decimal("100")

#: Mirrors ``business.tax_rates`` in config/base.yaml; jobs pass the configured rates.
DEFAULT_TAX_RATES = OrderedDict([
    ("default", Decimal("0.0725")),
    ("R01", Decimal("0.0650")),
    ("R02", Decimal("0.0700")),
    ("R03", Decimal("0.0825")),
    ("R04", Decimal("0.0600")),
    ("CA", Decimal("0.1300")),
    ("FOOD", Decimal("0.0")),
    ("EXEMPT", Decimal("0.0")),
    ("RX", Decimal("0.0")),
])
STANDARD_TAX_CODE = "STD"
EXEMPT_TAX_CODES = ("FOOD", "EXEMPT", "RX")

# tiers are listed lowest first in constants.LOYALTY_TIERS
LOYALTY_TIER_RANKS = OrderedDict((tier, rank) for rank, tier in enumerate(LOYALTY_TIERS, start=1))

#: Default churn score bands (lower bounds); models.yaml ``score_bands`` overrides them.
DEFAULT_CHURN_BANDS = OrderedDict([("LOW", 0.0), ("MEDIUM", 0.35), ("HIGH", 0.6), ("CRITICAL", 0.8)])

# BR-13 elasticity thresholds (absolute value of the log-log coefficient)
ELASTICITY_INELASTIC_MAX = 0.8
ELASTICITY_UNIT_MAX = 1.2
ELASTICITY_ELASTIC_MAX = 3.0
ELASTICITY_PLAUSIBLE_MAX = 10.0
ELASTICITY_POSITIVE_TOLERANCE = 0.25
ELASTICITY_MIN_R_SQUARED = 0.10

DEFAULT_LEAD_TIME_DAYS = 7
DAYS_OF_SUPPLY_CAP = Decimal("999.99")

ABC_A_MAX_SHARE = 0.80
ABC_B_MAX_SHARE = 0.95
XYZ_X_MAX_CV = 0.5
XYZ_Y_MAX_CV = 1.0

#: Points per whole currency unit of net spend by tier (SynthRewards terms, 2022 revision).
LOYALTY_EARN_MULTIPLIERS = {"BASIC": Decimal("1.00"), "SILVER": Decimal("1.25"),
                            "GOLD": Decimal("1.50"), "PLATINUM": Decimal("2.00")}


# ---------------------------------------------------------------------------------------
# numeric helpers
# ---------------------------------------------------------------------------------------
def to_decimal(value):
    """Convert ``value`` to Decimal (``None``, NaN and infinities become ``None``)."""
    if value is None:
        return None
    if isinstance(value, Decimal):
        return None if (value.is_nan() or value.is_infinite()) else value
    if isinstance(value, bool):
        return Decimal(int(value))
    if isinstance(value, float):
        if math.isnan(value) or math.isinf(value):
            return None
        return Decimal(repr(value))
    if isinstance(value, int):
        return Decimal(value)
    text = str(value).strip().replace(",", "")
    if not text:
        return None
    try:
        result = Decimal(text)
    except InvalidOperation:
        raise ValueError("not a numeric value: %r" % (value,))
    return None if (result.is_nan() or result.is_infinite()) else result


def round_money(x):
    """BR-01: round a monetary amount half-up to cents.  ``None`` stays ``None``."""
    value = to_decimal(x)
    if value is None:
        return None
    return value.quantize(CENT, rounding=ROUND_HALF_UP)


def round_pct(x):
    """Round a percentage half-up to four decimals (``DECIMAL(9,4)`` mart columns)."""
    value = to_decimal(x)
    if value is None:
        return None
    return value.quantize(PCT_QUANTUM, rounding=ROUND_HALF_UP)


def ratio_pct(numerator, denominator):
    """``numerator / denominator`` in percent units; ``None`` when the denominator is 0/None."""
    num = to_decimal(numerator)
    den = to_decimal(denominator)
    if num is None or den is None or den == ZERO:
        return None
    return round_pct(num / den * HUNDRED)


def pct_change(current, prior):
    """Growth of ``current`` over ``prior`` in percent (YoY / WoW columns).

    The prior value is taken in absolute terms so a recovery from a negative prior (net
    returns exceeding sales) reads as growth.  ``None`` when there is no usable prior.
    """
    cur = to_decimal(current)
    pri = to_decimal(prior)
    if cur is None or pri is None or pri == ZERO:
        return None
    return round_pct((cur - pri) / abs(pri) * HUNDRED)


def convert_amount(amount, fx_rate):
    """Convert a local-currency amount with ``fx_rate`` (local -> USD) and round to cents."""
    amt = to_decimal(amount)
    rate = to_decimal(fx_rate)
    if amt is None or rate is None:
        return None
    return round_money(amt * rate)


# ---------------------------------------------------------------------------------------
# sales, tax, discount and margin rules
# ---------------------------------------------------------------------------------------
def tax_rate_for(tax_code, region_cd, rates=None):
    """BR-02 rate selection, see :func:`compute_tax`."""
    table = OrderedDict((str(k).upper(), v) for k, v in (rates or DEFAULT_TAX_RATES).items())
    code = (tax_code or STANDARD_TAX_CODE).strip().upper()
    if code != STANDARD_TAX_CODE:
        if code in table:
            return to_decimal(table[code])
        if code in EXEMPT_TAX_CODES:
            return ZERO
    region = (region_cd or "").strip().upper()
    if region and region in table:
        return to_decimal(table[region])
    default = table.get("DEFAULT", DEFAULT_TAX_RATES["default"])
    return to_decimal(default)


def compute_tax(amount, tax_code, region_cd, rates=None):
    """BR-02: sales tax on a line amount.

    Rate selection, first match wins:

    1. a non-standard tax code with its own rate (``FOOD``, ``EXEMPT``, ``RX`` are 0 %),
    2. the region rate (``R01``..``R04``; Canadian stores are passed as ``CA`` - HST),
    3. ``default``.

    Tax is computed per line and rounded half-up to cents; negative amounts (returns)
    produce negative tax, rounded away from zero on ties like the positive case.
    Duplicated in sql/staging/stg_pos_line_items_load.hql (legacy DR path).
    """
    amt = to_decimal(amount)
    if amt is None:
        return None
    return round_money(amt * tax_rate_for(tax_code, region_cd, rates))


def allocate_discount(line_amounts, txn_discount):
    """BR-03: spread a transaction-level discount over the lines of a transaction.

    The discount is split pro rata to the positive line amounts, each share rounded to
    cents; the rounding remainder goes to the largest line (first one on ties) so the
    shares always add up to the discount exactly.  Lines with zero or negative amounts
    (voided items, returns inside a sale) receive nothing.  When no line is positive the
    discount is split evenly.  Re-expressed with window functions in
    engineering/core/fact_sales_builder.py (``allocate_transaction_discounts``).
    """
    amounts = [to_decimal(a) or ZERO for a in (line_amounts or [])]
    count = len(amounts)
    if count == 0:
        return []
    discount = round_money(txn_discount)
    if discount is None or discount == ZERO:
        return [Decimal("0.00") for _ in amounts]
    weights = [a if a > ZERO else ZERO for a in amounts]
    total = sum(weights, ZERO)
    if total == ZERO:
        weights = [Decimal(1)] * count
        total = Decimal(count)
    shares = [round_money(discount * w / total) for w in weights]
    remainder = discount - sum(shares, ZERO)
    if remainder != ZERO:
        largest = max(range(count), key=lambda i: (weights[i], -i))
        shares[largest] = shares[largest] + remainder
    return shares


def margin(net, cost):
    """BR-04: gross margin amount (``net - cost``) rounded to cents."""
    n = to_decimal(net)
    c = to_decimal(cost)
    if n is None or c is None:
        return None
    return round_money(n - c)


def margin_pct(net, cost):
    """BR-05: gross margin in percent of net sales.

    ``None`` when net sales are zero or missing (no division by zero, the report shows a
    dash).  Duplicated in sql/marts/mart_daily_store_sales.hql and mart_margin_summary.hql.
    """
    n = to_decimal(net)
    c = to_decimal(cost)
    if n is None or c is None or n == ZERO:
        return None
    return round_pct((n - c) / n * HUNDRED)


def channel_from_source(source_system):
    """BR-06: sales channel for a source system code (``None`` for unknown systems)."""
    if not source_system:
        return None
    return SOURCE_SYSTEM_CHANNEL.get(str(source_system).strip().upper())


def loyalty_tier_rank(tier):
    """BR-07: ordinal rank of a SynthRewards tier (BASIC=1 ... PLATINUM=4, unknown=0)."""
    if not tier:
        return 0
    return LOYALTY_TIER_RANKS.get(str(tier).strip().upper(), 0)


def loyalty_points_earned(net_amount, tier, promo_multiplier=1):
    """BR-08: points earned on a purchase - whole currency units x tier rate x promo multiplier.

    Returns and negative amounts earn nothing (the reversal is booked as ADJUST by the
    loyalty platform).  Fractions of a point are truncated.
    """
    amount = to_decimal(net_amount)
    if amount is None or amount <= ZERO:
        return 0
    rate = LOYALTY_EARN_MULTIPLIERS.get(str(tier or "BASIC").strip().upper(), Decimal("1.00"))
    multiplier = to_decimal(promo_multiplier) or Decimal(1)
    whole_units = int(amount)
    return int(Decimal(whole_units) * rate * multiplier)


def return_reason_group(reason_cd):
    """BR-09: return reason group (QUALITY, FIT, FULFILLMENT, PREFERENCE, POLICY, OTHER)."""
    if not reason_cd:
        return "OTHER"
    return RETURN_REASON_GROUPS.get(str(reason_cd).strip().upper(), "OTHER")


def _as_date(value):
    if value is None:
        return None
    if isinstance(value, datetime.datetime):
        return value.date()
    if isinstance(value, datetime.date):
        return value
    text = str(value).strip()
    try:
        if len(text) >= 10 and text[4] == "-":
            return datetime.datetime.strptime(text[:10], "%Y-%m-%d").date()
        return datetime.datetime.strptime(text[:8], "%Y%m%d").date()
    except ValueError:
        raise ValueError("unparseable date: %r" % (value,))


def is_comparable_store(open_date, as_of_date, min_periods=13):
    """BR-10: comparable ("comp") store flag.

    A store is comparable once it has traded for ``min_periods`` complete fiscal periods
    (4-5-4 calendar) before ``as_of_date``.  The period in which the store opened only
    counts when it opened on the first day of that period.  Closing dates are handled by
    the caller (closed stores are never comparable).  Duplicated in the store dimension
    build (engineering/core/dim_store_builder.py) for the ``is_comparable`` column.
    """
    from store_analytics.common import date_utils

    opened = _as_date(open_date)
    as_of = _as_date(as_of_date)
    if opened is None or as_of is None or opened > as_of:
        return False
    if int(min_periods) <= 0:
        return True
    period = date_utils.fiscal_period_info(opened)
    cursor = opened if period.period_start == opened else period.period_end + datetime.timedelta(days=1)
    complete = 0
    while cursor <= as_of:
        period = date_utils.fiscal_period_info(cursor)
        if period.period_end > as_of:
            break
        complete += 1
        if complete >= int(min_periods):
            return True
        cursor = period.period_end + datetime.timedelta(days=1)
    return False


# ---------------------------------------------------------------------------------------
# customer rules
# ---------------------------------------------------------------------------------------
def rfm_score(value, thresholds, higher_is_better=True):
    """BR-11: quintile score 1..5 for an RFM metric.

    ``thresholds`` are the four ascending cut points (20/40/60/80th percentiles) computed
    by features/customer_rfm.py.  A value equal to a cut point falls into the lower
    bucket.  For recency (fewer days is better) pass ``higher_is_better=False``.  A missing
    value scores 1 (no activity).
    """
    if value is None:
        return 1
    cuts = [float(t) for t in thresholds]
    if len(cuts) != 4:
        raise ValueError("rfm_score expects 4 cut points, got %d" % len(cuts))
    if any(cuts[i] > cuts[i + 1] for i in range(3)):
        raise ValueError("rfm thresholds must be ascending: %r" % (cuts,))
    bucket = 1 + sum(1 for cut in cuts if float(value) > cut)
    return bucket if higher_is_better else 6 - bucket


def _check_score(name, score):
    if score is None:
        return 1
    score = int(score)
    if score < 1 or score > 5:
        raise ValueError("%s score must be between 1 and 5, got %r" % (name, score))
    return score


def rfm_segment(r, f, m):
    """BR-12: RFM segment from the three quintile scores.

    Frequency and monetary are combined into ``fm = round_half_up((f + m) / 2)``; the
    segment is then looked up on the R x FM grid (first match wins):

    ===========  ===========================  ====================
    R            FM                           segment
    ===========  ===========================  ====================
    >= 4         >= 4 and R + FM >= 9         CHAMPIONS
    >= 3         >= 4                         LOYAL
    >= 4         2..3                         POTENTIAL_LOYALIST
    5            1                            NEW
    4            1                            PROMISING
    3            <= 3                         NEED_ATTENTION
    <= 2         >= 3                         AT_RISK
    2            <= 2                         HIBERNATING
    1            <= 2                         LOST
    ===========  ===========================  ====================

    Duplicated in sql/marts/mart_customer_360.hql (legacy Hive backfill).
    """
    r = _check_score("recency", r)
    f = _check_score("frequency", f)
    m = _check_score("monetary", m)
    fm = int((Decimal(f + m) / Decimal(2)).quantize(Decimal(1), rounding=ROUND_HALF_UP))
    if r >= 4 and fm >= 4 and r + fm >= 9:
        return "CHAMPIONS"
    if r >= 3 and fm >= 4:
        return "LOYAL"
    if r >= 4 and fm >= 2:
        return "POTENTIAL_LOYALIST"
    if r == 5:
        return "NEW"
    if r == 4:
        return "PROMISING"
    if r == 3:
        return "NEED_ATTENTION"
    if fm >= 3:
        return "AT_RISK"
    if r == 2:
        return "HIBERNATING"
    return "LOST"


def _is_missing_number(value):
    if value is None:
        return True
    try:
        return math.isnan(float(value))
    except (TypeError, ValueError):
        return True


def churn_risk_band(score, bands=None):
    """BR-14: churn risk band for a calibrated churn probability.

    ``bands`` maps band name to its lower bound (``score_bands`` in models.yaml, default
    LOW 0.0 / MEDIUM 0.35 / HIGH 0.6 / CRITICAL 0.8).  The band with the highest lower
    bound not above the score wins; scores below every bound get the lowest band.
    ``None``/NaN scores return ``None`` (customer not scored).
    """
    if _is_missing_number(score):
        return None
    table = DEFAULT_CHURN_BANDS if bands is None else bands
    ordered = sorted(table.items(), key=lambda item: float(item[1]))
    if not ordered:
        raise ValueError("no churn bands configured")
    value = float(score)
    selected = ordered[0][0]
    for name, lower in ordered:
        if value >= float(lower):
            selected = name
    return selected


# ---------------------------------------------------------------------------------------
# pricing, promotion and inventory rules
# ---------------------------------------------------------------------------------------
def elasticity_band(coef, r_squared=None):
    """BR-13: price elasticity band for a log-log elasticity coefficient.

    * ``INVALID`` - no coefficient, a poor fit (r-squared below 0.10), a positive
      coefficient beyond the +0.25 noise tolerance, or an implausible magnitude (> 10).
    * ``INELASTIC`` |e| < 0.8, ``UNIT_ELASTIC`` 0.8 <= |e| <= 1.2,
      ``ELASTIC`` 1.2 < |e| <= 3.0, ``HIGHLY_ELASTIC`` |e| > 3.0.

    Duplicated in sql/marts/heavy_price_elasticity_backfill.hql.
    """
    if _is_missing_number(coef):
        return "INVALID"
    value = float(coef)
    if r_squared is not None and not _is_missing_number(r_squared) and float(r_squared) < ELASTICITY_MIN_R_SQUARED:
        return "INVALID"
    if value > ELASTICITY_POSITIVE_TOLERANCE:
        return "INVALID"
    magnitude = abs(value)
    if magnitude > ELASTICITY_PLAUSIBLE_MAX:
        return "INVALID"
    if magnitude < ELASTICITY_INELASTIC_MAX:
        return "INELASTIC"
    if magnitude <= ELASTICITY_UNIT_MAX:
        return "UNIT_ELASTIC"
    if magnitude <= ELASTICITY_ELASTIC_MAX:
        return "ELASTIC"
    return "HIGHLY_ELASTIC"


def days_of_supply(available_qty, avg_daily_units):
    """BR-15: days of supply = available units / average daily units (2 decimals, capped).

    ``None`` when there is no recent demand - an item that does not sell cannot run out.
    Negative availability (over-reserved stock) counts as zero.
    """
    available = to_decimal(available_qty)
    demand = to_decimal(avg_daily_units)
    if available is None or demand is None or demand <= ZERO:
        return None
    value = (max(available, ZERO) / demand).quantize(CENT, rounding=ROUND_HALF_UP)
    return min(value, DAYS_OF_SUPPLY_CAP)


def stockout_risk_band(days_of_supply, lead_time_days):
    """BR-16: stock-out risk band from days of supply versus supplier lead time.

    ``CRITICAL`` when out of stock or below half the lead time, ``HIGH`` below the lead
    time, ``MEDIUM`` below twice the lead time, otherwise ``LOW``.  No demand (``None``
    days of supply) is ``LOW``.  Missing or non-positive lead times default to 7 days.
    """
    lead = float(lead_time_days) if not _is_missing_number(lead_time_days) else 0.0
    if lead <= 0:
        lead = float(DEFAULT_LEAD_TIME_DAYS)
    if _is_missing_number(days_of_supply):
        return "LOW"
    dos = float(days_of_supply)
    if dos <= 0 or dos < 0.5 * lead:
        return "CRITICAL"
    if dos < lead:
        return "HIGH"
    if dos < 2 * lead:
        return "MEDIUM"
    return "LOW"


def rag_status(value, target, higher_is_better=True, amber_tolerance=0.05):
    """BR-17: RAG status of a KPI against its target (``business.kpi_targets``).

    GREEN when the target is met, AMBER when the miss is within ``amber_tolerance`` of the
    target (relative; absolute when the target is 0), RED otherwise.  ``None`` when either
    side is missing.  Duplicated in analytics/exec_kpi_builder.py for column expressions.
    """
    if _is_missing_number(value) or _is_missing_number(target):
        return None
    v = float(value)
    t = float(target)
    tolerance = abs(t) * float(amber_tolerance) if t != 0 else float(amber_tolerance)
    if higher_is_better:
        if v >= t:
            return "GREEN"
        return "AMBER" if v >= t - tolerance else "RED"
    if v <= t:
        return "GREEN"
    return "AMBER" if v <= t + tolerance else "RED"


def effectiveness_band(roi, uplift_pct):
    """BR-18: promotion effectiveness band.

    ==================  =============================================
    HIGHLY_EFFECTIVE    ROI >= 2.0 and uplift >= 25 %
    EFFECTIVE           ROI >= 1.25 (KPI target) and uplift >= 10 %
    MARGINAL            ROI >= 1.0 or uplift >= 5 %
    INEFFECTIVE         anything else (incl. negative uplift)
    INSUFFICIENT_DATA   ROI or uplift missing (no baseline)
    ==================  =============================================

    Duplicated in sql/marts/mart_promo_effectiveness.hql (history mode).
    """
    if _is_missing_number(roi) or _is_missing_number(uplift_pct):
        return "INSUFFICIENT_DATA"
    roi_value = float(roi)
    uplift = float(uplift_pct)
    if roi_value >= 2.0 and uplift >= 25.0:
        return "HIGHLY_EFFECTIVE"
    if roi_value >= 1.25 and uplift >= 10.0:
        return "EFFECTIVE"
    if roi_value >= 1.0 or uplift >= 5.0:
        return "MARGINAL"
    return "INEFFECTIVE"


def abc_class(cumulative_share):
    """BR-19: ABC class from the cumulative share of sales value (fraction 0..1).

    A up to 80 %, B up to 95 %, C for the tail and for missing values.
    """
    if _is_missing_number(cumulative_share):
        return "C"
    share = float(cumulative_share)
    if share <= ABC_A_MAX_SHARE:
        return "A"
    if share <= ABC_B_MAX_SHARE:
        return "B"
    return "C"


def xyz_class(cv):
    """BR-20: XYZ class from the coefficient of variation of weekly demand.

    X (stable) cv <= 0.5, Y (variable) cv <= 1.0, Z (erratic) above that or unknown.
    """
    if _is_missing_number(cv):
        return "Z"
    value = float(cv)
    if value <= XYZ_X_MAX_CV:
        return "X"
    if value <= XYZ_Y_MAX_CV:
        return "Y"
    return "Z"


def rating_band(rating):
    """BR-21: supplier rating band for the 0.00-5.00 vendor scorecard rating.

    PREFERRED >= 4.50, APPROVED >= 3.50, WATCHLIST >= 2.50, PROBATION below, UNRATED
    when the ERP has no rating (new suppliers).
    """
    value = to_decimal(rating)
    if value is None:
        return "UNRATED"
    if value >= Decimal("4.50"):
        return "PREFERRED"
    if value >= Decimal("3.50"):
        return "APPROVED"
    if value >= Decimal("2.50"):
        return "WATCHLIST"
    return "PROBATION"
