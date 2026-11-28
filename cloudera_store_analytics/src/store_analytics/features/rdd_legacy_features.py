"""
Legacy RDD implementations of the customer frequency / monetary / recency features.

These are the original 2019 implementations from the CDH 5 / Spark 1.6 days, before the
DataFrame rewrite (features/customer_rfm.py, features/customer_ltv_history.py).  Finance
signed off the 2020 LTV deciles on numbers produced by this code, so it is kept for
reconciliation:

* ``CustomerLtvHistoryJob`` with ``--param compat_mode=true`` recomputes the monthly
  activity and the decile cut-offs through these functions and logs the agreement with the
  DataFrame path;
* the quarterly reconciliation in Jupyter_Notebooks/analytics uses the frequency RDD.

Input records are fact_sales_txn rows reduced to
``(loyalty_id, sale_dt, net_amt_usd, margin_amt_usd, is_return_txn)`` tuples.  Rows without a
loyalty id (anonymous shoppers), with unparseable amounts or belonging to excluded loyalty
ranges (employee and test cards) are dropped and counted in accumulators.

Python 3.6 / Spark 2.4 compatible; no DataFrame functions are used inside the RDD lambdas so
the same code ran on the Python 2.7 executors of the old cluster.
"""
import collections
import datetime
import logging
from decimal import Decimal, InvalidOperation

LOG = logging.getLogger(__name__)

#: loyalty id ranges that never count as customers: L999xxxxxx employee cards, L000000xxx QA cards
EXCLUDED_LOYALTY_PREFIXES = ("L999", "L000000")

#: (upper bound in days since last purchase, label); anything older is OVER_LABEL
DEFAULT_RECENCY_BUCKETS = ((30, "R0_30"), (60, "R31_60"), (90, "R61_90"), (180, "R91_180"), (365, "R181_365"))
OVER_LABEL = "R365_PLUS"

TxnRecord = collections.namedtuple("TxnRecord", "loyalty_id sale_date net_amt margin_amt is_return")
CustomerFrequency = collections.namedtuple(
    "CustomerFrequency", "txn_count return_count net_amt margin_amt first_purchase_dt last_purchase_dt")
MonthlyActivity = collections.namedtuple(
    "MonthlyActivity", "txn_cnt net_amt margin_amt first_txn_dt last_txn_dt")

ZERO = Decimal("0")


class LegacyCounters(object):
    """Accumulators for records the legacy parsers skip (read on the driver after an action)."""

    def __init__(self, sc):
        self.parsed = sc.accumulator(0)
        self.no_customer = sc.accumulator(0)
        self.bad_amount = sc.accumulator(0)
        self.bad_date = sc.accumulator(0)
        self.excluded = sc.accumulator(0)

    def as_dict(self):
        return collections.OrderedDict([
            ("parsed", self.parsed.value),
            ("no_customer", self.no_customer.value),
            ("bad_amount", self.bad_amount.value),
            ("bad_date", self.bad_date.value),
            ("excluded", self.excluded.value),
        ])

    def log(self, label):
        LOG.info("%s: %s", label, ", ".join("%s=%d" % item for item in self.as_dict().items()))


def _to_date(value):
    if value is None:
        return None
    if isinstance(value, datetime.datetime):
        return value.date()
    if isinstance(value, datetime.date):
        return value
    text = str(value).strip()[:10]
    try:
        return datetime.datetime.strptime(text, "%Y-%m-%d").date()
    except ValueError:
        return None


def _to_decimal(value):
    if value is None:
        return ZERO
    if isinstance(value, Decimal):
        return value
    try:
        return Decimal(str(value))
    except (InvalidOperation, ValueError):
        return None


def is_excluded_loyalty_id(loyalty_id, prefixes=EXCLUDED_LOYALTY_PREFIXES):
    return any(str(loyalty_id).startswith(prefix) for prefix in prefixes)


def parse_txn_record(raw, counters=None, excluded_ids=None):
    """``(loyalty_id, sale_dt, net_amt, margin_amt, is_return)`` -> TxnRecord or None."""
    loyalty_id = raw[0]
    if not loyalty_id:
        if counters is not None:
            counters.no_customer.add(1)
        return None
    if is_excluded_loyalty_id(loyalty_id) or (excluded_ids is not None and loyalty_id in excluded_ids):
        if counters is not None:
            counters.excluded.add(1)
        return None
    sale_date = _to_date(raw[1])
    if sale_date is None:
        if counters is not None:
            counters.bad_date.add(1)
        return None
    net_amt, margin_amt = _to_decimal(raw[2]), _to_decimal(raw[3])
    if net_amt is None or margin_amt is None:
        if counters is not None:
            counters.bad_amount.add(1)
        return None
    if counters is not None:
        counters.parsed.add(1)
    return TxnRecord(loyalty_id, sale_date, net_amt, margin_amt, bool(raw[4]))


def txn_frame_to_rdd(df):
    """fact_sales_txn-like DataFrame -> RDD of plain tuples for the legacy functions.

    Needs loyalty_id, sale_dt, net_amt_usd and either margin_amt_usd or margin_amt plus
    is_return_txn.
    """
    margin_col = "margin_amt_usd" if "margin_amt_usd" in df.columns else "margin_amt"
    return (df.select("loyalty_id", "sale_dt", "net_amt_usd", margin_col, "is_return_txn").rdd
              .map(lambda row: (row[0], row[1], row[2], row[3], row[4])))


def _parsed(txn_rdd, counters, excluded_ids):
    sc = txn_rdd.context
    excluded = sc.broadcast(frozenset(excluded_ids or ()))
    return (txn_rdd.map(lambda raw: parse_txn_record(raw, counters, excluded.value))
                   .filter(lambda record: record is not None))


def _merge_frequency(left, right):
    return CustomerFrequency(
        left.txn_count + right.txn_count,
        left.return_count + right.return_count,
        left.net_amt + right.net_amt,
        left.margin_amt + right.margin_amt,
        min(d for d in (left.first_purchase_dt, right.first_purchase_dt) if d is not None)
        if (left.first_purchase_dt or right.first_purchase_dt) else None,
        max(d for d in (left.last_purchase_dt, right.last_purchase_dt) if d is not None)
        if (left.last_purchase_dt or right.last_purchase_dt) else None,
    )


def _frequency_seed(record):
    purchase_dt = None if record.is_return else record.sale_date
    return CustomerFrequency(0 if record.is_return else 1, 1 if record.is_return else 0,
                             record.net_amt, record.margin_amt, purchase_dt, purchase_dt)


def legacy_customer_frequency_rdd(txn_rdd, as_of, lookback_days=365, counters=None, excluded_ids=None):
    """(loyalty_id, CustomerFrequency) over the ``lookback_days`` ending at ``as_of``.

    Returns are counted separately and their (negative) amounts netted into net/margin,
    as the 2019 RFM did; a customer with only returns in the window keeps a row with
    txn_count 0.
    """
    as_of = _to_date(as_of)
    start = as_of - datetime.timedelta(days=int(lookback_days) - 1)
    in_window = _parsed(txn_rdd, counters, excluded_ids).filter(lambda r: start <= r.sale_date <= as_of)
    return (in_window.map(lambda r: (r.loyalty_id, _frequency_seed(r)))
                     .reduceByKey(_merge_frequency))


def recency_bucket(days_since, buckets=DEFAULT_RECENCY_BUCKETS):
    if days_since is None:
        return OVER_LABEL
    for upper, label in buckets:
        if days_since <= upper:
            return label
    return OVER_LABEL


def legacy_recency_buckets(freq_rdd, as_of, buckets=DEFAULT_RECENCY_BUCKETS):
    """(loyalty_id, (recency_days, bucket_label)) from a frequency RDD."""
    as_of = _to_date(as_of)

    def to_bucket(item):
        loyalty_id, freq = item
        days = (as_of - freq.last_purchase_dt).days if freq.last_purchase_dt else None
        return loyalty_id, (days, recency_bucket(days, buckets))

    return freq_rdd.map(to_bucket)


def recency_bucket_counts(bucket_rdd):
    """{bucket_label: customers} - at most len(buckets) + 1 keys."""
    counts = bucket_rdd.map(lambda item: (item[1][1], 1)).reduceByKey(lambda a, b: a + b).collectAsMap()
    return collections.OrderedDict(sorted(counts.items()))


def _merge_activity(left, right):
    firsts = [d for d in (left.first_txn_dt, right.first_txn_dt) if d is not None]
    lasts = [d for d in (left.last_txn_dt, right.last_txn_dt) if d is not None]
    return MonthlyActivity(left.txn_cnt + right.txn_cnt, left.net_amt + right.net_amt,
                           left.margin_amt + right.margin_amt,
                           min(firsts) if firsts else None, max(lasts) if lasts else None)


def legacy_monthly_activity_rdd(txn_rdd, counters=None, excluded_ids=None):
    """((loyalty_id, 'YYYY-MM'), MonthlyActivity) - the pre-2021 input of the LTV history."""
    def to_activity(record):
        purchase_dt = None if record.is_return else record.sale_date
        key = (record.loyalty_id, record.sale_date.strftime("%Y-%m"))
        return key, MonthlyActivity(0 if record.is_return else 1, record.net_amt, record.margin_amt,
                                    purchase_dt, purchase_dt)

    return _parsed(txn_rdd, counters, excluded_ids).map(to_activity).reduceByKey(_merge_activity)


def activity_rdd_to_frame(spark, activity_rdd):
    """Monthly activity RDD -> DataFrame (loyalty_id, activity_month, txn_cnt, net_amt_usd,
    margin_amt_usd, first_txn_dt, last_txn_dt), the layout of the DataFrame path."""
    from pyspark.sql.types import DateType, DecimalType, IntegerType, StringType, StructField, StructType
    schema = StructType([
        StructField("loyalty_id", StringType(), False),
        StructField("activity_month", StringType(), False),
        StructField("txn_cnt", IntegerType(), True),
        StructField("net_amt_usd", DecimalType(18, 2), True),
        StructField("margin_amt_usd", DecimalType(18, 2), True),
        StructField("first_txn_dt", DateType(), True),
        StructField("last_txn_dt", DateType(), True),
    ])
    cent = Decimal("0.01")
    rows = activity_rdd.map(lambda item: (item[0][0], item[0][1], int(item[1].txn_cnt),
                                          item[1].net_amt.quantize(cent), item[1].margin_amt.quantize(cent),
                                          item[1].first_txn_dt, item[1].last_txn_dt))
    return spark.createDataFrame(rows, schema)


def frequency_rdd_to_frame(spark, freq_rdd):
    """Frequency RDD -> DataFrame for joins with the feature tables."""
    from pyspark.sql.types import DateType, DecimalType, IntegerType, StringType, StructField, StructType
    schema = StructType([
        StructField("loyalty_id", StringType(), False),
        StructField("txn_count", IntegerType(), True),
        StructField("return_count", IntegerType(), True),
        StructField("net_amt", DecimalType(18, 2), True),
        StructField("margin_amt", DecimalType(18, 2), True),
        StructField("first_purchase_dt", DateType(), True),
        StructField("last_purchase_dt", DateType(), True),
    ])
    cent = Decimal("0.01")
    rows = freq_rdd.map(lambda item: (item[0], int(item[1].txn_count), int(item[1].return_count),
                                      item[1].net_amt.quantize(cent), item[1].margin_amt.quantize(cent),
                                      item[1].first_purchase_dt, item[1].last_purchase_dt))
    return spark.createDataFrame(rows, schema)


def _quantile(sorted_values, q):
    """Nearest-rank quantile of an ascending list (the 2019 spreadsheet definition)."""
    if not sorted_values:
        return None
    index = int(round(q * (len(sorted_values) - 1)))
    return sorted_values[max(0, min(len(sorted_values) - 1, index))]


def collect_customer_summary(freq_rdd, value_field="margin_amt", n_buckets=10, top_n=20):
    """Exact decile cut-offs, totals and top customers of a per-customer RDD.

    Brings every (loyalty_id, CustomerFrequency) pair to the driver and works on the plain
    Python list: exact nearest-rank cut-offs reproduce the 2020 sign-off numbers to the cent,
    which approxQuantile does not.  Returns::

        {"customers", "total_net_amt", "total_margin_amt", "thresholds" (n_buckets - 1
         ascending cut-offs of value_field), "top_customers" [(loyalty_id, value)],
         "zero_or_negative"}
    """
    rows = freq_rdd.collect()
    values = []
    total_net, total_margin, non_positive = ZERO, ZERO, 0
    for loyalty_id, freq in rows:
        value = getattr(freq, value_field)
        values.append((value, loyalty_id))
        total_net += freq.net_amt
        total_margin += freq.margin_amt
        if value <= 0:
            non_positive += 1
    values.sort()
    ordered = [value for value, _ in values]
    thresholds = [_quantile(ordered, float(k) / n_buckets) for k in range(1, n_buckets)]
    top = [(loyalty_id, value) for value, loyalty_id in reversed(values[-int(top_n):])] if top_n else []
    summary = collections.OrderedDict([
        ("customers", len(rows)),
        ("total_net_amt", total_net),
        ("total_margin_amt", total_margin),
        ("thresholds", thresholds),
        ("top_customers", top),
        ("zero_or_negative", non_positive),
    ])
    LOG.info("Customer summary: %d customers, margin %s, %d with zero/negative %s", len(rows), total_margin,
             non_positive, value_field)
    return summary


def assign_legacy_decile(value, thresholds):
    """1..len(thresholds)+1 for ``value`` against ascending cut-offs (ties go to the lower bucket)."""
    if value is None:
        return None
    decile = 1
    for cut in thresholds:
        if cut is not None and value > cut:
            decile += 1
    return decile


def legacy_deciles_rdd(freq_rdd, thresholds, value_field="margin_amt"):
    """(loyalty_id, decile) using cut-offs from :func:`collect_customer_summary` (broadcast)."""
    cuts = freq_rdd.context.broadcast(list(thresholds))
    return freq_rdd.map(lambda item: (item[0], assign_legacy_decile(getattr(item[1], value_field), cuts.value)))


def decile_agreement(legacy_rdd, current_pairs_rdd):
    """Share (percent) of customers whose legacy and current decile agree, plus the count compared."""
    joined = legacy_rdd.join(current_pairs_rdd)
    compared = joined.count()
    if not compared:
        return None, 0
    agree = joined.filter(lambda item: item[1][0] == item[1][1]).count()
    return round(100.0 * agree / compared, 2), compared
