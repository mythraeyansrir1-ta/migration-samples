"""
Returns fact build: ``synth_core.fact_returns`` (partition ``return_dt``).

Step ``core.fact_returns`` of the daily_sales pipeline, after ``core.fact_sales`` (it matches
returns to the sales fact).  Source is ``synth_stage.stg_returns`` - one row per returned
SKU from the returns desk (stores) and the e-commerce returns portal (web/app).

Per return the build

* matches the original receipt / order in fact_sales_txn and fact_sales_line within
  ``business.return_match_lookback_days`` (90, the return policy) - ``match_returns_to_sales``
* takes the member from the original receipt (the returns desk does not scan loyalty cards),
* groups the reason code (BR-09) - ``classify_return_reasons``,
* converts the refund into USD with the rate of the return date,
* flags fraud suspects - ``flag_fraud_suspects``.

A return whose original sale is older than the lookback or unknown keeps ``original_txn_id``
as delivered (order id for web returns without receipt) with NULL ``original_sale_dt``.

The legacy Hive path (sql/staging/stg_returns_load.hql + legacy/hive_context_etl.py) writes
the same table for the DR runbook; the logic here is the reference.
"""
import collections
from decimal import Decimal

from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType

from store_analytics.common.constants import BASE_CURRENCY, RETURN_REASON_GROUPS
from store_analytics.common.dataframe_utils import add_audit_columns, deduplicate, to_decimal
from store_analytics.common.date_utils import add_days, format_date, parse_date
from store_analytics.common.exceptions import ConfigError, DataQualityError
from store_analytics.common.job_base import SparkJob
from store_analytics.common.table_registry import Tables
from store_analytics.engineering.core.currency_conversion import convert_to_base, load_fx_rates
from store_analytics.engineering.core.surrogate_keys import UNKNOWN_SK, lookup_surrogate_key

MONEY = DecimalType(18, 2)

DEFAULT_LOOKBACK_DAYS = 90
#: refunds above this amount without a receipt go to loss prevention (policy LP-07)
DEFAULT_NO_RECEIPT_REFUND_LIMIT = Decimal("100.00")
#: refund may exceed the paid unit price by rounding of multi-buy discounts, not more
REFUND_OVERPAY_TOLERANCE = Decimal("1.05")
NO_RECEIPT_REASON = "NO_RECEIPT"
UNKNOWN_REASON = "OTHER"

FACT_RETURN_COLUMNS = (
    "return_id", "original_txn_id", "original_sale_dt", "channel", "store_sk", "store_id", "product_sk", "sku_id",
    "customer_sk", "loyalty_id", "return_qty", "refund_amt", "refund_amt_usd", "return_reason_cd",
    "return_reason_group", "condition_cd", "restock_flag", "days_since_purchase", "is_fraud_suspect", "load_ts",
    "return_dt",
)

#: fraud rule codes, in evaluation order (the first matching one is reported)
FRAUD_RULES = ("NO_RECEIPT_HIGH_VALUE", "QTY_EXCEEDS_PURCHASE", "REFUND_EXCEEDS_PAID", "OUTSIDE_POLICY",
               "SERIAL_RETURNER")
#: members with at least this many returns in SERIAL_WINDOW_DAYS are reported (LP-11)
SERIAL_MIN_RETURNS = 5
SERIAL_WINDOW_DAYS = 30


def _reason_group_map():
    entries = []
    for code, group in sorted(RETURN_REASON_GROUPS.items()):
        entries.extend([F.lit(code), F.lit(group)])
    return F.create_map(*entries)


def classify_return_reasons(returns_df, reason_col="return_reason_cd"):
    """Normalise the reason code and add ``return_reason_group`` (BR-09).

    Codes are trimmed and upper-cased; codes the returns desk invented locally (``BROKEN``,
    free text in older store systems) become ``OTHER`` so the group is never NULL.  The
    original code is kept in ``raw_reason_cd`` for the returns pattern analysis.
    """
    group_map = _reason_group_map()
    normalized = F.upper(F.trim(F.col(reason_col)))
    known = group_map[normalized].isNotNull()
    return (returns_df
            .withColumn("raw_reason_cd", F.col(reason_col))
            .withColumn(reason_col, F.when(known, normalized).otherwise(F.lit(UNKNOWN_REASON)))
            .withColumn("return_reason_group", F.coalesce(group_map[F.col(reason_col)], F.lit(UNKNOWN_REASON))))


def prepare_returns(stage_df):
    """Stage rows to process: one row per return id (latest load wins), keys trimmed."""
    latest = deduplicate(stage_df, ["return_id"], ["load_ts", "ingest_dt"], keep="last")
    blank_to_null = lambda name: F.when(F.trim(F.col(name)) == "", F.lit(None)).otherwise(F.trim(F.col(name)))  # noqa
    return (latest
            .withColumn("original_txn_id", blank_to_null("original_txn_id"))
            .withColumn("original_order_id", blank_to_null("original_order_id"))
            .withColumn("channel", F.upper(F.coalesce(F.col("channel"), F.lit("STORE"))))
            .withColumn("return_qty", F.abs(F.col("return_qty")).cast("int"))
            .withColumn("refund_amt", F.abs(F.col("refund_amt")).cast(MONEY))
            .withColumn("return_dt", F.coalesce(F.col("return_dt"), F.date_format(F.col("return_ts"), "yyyy-MM-dd"))))


def match_returns_to_sales(returns_df, sales_txn_df, sales_line_df=None, lookback_days=DEFAULT_LOOKBACK_DAYS):
    """Attach the original sale to every return.

    The reference is the receipt id (store returns) or the order id (web returns).  A match
    must be dated on or before the return and at most ``lookback_days`` earlier; otherwise
    the return is treated as unmatched.  Adds ``original_sale_dt``, ``loyalty_id`` (member
    of the original sale), ``days_since_purchase`` and - when ``sales_line_df`` is given -
    ``purchased_qty`` and ``paid_unit_net`` of the returned SKU on that receipt.
    ``original_txn_id`` becomes the receipt id or, failing that, the order id.
    """
    reference = F.coalesce(F.col("original_txn_id"), F.col("original_order_id"))
    returns = returns_df.withColumn("original_txn_id", reference)
    txns = sales_txn_df.select(
        F.col("txn_id").alias("_m_txn_id"),
        F.col("sale_dt").alias("_m_sale_dt"),
        F.col("sale_ts").alias("_m_sale_ts"),
        F.col("loyalty_id").alias("_m_loyalty_id"),
        F.col("store_id").alias("_m_store_id"),
    ).where(F.col("_m_txn_id").isNotNull())
    # a receipt id can repeat after a register reset; keep the most recent sale before the return
    joined = returns.join(txns, F.col("original_txn_id") == F.col("_m_txn_id"), "left")
    sale_date = F.to_date(F.col("_m_sale_ts"))
    return_date = F.to_date(F.col("return_ts"))
    valid = (sale_date <= return_date) & (F.datediff(return_date, sale_date) <= int(lookback_days))
    joined = joined.withColumn("_m_valid", F.coalesce(valid, F.lit(False)))
    pick = Window.partitionBy("return_id").orderBy(F.col("_m_valid").desc(), F.col("_m_sale_ts").desc_nulls_last())
    matched = joined.withColumn("_m_rank", F.row_number().over(pick)).where(F.col("_m_rank") == 1)
    matched = (matched
               .withColumn("original_sale_dt", F.when(F.col("_m_valid"), F.col("_m_sale_dt")))
               .withColumn("loyalty_id", F.when(F.col("_m_valid"), F.col("_m_loyalty_id")))
               .withColumn("days_since_purchase",
                           F.when(F.col("_m_valid"), F.datediff(return_date, sale_date)).cast("int"))
               .withColumn("original_store_id", F.when(F.col("_m_valid"), F.col("_m_store_id")))
               .withColumn("is_matched", F.col("_m_valid")))
    matched = matched.drop("_m_txn_id", "_m_sale_dt", "_m_sale_ts", "_m_loyalty_id", "_m_store_id", "_m_valid",
                           "_m_rank")
    if sales_line_df is None:
        return matched.withColumn("purchased_qty", F.lit(None).cast("int")) \
                      .withColumn("paid_unit_net", F.lit(None).cast(MONEY))
    lines = (sales_line_df.where(F.col("qty") > 0)
             .groupBy(F.col("txn_id").alias("_l_txn_id"), F.col("sku_id").alias("_l_sku_id"))
             .agg(F.sum("qty").cast("int").alias("purchased_qty"), F.sum("net_amt").alias("_l_net")))
    lines = lines.withColumn("paid_unit_net", to_decimal(F.col("_l_net") / F.col("purchased_qty"), 18, 2))
    condition = (F.col("original_txn_id") == F.col("_l_txn_id")) & (F.col("sku_id") == F.col("_l_sku_id")) & \
        F.col("is_matched")
    return (matched.join(lines, condition, "left")
            .drop("_l_txn_id", "_l_sku_id", "_l_net"))


def serial_returners(history_df, current_df, as_of, days=SERIAL_WINDOW_DAYS, min_returns=SERIAL_MIN_RETURNS):
    """Loyalty ids with ``min_returns`` or more returns in the ``days`` up to ``as_of``.

    ``history_df`` is fact_returns of the earlier days (return_id, loyalty_id, return_dt),
    ``current_df`` the returns being built (already matched, so they carry the member).  A
    return id present in both counts once - a rebuilt partition must not double count.
    """
    start = format_date(add_days(parse_date(as_of), -int(days) + 1))
    end = format_date(parse_date(as_of))
    columns = ["return_id", "loyalty_id", "return_dt"]
    history = history_df.select(*columns).join(current_df.select("return_id"), "return_id", "left_anti")
    window = history.unionByName(current_df.select(*columns)).where(
        F.col("loyalty_id").isNotNull() & F.col("return_dt").between(start, end))
    return (window.groupBy("loyalty_id").agg(F.countDistinct("return_id").alias("returns_in_window"))
            .where(F.col("returns_in_window") >= int(min_returns)))


def flag_fraud_suspects(returns_df, no_receipt_limit=DEFAULT_NO_RECEIPT_REFUND_LIMIT,
                        policy_days=DEFAULT_LOOKBACK_DAYS, overpay_tolerance=REFUND_OVERPAY_TOLERANCE,
                        serial_df=None):
    """``is_fraud_suspect`` plus the rule that fired (``fraud_rule_cd``).

    1. NO_RECEIPT_HIGH_VALUE  no-receipt return refunded above ``no_receipt_limit``
    2. QTY_EXCEEDS_PURCHASE   more units returned than bought on the matched receipt
    3. REFUND_EXCEEDS_PAID    refund above the paid unit net x qty (+5 % multi-buy rounding)
    4. OUTSIDE_POLICY         matched sale older than the return policy (manager override)
    5. SERIAL_RETURNER        member listed in ``serial_df`` (see :func:`serial_returners`)

    Loss prevention reviews the suspects weekly; the flag never blocks the refund itself.
    """
    limit = F.lit(str(no_receipt_limit)).cast(MONEY)
    tolerance = F.lit(str(overpay_tolerance)).cast("decimal(9,4)")
    rule = (F.when((F.col("return_reason_cd") == NO_RECEIPT_REASON) & (F.col("refund_amt") > limit),
                   F.lit(FRAUD_RULES[0]))
            .when(F.col("purchased_qty").isNotNull() & (F.col("return_qty") > F.col("purchased_qty")),
                  F.lit(FRAUD_RULES[1]))
            .when(F.col("paid_unit_net").isNotNull() &
                  (F.col("refund_amt") > F.col("paid_unit_net") * F.col("return_qty") * tolerance),
                  F.lit(FRAUD_RULES[2]))
            .when(F.col("days_since_purchase") > int(policy_days), F.lit(FRAUD_RULES[3])))
    frame = returns_df
    if serial_df is not None:
        serial = serial_df.select(F.col("loyalty_id").alias("_sr_loyalty_id"), F.lit(True).alias("_sr_flag"))
        frame = frame.join(F.broadcast(serial), F.col("loyalty_id") == F.col("_sr_loyalty_id"), "left") \
                     .drop("_sr_loyalty_id")
        rule = F.coalesce(rule, F.when(F.col("_sr_flag"), F.lit(FRAUD_RULES[4])))
    frame = frame.withColumn("fraud_rule_cd", rule)
    if "_sr_flag" in frame.columns:
        frame = frame.drop("_sr_flag")
    return (frame
            .withColumn("is_fraud_suspect", F.col("fraud_rule_cd").isNotNull()))


def attach_return_keys(returns_df, stores_df, products_df, customers_df):
    """store_sk (SCD1), product_sk / customer_sk as-of ``return_ts``, store currency."""
    keyed = lookup_surrogate_key(returns_df, stores_df, ["store_id"], ["store_id"], "store_sk", broadcast=True)
    keyed = lookup_surrogate_key(keyed, products_df, ["sku_id"], ["sku_id"], "product_sk", as_of_col="return_ts")
    keyed = lookup_surrogate_key(keyed, customers_df, ["loyalty_id"], ["loyalty_id"], "customer_sk",
                                 as_of_col="return_ts")
    keyed = keyed.withColumn("customer_sk", F.when(F.col("loyalty_id").isNull(), F.lit(UNKNOWN_SK).cast("bigint"))
                             .otherwise(F.col("customer_sk")))
    currencies = stores_df.select(F.col("store_id").alias("_c_store_id"),
                                  F.col("currency_cd").alias("currency_cd")).dropDuplicates(["_c_store_id"])
    return (keyed.join(F.broadcast(currencies), F.col("store_id") == F.col("_c_store_id"), "left")
            .drop("_c_store_id")
            .withColumn("currency_cd", F.coalesce(F.col("currency_cd"), F.lit(BASE_CURRENCY))))


def convert_refunds(returns_df, fx_df):
    """``refund_amt_usd`` with the rate of the return date (store currency)."""
    converted = convert_to_base(returns_df, {"refund_amt": "refund_amt_usd"}, "currency_cd", "return_dt", fx_df,
                                rate_out_col="fx_rate_to_usd")
    return converted


def finalize_returns(returns_df):
    return add_audit_columns(returns_df).select(*FACT_RETURN_COLUMNS)


def return_profile(returns_df):
    """Counts per reason group and channel for the run log (a dozen rows)."""
    rows = (returns_df.groupBy("return_dt", "channel", "return_reason_group")
            .agg(F.count(F.lit(1)).alias("returns"), F.sum("refund_amt_usd").alias("refund_usd"))
            .orderBy("return_dt", "channel", "return_reason_group").collect())
    return [(r["return_dt"], r["channel"], r["return_reason_group"], int(r["returns"]), float(r["refund_usd"] or 0))
            for r in rows]


class FactReturnsBuildJob(SparkJob):
    """Build fact_returns for the run date (plus late arriving return dates)."""

    job_name = "build_fact_returns"
    pipeline = "daily_sales"
    input_tables = (
        Tables.STG_RETURNS,
        Tables.FACT_SALES_TXN,
        Tables.FACT_SALES_LINE,
        Tables.FACT_RETURNS,
        Tables.DIM_STORE,
        Tables.DIM_PRODUCT,
        Tables.DIM_CUSTOMER,
        Tables.STG_FX_RATES,
    )
    output_tables = (Tables.FACT_RETURNS,)
    spark_profile = "medium"

    def __init__(self, spark, config, run_date, dry_run=False, params=None):
        super(FactReturnsBuildJob, self).__init__(spark, config, run_date, dry_run=dry_run, params=params)
        self.lookback_days = self.param(
            "lookback_days", self.config.get_int("business.return_match_lookback_days", DEFAULT_LOOKBACK_DAYS),
            cast=int)
        if self.lookback_days <= 0:
            raise ConfigError("return_match_lookback_days must be positive", key="business.return_match_lookback_days")
        self.no_receipt_limit = Decimal(str(self.param("no_receipt_refund_limit", DEFAULT_NO_RECEIPT_REFUND_LIMIT)))
        self.window_days = self.config.get_int("business.late_arrival_window_days", 7)
        self.max_unmatched_pct = self.param("max_unmatched_receipt_pct", 15.0, cast=float)
        self._late_handler = None

    def late_handler(self):
        if self._late_handler is None:
            from store_analytics.engineering.late_arriving_handler import LateArrivingHandler
            self._late_handler = LateArrivingHandler(self.spark, self.config)
        return self._late_handler

    def target_dates(self):
        """Run date plus return dates inside the window that received rows with today's file."""
        dates = {self.run_date_str}
        if not self.param("late_arrivals", True, cast=bool):
            return sorted(dates)
        oldest = format_date(add_days(self.run_date, -self.window_days))
        fresh = self.read_table(Tables.STG_RETURNS,
                                "return_dt BETWEEN '%s' AND '%s' AND ingest_dt = '%s'"
                                % (oldest, self.run_date_str, self.run_date_str),
                                columns=["return_id", "return_dt", "ingest_dt"])
        late = self.late_handler().late_partitions(fresh, "return_dt", self.run_date, window_days=self.window_days)
        if late:
            self.logger.info("Late returns for %s; rebuilding those partitions too", ", ".join(late))
        dates.update(late)
        self.add_metric("late_partitions", ",".join(sorted(late)) or "-")
        return sorted(dates)

    def read_inputs(self, dates):
        first, last = dates[0], dates[-1]
        sales_start = format_date(add_days(parse_date(first), -self.lookback_days))
        sales_filter = "sale_dt BETWEEN '%s' AND '%s'" % (sales_start, last)
        return {
            "returns": self.read_table(Tables.STG_RETURNS, {"return_dt": list(dates)}),
            "txns": self.read_table(Tables.FACT_SALES_TXN, sales_filter,
                                    columns=["txn_id", "store_id", "sale_dt", "sale_ts", "loyalty_id"]),
            "lines": self.read_table(Tables.FACT_SALES_LINE, sales_filter,
                                     columns=["txn_id", "sku_id", "qty", "net_amt", "sale_dt"]),
            "stores": self.read_table(Tables.DIM_STORE),
            "products": self.read_table(Tables.DIM_PRODUCT, columns=["product_sk", "sku_id", "effective_start_ts",
                                                                     "effective_end_ts", "is_current"]),
            "customers": self.read_table(Tables.DIM_CUSTOMER, columns=["customer_sk", "loyalty_id",
                                                                       "effective_start_ts", "effective_end_ts",
                                                                       "is_current"]),
            "fx": load_fx_rates(self.read_table, first, last, to_currency=BASE_CURRENCY),
            "history": self.read_table(Tables.FACT_RETURNS,
                                       "return_dt BETWEEN '%s' AND '%s'"
                                       % (format_date(add_days(parse_date(first), -SERIAL_WINDOW_DAYS)), last),
                                       columns=["return_id", "loyalty_id", "return_dt"]),
        }

    def build(self, inputs):
        returns = prepare_returns(inputs["returns"])
        returns = classify_return_reasons(returns)
        returns = self.persist(match_returns_to_sales(returns, inputs["txns"], inputs["lines"],
                                                      lookback_days=self.lookback_days))
        serial = serial_returners(inputs["history"], returns, self.run_date,
                                  min_returns=self.param("serial_min_returns", SERIAL_MIN_RETURNS, cast=int))
        returns = flag_fraud_suspects(returns, no_receipt_limit=self.no_receipt_limit, policy_days=self.lookback_days,
                                      serial_df=serial)
        returns = attach_return_keys(returns, inputs["stores"], inputs["products"], inputs["customers"])
        return convert_refunds(returns, inputs["fx"])

    def validate(self, returns):
        row = returns.agg(
            F.count(F.lit(1)).alias("returns"),
            F.sum(F.when(F.col("store_sk") == UNKNOWN_SK, 1).otherwise(0)).alias("unknown_store"),
            F.sum(F.when(F.col("product_sk") == UNKNOWN_SK, 1).otherwise(0)).alias("unknown_product"),
            F.sum(F.when(F.col("refund_amt_usd").isNull(), 1).otherwise(0)).alias("missing_fx"),
            F.sum(F.when(F.col("original_txn_id").isNotNull() & ~F.col("is_matched"), 1).otherwise(0))
             .alias("unmatched_reference"),
            F.sum(F.when(F.col("is_matched"), 1).otherwise(0)).alias("matched"),
            F.sum(F.when(F.col("is_fraud_suspect"), 1).otherwise(0)).alias("fraud_suspects"),
            F.sum(F.when(F.col("raw_reason_cd") != F.col("return_reason_cd"), 1).otherwise(0)).alias("recoded"),
            F.sum(F.when(F.col("original_store_id").isNotNull() & (F.col("original_store_id") != F.col("store_id")),
                         1).otherwise(0)).alias("cross_store"),
            F.sum(F.when(F.col("restock_flag") & (F.col("condition_cd") == "NEW"), F.col("refund_amt_usd"))
                  .otherwise(F.lit(0))).alias("restockable_usd"),
        ).collect()[0]
        counts = dict((k, int(row[k] or 0)) for k in row.asDict() if k != "restockable_usd")
        for key, value in counts.items():
            self.add_metric("returns_%s" % key if key != "returns" else "fact_returns", value)
        self.add_metric("returns_restockable_usd", float(row["restockable_usd"] or 0))
        if counts["cross_store"]:
            self.logger.info("%d return(s) taken back at a different store than the sale", counts["cross_store"])
        if counts["unknown_store"]:
            raise DataQualityError("%d return(s) for stores missing in dim_store" % counts["unknown_store"],
                                   rule_id="FRT_STORE_SK", details=counts)
        if counts["missing_fx"]:
            raise DataQualityError("%d return(s) without FX rate" % counts["missing_fx"], rule_id="FRT_FX_RATE",
                                   details=counts)
        with_reference = counts["matched"] + counts["unmatched_reference"]
        unmatched_pct = round(100.0 * counts["unmatched_reference"] / with_reference, 4) if with_reference else 0.0
        self.add_metric("returns_unmatched_pct", unmatched_pct)
        if unmatched_pct > self.max_unmatched_pct:
            # usually fact_sales was not rebuilt for a late day; matching again fixes it
            self.logger.warning("%.2f%% of the returns with a receipt/order reference found no sale in the last "
                                "%d days", unmatched_pct, self.lookback_days)
        if counts["recoded"]:
            self.logger.info("%d return reason code(s) normalised to %s", counts["recoded"], UNKNOWN_REASON)
        return counts

    def execute(self):
        dates = self.target_dates()
        inputs = self.read_inputs(dates)
        returns = self.persist(self.build(inputs))
        counts = self.validate(returns)
        if counts["returns"] == 0:
            return self.skip("no returns staged for %s" % ", ".join(dates))
        fraud = dict((r["fraud_rule_cd"], int(r["count"])) for r in
                     returns.where(F.col("is_fraud_suspect")).groupBy("fraud_rule_cd").count().collect())
        for rule in FRAUD_RULES:
            self.add_metric("fraud_%s" % rule.lower(), fraud.get(rule, 0))
        for return_dt, channel, group, count, refund in return_profile(returns):
            self.logger.info("return_dt=%s %-5s %-11s %4d returns %10.2f USD", return_dt, channel, group, count,
                             refund)
        self.write_table(finalize_returns(returns), Tables.FACT_RETURNS, partition_cols=["return_dt"])
        return collections.OrderedDict([("return_dates", ",".join(dates))])


if __name__ == "__main__":  # pragma: no cover
    import sys
    sys.exit(FactReturnsBuildJob.main())
