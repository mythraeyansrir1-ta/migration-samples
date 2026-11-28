"""
Stage POS receipt lines: synth_raw.pos_line_items_raw -> synth_stage.stg_pos_line_items.

Runs after StagePosTransactionsJob for the same delivery: the line's ``business_dt`` is taken
from its staged header so header and lines always land in the same partition (the header
job may move a night sale to the previous business day).  Lines without a staged header are
counted as orphans; they are kept by default (the header can still arrive with the next
file and fact_sales_builder joins them then) unless ``staging.pos_line_items.reject_orphans``.

Line rules (POS interface spec v4.1):

* ``ext_price = qty * unit_price`` within one cent; returns carry negative qty/ext_price
* the line discount never exceeds the extended price and has the same sign as qty
* ``return_flag`` agrees with the sign of qty (old firmware sends no flag -> derived)
* UPCs are normalised to 12 digit UPC-A: EAN-13 with a leading zero loses it, 11 digit
  scans (check digit dropped by some scanners) get the check digit appended.  A wrong check
  digit is only counted - the SKU, not the UPC, is the join key downstream.
* coupon barcodes keyed into the promo field are dropped (promo ids are PRM + 6 digits)
"""
from pyspark.sql import functions as F

from store_analytics.common.constants import TAX_CODES
from store_analytics.common.table_registry import Tables
from store_analytics.engineering.dedup_engine import LatestRecordStrategy
from store_analytics.engineering.staging.stage_base import (
    StageJob,
    clean_string,
    parse_amount,
    parse_date,
    parse_flag,
    parse_int,
    reject_rule,
)

LINE_MATH_TOLERANCE = 0.01
DEFAULT_TAX_CODE = "STD"
PROMO_ID_PATTERN = "^PRM[0-9]{6}$"


def upc_check_digit(first_eleven):
    """UPC-A check digit for an 11 digit string (pure Python; used by tests and notebooks)."""
    digits = [int(ch) for ch in str(first_eleven)]
    if len(digits) != 11:
        raise ValueError("UPC body must have 11 digits, got %r" % (first_eleven,))
    odd = sum(digits[0::2])
    even = sum(digits[1::2])
    return (10 - (odd * 3 + even) % 10) % 10


def is_valid_upc(upc):
    text = str(upc or "")
    if len(text) != 12 or not text.isdigit():
        return False
    return upc_check_digit(text[:11]) == int(text[11])


def _check_digit_expr(body):
    """Spark expression of the UPC-A check digit over an 11 character digit string column."""
    total = None
    for position in range(1, 12):
        digit = F.substring(body, position, 1).cast("int") * (3 if position % 2 == 1 else 1)
        total = digit if total is None else total + digit
    return ((F.lit(10) - total % 10) % 10).cast("string")


def normalize_upc(column):
    """Column with the 12 digit UPC-A (NULL when it cannot be repaired)."""
    raw = F.col(column) if isinstance(column, str) else column
    digits = F.regexp_replace(F.coalesce(raw.cast("string"), F.lit("")), "[^0-9]", "")
    return (F.when(F.length(digits) == 12, digits)
             .when((F.length(digits) == 13) & digits.startswith("0"), F.substring(digits, 2, 12))
             .when(F.length(digits) == 11, F.concat(digits, _check_digit_expr(digits)))
             .otherwise(F.lit(None).cast("string")))


def upc_valid_column(column):
    upc = F.col(column) if isinstance(column, str) else column
    return F.coalesce(upc.isNotNull() & (F.substring(upc, 12, 1) == _check_digit_expr(F.substring(upc, 1, 11))),
                      F.lit(False))


def cleanse_line_items(df):
    """Trim, cast and normalise the raw line columns."""
    qty = parse_int("qty")
    promo = clean_string("promo_id", upper=True)
    flag = parse_flag("return_flag")
    return df.select(
        clean_string("txn_id", upper=True).alias("txn_id"),
        parse_int("line_nbr").alias("line_nbr"),
        clean_string("store_id", upper=True).alias("store_id"),
        F.date_format(parse_date("business_date"), "yyyy-MM-dd").alias("line_business_dt"),
        clean_string("sku_id", upper=True).alias("sku_id"),
        normalize_upc(clean_string("upc")).alias("upc"),
        qty.alias("qty"),
        parse_amount("unit_price").alias("unit_price"),
        parse_amount("ext_price").alias("ext_price"),
        F.coalesce(parse_amount("line_discount_amt"), F.lit(0).cast("decimal(18,2)")).alias("line_discount_amt"),
        F.when(promo.rlike(PROMO_ID_PATTERN), promo).alias("promo_id"),
        (promo.isNotNull() & ~promo.rlike(PROMO_ID_PATTERN)).alias("promo_dropped"),
        F.coalesce(clean_string("tax_code", upper=True), F.lit(DEFAULT_TAX_CODE)).alias("tax_code"),
        F.coalesce(flag, qty < 0).alias("return_flag"),
        F.col("ingest_dt"),
    )


def validate_line_math(df, tolerance=LINE_MATH_TOLERANCE):
    """Add ``ext_price_diff`` and ``line_math_ok`` (extended price, discount size and sign)."""
    diff = F.abs(F.col("qty") * F.col("unit_price") - F.col("ext_price"))
    discount_ok = (F.abs(F.col("line_discount_amt")) <= F.abs(F.col("ext_price"))) & \
                  ((F.col("line_discount_amt") * F.col("qty")) >= 0)
    return (df.withColumn("ext_price_diff", diff.cast("decimal(18,2)"))
              .withColumn("line_math_ok", F.coalesce((diff <= F.lit(tolerance)) & discount_ok, F.lit(False))))


def align_with_headers(lines, headers):
    """business_dt from the staged header (fallback: the line's own date) + ``has_header``."""
    header_keys = headers.select(F.col("txn_id"), F.col("business_dt").alias("header_business_dt")).distinct()
    joined = lines.join(header_keys, on="txn_id", how="left")
    return (joined.withColumn("has_header", F.col("header_business_dt").isNotNull())
                  .withColumn("business_dt", F.coalesce(F.col("header_business_dt"), F.col("line_business_dt")))
                  .drop("header_business_dt", "line_business_dt"))


LINE_REJECT_RULES = (
    reject_rule("BAD_TXN_ID", "txn_id IS NULL OR NOT txn_id RLIKE '^TS[0-9]{4}[0-9]{8}[0-9]{5}$'"),
    reject_rule("BAD_LINE_NBR", "line_nbr IS NULL OR line_nbr < 1"),
    reject_rule("BAD_SKU", "sku_id IS NULL OR NOT sku_id RLIKE '^SKU[0-9]{7}$'"),
    reject_rule("ZERO_QTY", "qty IS NULL OR qty = 0"),
    reject_rule("BAD_PRICE", "unit_price IS NULL OR unit_price < 0 OR ext_price IS NULL"),
    reject_rule("EXT_PRICE_MISMATCH", "ext_price_diff > %s" % LINE_MATH_TOLERANCE),
    reject_rule("BAD_DISCOUNT", "NOT line_math_ok"),
    reject_rule("RETURN_FLAG_CONFLICT", "(return_flag AND qty > 0) OR (NOT return_flag AND qty < 0)"),
    reject_rule("BAD_TAX_CODE", "tax_code NOT IN (%s)" % ", ".join("'%s'" % t for t in TAX_CODES)),
)


class StagePosLineItemsJob(StageJob):
    """Stage POS receipt lines into synth_stage.stg_pos_line_items."""

    job_name = "stage_pos_line_items"
    pipeline = "daily_sales"
    input_tables = (Tables.RAW_POS_LINE_ITEMS, Tables.STG_POS_TRANSACTIONS, Tables.STG_POS_LINE_ITEMS)
    output_tables = (Tables.STG_POS_LINE_ITEMS,)
    output_paths = ("hdfs:/data/synthmart/reject/pos_line_items",)
    spark_profile = "medium"

    feed = "pos_line_items"
    source_table = Tables.RAW_POS_LINE_ITEMS
    target_table = Tables.STG_POS_LINE_ITEMS
    target_partition_col = "business_dt"
    merge_key_cols = ("txn_id", "line_nbr")
    check_late_arrivals = True

    @property
    def reject_rules(self):
        rules = list(LINE_REJECT_RULES)
        if self.config.get_bool("staging.pos_line_items.reject_orphans", False):
            rules.append(reject_rule("ORPHAN_LINE", "NOT has_header", "no staged header for the receipt"))
        return rules

    def load_headers(self):
        return self.read_table(Tables.STG_POS_TRANSACTIONS, {"ingest_dt": self.ingest_date()},
                               columns=["txn_id", "business_dt"])

    def transform(self, df):
        tolerance = float(self.feed_setting("line_math_tolerance", LINE_MATH_TOLERANCE))
        lines = validate_line_math(cleanse_line_items(df), tolerance=tolerance)
        return align_with_headers(lines, self.load_headers())

    def dedup_strategy(self):
        return LatestRecordStrategy(["txn_id", "line_nbr"], ["ingest_dt"])

    def post_validate(self, final_df, metrics):
        stats = final_df.agg(
            F.sum(F.when(~upc_valid_column("upc"), 1).otherwise(0)).alias("bad_upc"),
            F.sum(F.when(F.col("return_flag"), 1).otherwise(0)).alias("return_lines"),
            F.countDistinct("txn_id").alias("receipts"),
            F.sum("ext_price").alias("ext_total"),
        ).collect()[0]
        metrics["invalid_upc_lines"] = int(stats["bad_upc"] or 0)
        metrics["return_lines"] = int(stats["return_lines"] or 0)
        metrics["receipts_with_lines"] = int(stats["receipts"] or 0)
        metrics["ext_price_total"] = str(stats["ext_total"] or 0)
        return metrics

    def profile_cleansed(self, cleansed, metrics):
        """Orphan lines and dropped coupon codes, counted on the persisted cleansed frame."""
        profile = cleansed.agg(
            F.sum(F.when(~F.col("has_header"), 1).otherwise(0)).alias("orphans"),
            F.sum(F.when(F.col("promo_dropped"), 1).otherwise(0)).alias("promo_dropped"),
        ).collect()[0]
        metrics["orphan_lines"] = int(profile["orphans"] or 0)
        metrics["dropped_promo_codes"] = int(profile["promo_dropped"] or 0)
        if metrics["orphan_lines"]:
            self.logger.warning("%d line(s) have no staged header for ingest_dt=%s", metrics["orphan_lines"],
                                self.ingest_date())
        return metrics


if __name__ == "__main__":  # pragma: no cover
    import sys
    sys.exit(StagePosLineItemsJob.main())
