"""
Stage POS receipt headers: synth_raw.pos_transactions_raw -> synth_stage.stg_pos_transactions.

One row per receipt (txn_id).  The StoreLine POS export is a '|' delimited file per store and
day; this job is the primary path since 2021 (the Hive script sql/staging/
stg_pos_transactions_load.hql is kept for the DR runbook and must stay in sync - RDE-1544).

Rules (POS interface spec v4.1, agreed with Store Systems):

* register re-sends after a network drop deliver the same receipt twice, in the same or the
  next day's file.  One copy is kept and ``dup_count`` records how many arrived.
* ``business_dt`` is the store's business day.  The landed ``business_date`` is used when it
  is at most one day away from the receipt timestamp (24h stores post night sales to the
  previous business day); otherwise the date of ``txn_ts`` wins (register clock resets
  write 1970-01-01 into business_date).
* receipts arriving late (buffered on the register) keep their business date and are merged
  into the older partition while it is inside ``business.late_arrival_window_days``.
* header amounts must add up: ``total = subtotal - discount + tax`` within 2 cents
  (cash rounding in CAD stores); SALE totals are >= 0 and RETURN totals <= 0.
* legacy register firmware (pre-2020 EXPRESS stores) still sends short tender / type codes.
"""
from pyspark.sql import functions as F

from store_analytics.common.constants import SOURCE_SYSTEMS, SUPPORTED_CURRENCIES, TENDER_TYPES, TXN_TYPES
from store_analytics.common.table_registry import Tables
from store_analytics.engineering.dedup_engine import LatestRecordStrategy, RANK_COL, GROUP_SIZE_COL
from store_analytics.engineering.staging.stage_base import (
    StageJob,
    clean_string,
    map_codes,
    parse_amount,
    parse_date,
    parse_int,
    parse_timestamp,
    reject_rule,
)

AMOUNT_TOLERANCE = "0.02"
MAX_BUSINESS_DATE_SKEW_DAYS = 1
DEFAULT_SOURCE_SYSTEM = "POS_STORELINE"
DEFAULT_CURRENCY = "USD"

TENDER_CODE_MAP = {
    "CC": "CREDIT", "CREDIT_CARD": "CREDIT", "CRED": "CREDIT",
    "DC": "DEBIT", "DEBIT_CARD": "DEBIT", "INTERAC": "DEBIT",
    "GC": "GIFT_CARD", "GIFTCARD": "GIFT_CARD",
    "MW": "MOBILE_WALLET", "APPLE_PAY": "MOBILE_WALLET", "GOOGLE_PAY": "MOBILE_WALLET",
    "SC": "STORE_CREDIT", "CSH": "CASH", "CA": "CASH",
}
TXN_TYPE_MAP = {"S": "SALE", "SL": "SALE", "R": "RETURN", "RT": "RETURN", "RTN": "RETURN", "V": "VOID",
                "VD": "VOID", "NS": "NO_SALE"}

AMOUNT_COLUMNS = ("subtotal_amt", "discount_amt", "tax_amt", "total_amt")
HASH_COLUMNS = ("txn_id", "store_id", "register_id", "txn_ts", "cashier_id", "loyalty_id", "txn_type",
                "tender_type", "subtotal_amt", "discount_amt", "tax_amt", "total_amt")


def _in_list(values):
    return ", ".join("'%s'" % v for v in values)


POS_REJECT_RULES = (
    reject_rule("BAD_TXN_ID", "txn_id IS NULL OR NOT txn_id RLIKE '^TS[0-9]{4}[0-9]{8}[0-9]{5}$'",
                "txn_id is T + store id + yyyymmdd + 5 digit sequence"),
    reject_rule("BAD_STORE_ID", "store_id IS NULL OR NOT store_id RLIKE '^S[0-9]{4}$'"),
    reject_rule("STORE_MISMATCH", "substr(txn_id, 2, 5) <> store_id",
                "store in the receipt number differs from the store column (file mix-up)"),
    reject_rule("BAD_TXN_TS", "txn_ts IS NULL"),
    reject_rule("BAD_TXN_TYPE", "txn_type IS NULL OR txn_type NOT IN (%s)" % _in_list(TXN_TYPES)),
    reject_rule("BAD_TENDER", "txn_type <> 'NO_SALE' AND (tender_type IS NULL OR tender_type NOT IN (%s))"
                % _in_list(TENDER_TYPES)),
    reject_rule("BAD_AMOUNT", " OR ".join("%s IS NULL" % c for c in AMOUNT_COLUMNS)),
    reject_rule("AMOUNT_MISMATCH", "abs(subtotal_amt - discount_amt + tax_amt - total_amt) > %s" % AMOUNT_TOLERANCE,
                "header does not add up"),
    reject_rule("SIGN_MISMATCH", "(txn_type = 'SALE' AND total_amt < 0) OR (txn_type = 'RETURN' AND total_amt > 0)"),
    reject_rule("BAD_CURRENCY", "currency_cd NOT IN (%s)" % _in_list(SUPPORTED_CURRENCIES)),
    reject_rule("BAD_LOYALTY_ID", "loyalty_id IS NOT NULL AND NOT loyalty_id RLIKE '^L[0-9]{9}$'"),
    reject_rule("BAD_SOURCE_SYSTEM", "source_system NOT IN (%s)" % _in_list(SOURCE_SYSTEMS)),
)


def normalize_loyalty_id(column):
    """'l000100200' -> 'L000100200'; bare 9 digit card numbers get the L prefix; blanks -> NULL."""
    text = clean_string(column, upper=True)
    digits = F.regexp_replace(text, "[^0-9]", "")
    return (F.when(text.isNull(), F.lit(None).cast("string"))
             .when(text.rlike("^[0-9]{9}$"), F.concat(F.lit("L"), text))
             .when(text.rlike("^L[0-9]{1,9}$"), F.concat(F.lit("L"), F.lpad(digits, 9, "0")))
             .otherwise(text))


def cleanse_pos_transactions(df):
    """Trim / upper-case codes, map legacy codes, cast amounts and counts (txn_ts stays text)."""
    return df.select(
        clean_string("txn_id", upper=True).alias("txn_id"),
        clean_string("store_id", upper=True).alias("store_id"),
        clean_string("register_id", upper=True).alias("register_id"),
        F.col("txn_ts").alias("txn_ts_raw"),
        clean_string("business_date").alias("business_date_raw"),
        clean_string("cashier_id", upper=True).alias("cashier_id"),
        normalize_loyalty_id("loyalty_id").alias("loyalty_id"),
        map_codes("txn_type", TXN_TYPE_MAP).alias("txn_type"),
        map_codes("tender_type", TENDER_CODE_MAP).alias("tender_type"),
        parse_int("item_count").alias("item_count"),
        parse_amount("subtotal_amt").alias("subtotal_amt"),
        parse_amount("discount_amt").alias("discount_amt"),
        parse_amount("tax_amt").alias("tax_amt"),
        parse_amount("total_amt").alias("total_amt"),
        F.coalesce(clean_string("currency_cd", upper=True), F.lit(DEFAULT_CURRENCY)).alias("currency_cd"),
        F.coalesce(clean_string("source_system", upper=True), F.lit(DEFAULT_SOURCE_SYSTEM)).alias("source_system"),
        clean_string("record_hash").alias("record_hash"),
        F.col("ingest_dt"),
    )


def parse_pos_timestamps(df, raw_col="txn_ts_raw", out_col="txn_ts"):
    """Parse the receipt timestamp (StoreLine writes ISO, the 2019 firmware yyyyMMddHHmmss)."""
    parsed = df.withColumn(out_col, parse_timestamp(raw_col))
    # registers with a reset clock report 1970; treat anything before the chain's first store as unknown
    parsed = parsed.withColumn(out_col, F.when(F.year(F.col(out_col)) < 2000, F.lit(None).cast("timestamp"))
                                         .otherwise(F.col(out_col)))
    return parsed.drop(raw_col) if raw_col != out_col else parsed


def derive_business_dt(df, max_skew_days=MAX_BUSINESS_DATE_SKEW_DAYS, raw_col="business_date_raw"):
    """``business_dt`` (STRING yyyy-MM-dd) from the landed business date or the receipt date."""
    landed = parse_date(raw_col)
    receipt_day = F.to_date(F.col("txn_ts"))
    usable = landed.isNotNull() & receipt_day.isNotNull() & \
        (F.abs(F.datediff(receipt_day, landed)) <= int(max_skew_days))
    business = F.when(usable, landed).otherwise(receipt_day)
    return df.withColumn("business_dt", F.date_format(business, "yyyy-MM-dd")).drop(raw_col)


def fill_record_hash(df):
    """POS sends an md5 record hash; recompute it the same way when a register omits it."""
    parts = []
    for name in HASH_COLUMNS:
        value = F.date_format(F.col(name), "yyyy-MM-dd HH:mm:ss") if name == "txn_ts" else F.col(name).cast("string")
        parts.append(F.coalesce(value, F.lit("")))
    computed = F.md5(F.concat_ws("|", *parts))
    return df.withColumn("record_hash", F.coalesce(F.col("record_hash"), computed))


def flag_duplicates(df, key_cols=("txn_id",), order_cols=("ingest_dt", "txn_ts", "record_hash")):
    """Annotate re-sent receipts without removing them.

    Adds ``dup_count`` (copies of the key in the batch) and ``is_resend`` (True for every copy
    except the one staging keeps).  Used by the dedup strategy comparison notebook and by
    the register health report; the job itself removes the copies through dedup_engine.
    """
    strategy = LatestRecordStrategy(list(key_cols), list(order_cols))
    annotated = strategy.annotate(df)
    return (annotated.withColumn("dup_count", F.col(GROUP_SIZE_COL).cast("int"))
                     .withColumn("is_resend", F.col(RANK_COL) > 1)
                     .drop(RANK_COL, GROUP_SIZE_COL))


class StagePosTransactionsJob(StageJob):
    """Stage POS receipt headers into synth_stage.stg_pos_transactions."""

    job_name = "stage_pos_transactions"
    pipeline = "daily_sales"
    input_tables = (Tables.RAW_POS_TRANSACTIONS, Tables.STG_POS_TRANSACTIONS)
    output_tables = (Tables.STG_POS_TRANSACTIONS,)
    output_paths = ("hdfs:/data/synthmart/reject/pos_transactions",)
    spark_profile = "medium"

    feed = "pos_transactions"
    source_table = Tables.RAW_POS_TRANSACTIONS
    target_table = Tables.STG_POS_TRANSACTIONS
    target_partition_col = "business_dt"
    merge_key_cols = ("txn_id",)
    check_late_arrivals = True
    reject_rules = POS_REJECT_RULES

    def transform(self, df):
        skew = int(self.feed_setting("max_business_date_skew_days", MAX_BUSINESS_DATE_SKEW_DAYS))
        cleansed = cleanse_pos_transactions(df)
        cleansed = parse_pos_timestamps(cleansed)
        cleansed = derive_business_dt(cleansed, max_skew_days=skew)
        return fill_record_hash(cleansed)

    def dedup_strategy(self):
        return LatestRecordStrategy(["txn_id"], ["ingest_dt", "txn_ts", "record_hash"], count_col="dup_count")

    def post_validate(self, final_df, metrics):
        """Per receipt type counts, stores reporting and the void ratio (register health)."""
        by_type = dict((row["txn_type"], int(row["count"]))
                       for row in final_df.groupBy("txn_type").count().collect())
        for txn_type in TXN_TYPES:
            metrics["txn_count.%s" % txn_type] = by_type.get(txn_type, 0)
        totals = final_df.agg(
            F.countDistinct("store_id").alias("stores"),
            F.sum(F.when(F.col("dup_count") > 1, 1).otherwise(0)).alias("resent_receipts"),
            F.sum(F.when(F.col("txn_type") == "SALE", F.col("total_amt"))).alias("sales_total"),
        ).collect()[0]
        metrics["stores_reporting"] = int(totals["stores"] or 0)
        metrics["resent_receipts"] = int(totals["resent_receipts"] or 0)
        metrics["sales_total_amt"] = str(totals["sales_total"] or 0)
        receipts = sum(by_type.values())
        voids = by_type.get("VOID", 0)
        metrics["void_pct"] = round(100.0 * voids / receipts, 4) if receipts else 0.0
        max_void_pct = float(self.feed_setting("max_void_pct", 15.0))
        if metrics["void_pct"] > max_void_pct:
            self.logger.warning("Void ratio %.2f%% exceeds %.2f%% - check for a register replaying voids",
                                metrics["void_pct"], max_void_pct)
        return metrics


if __name__ == "__main__":  # pragma: no cover
    import sys
    sys.exit(StagePosTransactionsJob.main())
