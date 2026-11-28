"""
Stage returns: synth_raw.returns_raw -> synth_stage.stg_returns.

RETURNS_yyyymmdd.dat comes from the returns desk system (store returns) merged with the
e-commerce RMA export.  Primary path since 2022; the Hive script sql/staging/
stg_returns_load.hql (with its Hive streaming TRANSFORM for the reason codes) remains the
DR path behind ``useLegacyHiveStaging`` in wf_stage_core_daily and must produce the same rows.

Rules (Returns policy RP-2021-3):

* quantities and refunds are staged positive; the sign lives in fact_returns / fact_sales
* reason codes from the old desk terminals (DMG, DEF, SIZE, ...) are mapped to the current
  list; unknown codes become OTHER (counted) instead of being rejected - finance needs the
  refund even if the reason is garbage
* DAMAGED items are never restocked, whatever the terminal says
* a receipt (original_txn_id) or an order (original_order_id) may be missing only for
  NO_RECEIPT returns; returns with neither are re-classified as NO_RECEIPT (policy return)
* web returns are processed by the online DC (S0900); channel is derived from the original
  reference when the desk does not send it
* the return date (``return_dt``) partitions the table; returns keyed in after midnight for
  the previous day are merged into that partition while inside the late window
"""
from pyspark.sql import functions as F

from store_analytics.common.constants import (
    CHANNELS,
    ONLINE_DC_STORE_ID,
    RETURN_CONDITION_CODES,
    RETURN_REASON_CODES,
)
from store_analytics.common.table_registry import Tables
from store_analytics.engineering.dedup_engine import LatestRecordStrategy
from store_analytics.engineering.staging.stage_base import (
    StageJob,
    clean_string,
    map_codes,
    parse_amount,
    parse_flag,
    parse_int,
    parse_timestamp,
    reject_rule,
)

REASON_CODE_MAP = {
    "DMG": "DAMAGED", "BROKEN": "DAMAGED", "DEF": "DEFECTIVE", "FAULTY": "DEFECTIVE", "NAD": "NOT_AS_DESCRIBED",
    "SIZE": "WRONG_SIZE", "SZ": "WRONG_SIZE", "WRONG": "WRONG_ITEM", "WI": "WRONG_ITEM", "LATE": "LATE_DELIVERY",
    "CM": "CHANGED_MIND", "NOT_WANTED": "CHANGED_MIND", "NR": "NO_RECEIPT", "NORCPT": "NO_RECEIPT", "OTH": "OTHER",
}
CONDITION_MAP = {"N": "NEW", "UNOPENED": "NEW", "O": "OPENED", "USED": "OPENED", "D": "DAMAGED", "DMG": "DAMAGED"}
CHANNEL_MAP = {"POS": "STORE", "INSTORE": "STORE", "ONLINE": "WEB", "ECOM": "WEB", "MOBILE": "APP"}
MAX_REFUND_PER_UNIT = "5000.00"


def _codes_sql(codes):
    return ", ".join("'%s'" % c for c in codes)


def cleanse_returns(df):
    """Typed returns with mapped codes; amounts and quantities made positive."""
    reason = map_codes("return_reason_cd", REASON_CODE_MAP)
    txn_ref = clean_string("original_txn_id", upper=True)
    order_ref = clean_string("original_order_id", upper=True)
    store = clean_string("store_id", upper=True)
    channel = map_codes("channel", CHANNEL_MAP)
    derived_channel = F.when(order_ref.isNotNull() | (store == ONLINE_DC_STORE_ID), F.lit("WEB")) \
                       .otherwise(F.lit("STORE"))
    return_ts = parse_timestamp("return_ts")
    qty = parse_int("return_qty")
    refund = parse_amount("refund_amt")
    cleansed = df.select(
        clean_string("return_id", upper=True).alias("return_id"),
        txn_ref.alias("original_txn_id"),
        order_ref.alias("original_order_id"),
        store.alias("store_id"),
        clean_string("sku_id", upper=True).alias("sku_id"),
        F.abs(qty).alias("return_qty"),
        F.abs(refund).alias("refund_amt"),
        reason.alias("reason_mapped"),
        return_ts.alias("return_ts"),
        F.coalesce(channel, derived_channel).alias("channel"),
        F.coalesce(map_codes("condition_cd", CONDITION_MAP), F.lit("NEW")).alias("condition_cd"),
        F.coalesce(parse_flag("restock_flag"), F.lit(False)).alias("restock_flag"),
        F.col("ingest_dt"),
        F.date_format(return_ts, "yyyy-MM-dd").alias("return_dt"),
    )
    return apply_return_policy(cleansed)


def apply_return_policy(df):
    """Reason code fallback, NO_RECEIPT re-classification and the DAMAGED restock rule."""
    known = F.col("reason_mapped").isin(*RETURN_REASON_CODES)
    no_reference = F.col("original_txn_id").isNull() & F.col("original_order_id").isNull()
    reason = (F.when(no_reference, F.lit("NO_RECEIPT"))
               .when(known, F.col("reason_mapped"))
               .otherwise(F.lit("OTHER")))
    return (df.withColumn("reason_unknown", F.col("reason_mapped").isNotNull() & ~known)
              .withColumn("reason_reclassified", no_reference & F.coalesce(F.col("reason_mapped") != "NO_RECEIPT",
                                                                           F.lit(True)))
              .withColumn("return_reason_cd", reason)
              .withColumn("restock_flag", F.when(F.col("condition_cd") == "DAMAGED", F.lit(False))
                                           .otherwise(F.col("restock_flag")))
              .drop("reason_mapped"))


RETURN_REJECT_RULES = (
    reject_rule("BAD_RETURN_ID", "return_id IS NULL OR NOT return_id RLIKE '^RTN[0-9]{9}$'"),
    reject_rule("BAD_STORE_ID", "store_id IS NULL OR NOT store_id RLIKE '^S[0-9]{4}$'"),
    reject_rule("BAD_SKU", "sku_id IS NULL OR NOT sku_id RLIKE '^SKU[0-9]{7}$'"),
    reject_rule("BAD_QTY", "return_qty IS NULL OR return_qty = 0"),
    reject_rule("BAD_REFUND", "refund_amt IS NULL OR refund_amt = 0"),
    reject_rule("REFUND_TOO_HIGH", "refund_amt > return_qty * %s" % MAX_REFUND_PER_UNIT,
                "more than the most expensive SKU per unit; keying error"),
    reject_rule("BAD_RETURN_TS", "return_ts IS NULL"),
    reject_rule("BAD_TXN_REF", "original_txn_id IS NOT NULL AND NOT original_txn_id RLIKE '^TS[0-9]{17}$'"),
    reject_rule("BAD_ORDER_REF", "original_order_id IS NOT NULL AND NOT original_order_id RLIKE '^W[0-9]{10}$'"),
    reject_rule("BAD_CHANNEL", "channel NOT IN (%s)" % _codes_sql(CHANNELS)),
    reject_rule("BAD_CONDITION", "condition_cd NOT IN (%s)" % _codes_sql(RETURN_CONDITION_CODES)),
)


class StageReturnsJob(StageJob):
    """Stage store and web returns into synth_stage.stg_returns."""

    job_name = "stage_returns"
    pipeline = "daily_sales"
    input_tables = (Tables.RAW_RETURNS, Tables.STG_RETURNS)
    output_tables = (Tables.STG_RETURNS,)
    output_paths = ("hdfs:/data/synthmart/reject/returns",)
    spark_profile = "small"

    feed = "returns"
    source_table = Tables.RAW_RETURNS
    target_table = Tables.STG_RETURNS
    target_partition_col = "return_dt"
    merge_key_cols = ("return_id",)
    check_late_arrivals = True
    reject_rules = RETURN_REJECT_RULES

    def transform(self, df):
        return cleanse_returns(df)

    def dedup_strategy(self):
        return LatestRecordStrategy(["return_id"], ["ingest_dt", "return_ts"])

    def profile_cleansed(self, cleansed, metrics):
        stats = cleansed.agg(
            F.sum(F.when(F.col("reason_unknown"), 1).otherwise(0)).alias("unknown"),
            F.sum(F.when(F.col("reason_reclassified"), 1).otherwise(0)).alias("reclassified"),
        ).collect()[0]
        metrics["unknown_reason_codes"] = int(stats["unknown"] or 0)
        metrics["reclassified_no_receipt"] = int(stats["reclassified"] or 0)
        return metrics

    def post_validate(self, final_df, metrics):
        by_reason = final_df.groupBy("return_reason_cd").agg(F.count(F.lit(1)).alias("n"),
                                                              F.sum("refund_amt").alias("refund")).collect()
        for row in by_reason:
            metrics["returns.%s" % row["return_reason_cd"]] = int(row["n"])
        refund_total = sum((row["refund"] for row in by_reason if row["refund"] is not None), 0)
        metrics["refund_total_amt"] = str(refund_total)
        no_receipt = metrics.get("returns.NO_RECEIPT", 0)
        total = sum(int(row["n"]) for row in by_reason)
        metrics["no_receipt_pct"] = round(100.0 * no_receipt / total, 4) if total else 0.0
        if metrics["no_receipt_pct"] > float(self.feed_setting("max_no_receipt_pct", 25.0)):
            self.logger.warning("No-receipt returns at %.2f%% - loss prevention threshold exceeded",
                                metrics["no_receipt_pct"])
        restocked = final_df.filter(F.col("restock_flag")).count()
        metrics["restocked_returns"] = restocked
        return metrics


if __name__ == "__main__":  # pragma: no cover
    import sys
    sys.exit(StageReturnsJob.main())
