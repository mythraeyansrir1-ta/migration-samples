"""
Stage promotions: synth_raw.promotions_raw -> synth_stage.stg_promotions.

PROMOTIONS_yyyymmdd.json carries only promotions created or changed that day (Merch Planning
publishes deltas), but stg_promotions must hold every promotion still relevant for the
price/promo bridge and the promo effectiveness history.  The job therefore upserts: the
staged table is read, promotions re-delivered today replace their old version, promotions
that ended more than ``staging.promotions.retention_days`` (default 730) ago are purged, and
the result overwrites the unpartitioned table.

Rules:

* discount value per type: PCT_OFF 0-90 (%), AMT_OFF > 0 ($), BOGO 1-100 (% off the free
  item), BUNDLE > 0, LOYALTY_MULTIPLIER 1-10
* channels are upper-cased, de-duplicated and restricted to STORE/WEB/APP; an empty list
  means all channels
* ``eligible_stores`` containing ``ALL`` (or empty) means chain-wide and is staged empty -
  the convention dim_promotion and the bridge rely on
* overlapping percentage promotions on the same SKU are allowed (the bridge picks the best
  one) but counted, because Merch Planning wants to know about stacking accidents
"""
from pyspark.sql import functions as F

from store_analytics.common.constants import CHANNELS, PROMO_TYPES
from store_analytics.common.table_registry import Tables
from store_analytics.engineering.dedup_engine import LatestRecordStrategy
from store_analytics.engineering.staging.stage_base import (
    StageJob,
    clean_string,
    conform_to_table,
    map_codes,
    parse_date,
    reject_rule,
)

DEFAULT_RETENTION_DAYS = 730
PROMO_TYPE_MAP = {"PERCENT": "PCT_OFF", "PCT": "PCT_OFF", "PERCENT_OFF": "PCT_OFF", "AMOUNT": "AMT_OFF",
                  "AMOUNT_OFF": "AMT_OFF", "DOLLAR_OFF": "AMT_OFF", "BUY_ONE_GET_ONE": "BOGO", "B1G1": "BOGO",
                  "MULTIBUY": "BUNDLE", "MULTIPLIER": "LOYALTY_MULTIPLIER", "POINTS_MULTIPLIER": "LOYALTY_MULTIPLIER"}
#: promo_type -> (exclusive lower bound, inclusive upper bound or None)
DISCOUNT_RANGES = {
    "PCT_OFF": (0, 90),
    "AMT_OFF": (0, None),
    "BOGO": (0, 100),
    "BUNDLE": (0, None),
    "LOYALTY_MULTIPLIER": (1, 10),
}
_CHANNEL_LIST = ", ".join("'%s'" % c for c in CHANNELS)

CHANNELS_SQL = ("CASE WHEN size(coalesce(ch, array())) = 0 THEN array({all}) ELSE ch END").format(all=_CHANNEL_LIST)
CLEAN_CHANNELS_SQL = ("array_distinct(filter(transform(channels, c -> upper(trim(c))), c -> c IN ({all})))"
                      .format(all=_CHANNEL_LIST))
CLEAN_SKUS_SQL = "array_distinct(filter(transform(eligible_skus, s -> upper(trim(s))), s -> s IS NOT NULL AND s <> ''))"
CLEAN_STORES_SQL = ("CASE WHEN exists(eligible_stores, s -> upper(trim(s)) IN ('ALL', '*')) THEN array() "
                    "ELSE array_distinct(filter(transform(eligible_stores, s -> upper(trim(s))), "
                    "s -> s IS NOT NULL AND s <> '')) END")


def discount_range_condition():
    """SQL that is TRUE when discount_value is outside the range of its promo_type."""
    clauses = []
    for promo_type, (low, high) in sorted(DISCOUNT_RANGES.items()):
        bound = "discount_value <= %s" % low
        if high is not None:
            bound = "(%s OR discount_value > %s)" % (bound, high)
        clauses.append("(promo_type = '%s' AND %s)" % (promo_type, bound))
    return "discount_value IS NULL OR " + " OR ".join(clauses)


def cleanse_promotions(df):
    """Typed promotions with normalised arrays (channels, SKUs, stores)."""
    cleaned = df.select(
        clean_string("promo_id", upper=True).alias("promo_id"),
        F.regexp_replace(clean_string("promo_name"), "\\s+", " ").alias("promo_name"),
        map_codes("promo_type", PROMO_TYPE_MAP).alias("promo_type"),
        F.round(F.col("discount_value"), 4).cast("decimal(18,4)").alias("discount_value"),
        parse_date("start_date").alias("start_date"),
        parse_date("end_date").alias("end_date"),
        F.expr(CLEAN_CHANNELS_SQL).alias("ch"),
        F.coalesce(F.expr(CLEAN_SKUS_SQL), F.array().cast("array<string>")).alias("eligible_skus"),
        F.coalesce(F.expr(CLEAN_STORES_SQL), F.array().cast("array<string>")).alias("eligible_stores"),
        clean_string("funding_supplier_id", upper=True).alias("funding_supplier_id"),
        F.round(F.col("budget_amt"), 2).cast("decimal(18,2)").alias("budget_amt"),
        F.col("terms"),
        F.col("ingest_dt"),
    )
    return cleaned.withColumn("channels", F.expr(CHANNELS_SQL).cast("array<string>")).drop("ch")


PROMO_REJECT_RULES = (
    reject_rule("BAD_PROMO_ID", "promo_id IS NULL OR NOT promo_id RLIKE '^PRM[0-9]{6}$'"),
    reject_rule("BAD_PROMO_TYPE", "promo_type IS NULL OR promo_type NOT IN (%s)"
                % ", ".join("'%s'" % t for t in PROMO_TYPES)),
    reject_rule("DISCOUNT_OUT_OF_RANGE", discount_range_condition()),
    reject_rule("BAD_DATES", "start_date IS NULL OR end_date IS NULL OR end_date < start_date"),
    reject_rule("NO_ELIGIBLE_SKUS", "size(eligible_skus) = 0 AND promo_type <> 'LOYALTY_MULTIPLIER'"),
    reject_rule("BAD_SUPPLIER_ID", "funding_supplier_id IS NOT NULL AND NOT funding_supplier_id RLIKE '^SUP[0-9]{5}$'"),
    reject_rule("NEGATIVE_BUDGET", "budget_amt < 0"),
)


def overlapping_promo_skus(promos_df, promo_type="PCT_OFF"):
    """Number of SKUs covered by two or more overlapping promotions of ``promo_type``."""
    exploded = (promos_df.filter(F.col("promo_type") == promo_type)
                         .select("promo_id", "start_date", "end_date", F.explode("eligible_skus").alias("sku_id")))
    left, right = exploded.alias("a"), exploded.alias("b")
    pairs = left.join(right, (F.col("a.sku_id") == F.col("b.sku_id")) & (F.col("a.promo_id") < F.col("b.promo_id"))
                      & (F.col("a.start_date") <= F.col("b.end_date")) & (F.col("b.start_date") <= F.col("a.end_date")))
    return pairs.select("a.sku_id").distinct().count()


class StagePromotionsJob(StageJob):
    """Upsert the day's promotion deltas into synth_stage.stg_promotions."""

    job_name = "stage_promotions"
    pipeline = "promo_pricing"
    input_tables = (Tables.RAW_PROMOTIONS, Tables.STG_PROMOTIONS)
    output_tables = (Tables.STG_PROMOTIONS,)
    output_paths = ("hdfs:/data/synthmart/reject/promotions",)
    spark_profile = "small"

    feed = "promotions"
    source_table = Tables.RAW_PROMOTIONS
    target_table = Tables.STG_PROMOTIONS
    target_partition_col = None
    merge_key_cols = ("promo_id",)
    reject_rules = PROMO_REJECT_RULES

    def transform(self, df):
        return cleanse_promotions(df)

    def dedup_strategy(self):
        return LatestRecordStrategy(["promo_id"], ["ingest_dt", "end_date"])

    def retention_cutoff(self):
        days = int(self.feed_setting("retention_days", DEFAULT_RETENTION_DAYS))
        return F.date_sub(F.lit(self.run_date_str).cast("date"), days)

    def prepare_output(self, final, new_rows, metrics):
        """Upsert: today's versions + staged promotions not re-delivered, minus expired ones."""
        existing = conform_to_table(self.read_table(Tables.STG_PROMOTIONS), Tables.STG_PROMOTIONS)
        kept = existing.join(final.select("promo_id"), on="promo_id", how="left_anti")
        expired = F.col("end_date") < self.retention_cutoff()
        purged = kept.filter(expired).count()
        kept = kept.filter(~F.coalesce(expired, F.lit(False)))
        merged = self.break_lineage(final.unionByName(kept.select(*final.columns)))
        total = merged.count()
        metrics["purged_expired_promotions"] = purged
        metrics["merged_existing_rows"] = total - new_rows
        metrics["staged_promotions_total"] = total
        try:
            metrics["overlapping_pct_off_skus"] = overlapping_promo_skus(merged)
        except Exception as exc:  # pylint: disable=broad-except
            self.logger.warning("overlap check failed: %s", exc)
        return merged

    def post_validate(self, final_df, metrics):
        active = final_df.filter((F.col("start_date") <= F.lit(self.run_date_str).cast("date"))
                                 & (F.col("end_date") >= F.lit(self.run_date_str).cast("date")))
        metrics["active_promotions_in_batch"] = active.count()
        chain_wide = final_df.filter(F.size("eligible_stores") == 0).count()
        metrics["chain_wide_promotions_in_batch"] = chain_wide
        return metrics


if __name__ == "__main__":  # pragma: no cover
    import sys
    sys.exit(StagePromotionsJob.main())
