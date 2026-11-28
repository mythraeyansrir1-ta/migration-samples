"""
synth_core.dim_promotion - promotion calendar (SCD type 1) from the PROMOTIONS feed.

``synth_stage.stg_promotions`` holds every promotion ever delivered, one row per delivery
(``ingest_dt``); promotions are re-sent whenever marketing edits them.  The dimension keeps
the latest delivery of each promotion and is rebuilt in full every day.

Derived columns
---------------
* ``duration_days``        end - start + 1
* ``eligible_sku_count``   distinct non-blank SKUs in ``eligible_skus``
* ``eligible_store_count`` distinct stores; an empty list or ``ALL`` means chain-wide
* ``is_chain_wide``        no store restriction (``eligible_store_count`` = 0)
* ``channels``             upper-cased, de-duplicated, restricted to STORE/WEB/APP

Validation per promo type (the promo engine accepts more than the business allows):
PCT_OFF / BOGO 0 < value <= 100 (percent), AMT_OFF > 0, BUNDLE > 0 (bundle price),
LOYALTY_MULTIPLIER 1 < value <= 10.  Promotions failing validation keep their previous
dimension row when there is one (so facts keep their promo_sk) and are reported.

A funding supplier unknown to dim_supplier is only a warning: supplier-funded promotions
are sometimes keyed before the vendor is set up in the ERP.
"""
import collections
import logging

from pyspark.sql import functions as F

from store_analytics.common.constants import CHAIN_WIDE_STORE_ID, CHANNELS, ID_PATTERNS, PROMO_TYPES
from store_analytics.common.dataframe_utils import deduplicate, split_valid_invalid
from store_analytics.common.date_utils import add_days, format_date
from store_analytics.common.exceptions import DataQualityError
from store_analytics.common.job_base import SparkJob
from store_analytics.common.table_registry import Tables
from store_analytics.engineering.core.scd2_utils import materialize_for_overwrite
from store_analytics.engineering.core.surrogate_keys import stable_surrogate_keys, validate_surrogate_keys

LOG = logging.getLogger(__name__)

DIM_PROMOTION_COLUMNS = (
    "promo_sk", "promo_id", "promo_name", "promo_type", "discount_value", "start_date", "end_date", "duration_days",
    "channels", "eligible_sku_count", "eligible_store_count", "is_chain_wide", "funding_supplier_id", "budget_amt",
    "terms", "load_ts",
)
#: (min exclusive, max inclusive) of discount_value per promo type; None = unbounded
DISCOUNT_RULES = collections.OrderedDict([
    ("PCT_OFF", (0, 100)),
    ("BOGO", (0, 100)),
    ("AMT_OFF", (0, None)),
    ("BUNDLE", (0, None)),
    ("LOYALTY_MULTIPLIER", (1, 10)),
])
#: promotions longer than this are configuration mistakes (end date 2099 typed by marketing)
MAX_DURATION_DAYS = 366


def _sql_list(values):
    return ", ".join("'%s'" % v for v in values)


def normalized_channels_expr(column="channels"):
    """Upper-case, trimmed, distinct, known channels only, sorted for a stable hash."""
    return F.expr("array_sort(array_distinct(filter(transform({c}, x -> upper(trim(x))), x -> x IN ({ok}))))"
                  .format(c=column, ok=_sql_list(CHANNELS)))


def clean_id_list_expr(column):
    """Distinct, trimmed, upper-cased, non-blank ids of an array column (NULL -> empty)."""
    return F.expr("array_distinct(filter(transform(coalesce({c}, cast(array() AS array<string>)), x -> upper(trim(x))), "
                  "x -> x IS NOT NULL AND x != ''))".format(c=column))


def discount_valid_expr(type_col="promo_type", value_col="discount_value"):
    """TRUE when the discount value is plausible for the promo type (see DISCOUNT_RULES)."""
    expr = None
    for promo_type, (low, high) in DISCOUNT_RULES.items():
        condition = F.col(value_col) > F.lit(low)
        if high is not None:
            condition = condition & (F.col(value_col) <= F.lit(high))
        expr = F.when(F.col(type_col) == promo_type, condition) if expr is None else \
            expr.when(F.col(type_col) == promo_type, condition)
    return expr.otherwise(F.lit(False))


def latest_deliveries(stg_df):
    """Latest delivery of every promotion (``ingest_dt`` then ``load_ts``)."""
    return deduplicate(stg_df, ["promo_id"], ["ingest_dt", "load_ts"], keep="last")


def derive_promotion_attributes(df):
    """Dimension attribute columns from stage rows (no surrogate key, no load_ts)."""
    stores = clean_id_list_expr("eligible_stores")
    skus = clean_id_list_expr("eligible_skus")
    shaped = (df.withColumn("_stores", stores).withColumn("_skus", skus)
              .withColumn("_chain_wide", (F.size(F.col("_stores")) == 0) |
                          F.array_contains(F.col("_stores"), CHAIN_WIDE_STORE_ID)))
    return shaped.select(
        F.upper(F.trim(F.col("promo_id"))).alias("promo_id"),
        F.trim(F.col("promo_name")).alias("promo_name"),
        F.upper(F.trim(F.col("promo_type"))).alias("promo_type"),
        F.col("discount_value").cast("decimal(18,4)").alias("discount_value"),
        F.col("start_date"),
        F.col("end_date"),
        (F.datediff(F.col("end_date"), F.col("start_date")) + 1).cast("int").alias("duration_days"),
        normalized_channels_expr("channels").alias("channels"),
        F.size(F.col("_skus")).cast("int").alias("eligible_sku_count"),
        F.when(F.col("_chain_wide"), F.lit(0)).otherwise(F.size(F.col("_stores"))).cast("int")
         .alias("eligible_store_count"),
        F.col("_chain_wide").alias("is_chain_wide"),
        F.upper(F.trim(F.col("funding_supplier_id"))).alias("funding_supplier_id"),
        F.col("budget_amt").cast("decimal(18,2)").alias("budget_amt"),
        F.col("terms"),
    )


def validate_promotions(df):
    """``(valid, rejected)``; rejected rows carry ``reject_reason``."""
    checks = [
        (F.col("promo_id").isNull() | ~F.col("promo_id").rlike(ID_PATTERNS["promo_id"]), "BAD_PROMO_ID"),
        (~F.col("promo_type").isin(*PROMO_TYPES), "UNKNOWN_PROMO_TYPE"),
        (F.col("start_date").isNull() | F.col("end_date").isNull(), "MISSING_DATES"),
        (F.col("end_date") < F.col("start_date"), "END_BEFORE_START"),
        (F.col("duration_days") > MAX_DURATION_DAYS, "DURATION_TOO_LONG"),
        (F.col("discount_value").isNull() | ~discount_valid_expr(), "IMPLAUSIBLE_DISCOUNT"),
        (F.size(F.col("channels")) == 0, "NO_VALID_CHANNEL"),
        (F.col("budget_amt") < 0, "NEGATIVE_BUDGET"),
        (F.col("funding_supplier_id").isNotNull() & ~F.col("funding_supplier_id").rlike(ID_PATTERNS["supplier_id"]),
         "BAD_FUNDING_SUPPLIER"),
    ]
    reason = None
    for condition, label in checks:
        reason = F.when(condition, F.lit(label)) if reason is None else reason.when(condition, F.lit(label))
    flagged = df.withColumn("reject_reason", reason.otherwise(F.lit(None)))
    return split_valid_invalid(flagged, F.col("reject_reason").isNull())


def build_dim_promotion(stg_df, existing_dim_df=None, load_ts=None):
    """Full dim_promotion frame; returns ``(dim_df, rejected_df, new_promotion_count)``.

    Rejected promotions that exist in ``existing_dim_df`` keep their previous row.
    """
    attributes = derive_promotion_attributes(latest_deliveries(stg_df))
    valid, rejected = validate_promotions(attributes)
    valid = valid.drop("reject_reason")
    existing = existing_dim_df.where(F.col("promo_sk") > 0) if existing_dim_df is not None else None
    keyed, new_count = stable_surrogate_keys(valid, existing, ["promo_id"], "promo_sk")
    load_value = F.current_timestamp() if load_ts is None else F.lit(str(load_ts)).cast("timestamp")
    keyed = keyed.withColumn("load_ts", load_value).select(*DIM_PROMOTION_COLUMNS)
    if existing is not None:
        # anything not delivered valid tonight (rejected edits, purged stage rows) keeps its old row
        carried = existing.join(valid.select("promo_id"), "promo_id", "left_anti").select(*DIM_PROMOTION_COLUMNS)
        keyed = keyed.unionByName(carried)
    return keyed, rejected, new_count


def unknown_funding_suppliers(dim_df, supplier_df):
    """Promotions whose funding supplier is not in dim_supplier."""
    suppliers = supplier_df.select(F.col("supplier_id").alias("funding_supplier_id")).distinct()
    return (dim_df.where(F.col("funding_supplier_id").isNotNull())
            .join(suppliers, "funding_supplier_id", "left_anti")
            .select("promo_id", "funding_supplier_id"))


def active_promotion_summary(dim_df, as_of):
    """``{"active_promotions", "chain_wide_active", "budget_active"}`` on ``as_of``."""
    day = F.lit(format_date(as_of)).cast("date")
    active = dim_df.where((F.col("start_date") <= day) & (F.col("end_date") >= day))
    row = active.agg(F.count(F.lit(1)).alias("n"),
                     F.sum(F.when(F.col("is_chain_wide"), 1).otherwise(0)).alias("chain_wide"),
                     F.sum(F.col("budget_amt")).alias("budget")).collect()[0]
    return {"active_promotions": int(row["n"] or 0), "chain_wide_active": int(row["chain_wide"] or 0),
            "budget_active": float(row["budget"] or 0.0)}


class DimPromotionBuildJob(SparkJob):
    """Rebuild synth_core.dim_promotion from the promotions stage table."""

    job_name = "build_dim_promotion"
    pipeline = "promo_pricing"
    input_tables = (Tables.STG_PROMOTIONS, Tables.DIM_PROMOTION, Tables.DIM_SUPPLIER)
    output_tables = (Tables.DIM_PROMOTION,)
    spark_profile = "small"

    def read_stage(self):
        """Stage rows delivered up to the run date (re-runs of old dates ignore later edits)."""
        stage = self.read_table(Tables.STG_PROMOTIONS)
        return stage.where(F.col("ingest_dt") <= self.run_date_str)

    def execute(self):
        stage = self.persist(self.read_stage())
        if not stage.take(1):
            return self.skip("synth_stage.stg_promotions has no deliveries up to %s" % self.run_date_str)
        existing = self.persist(self.read_table(Tables.DIM_PROMOTION))
        has_existing = bool(existing.take(1))
        dim, rejected, new_count = build_dim_promotion(stage, existing if has_existing else None)
        dim = materialize_for_overwrite(dim)
        report = validate_surrogate_keys(dim, "promo_sk", key_cols=["promo_id"], table_name=Tables.DIM_PROMOTION)

        rejected_count = rejected.count()
        reasons = {}
        if rejected_count:
            reasons = dict((r["reject_reason"], int(r["count"])) for r in rejected.groupBy("reject_reason").count()
                           .collect())
            self.logger.warning("%d promotion(s) rejected: %s", rejected_count, reasons)
        recent_cutoff = format_date(add_days(self.run_date, -self.config.get_int("dim_promotion.recent_days", 14)))
        recent_rejects = rejected.where(F.col("start_date") >= recent_cutoff).count() if rejected_count else 0
        if recent_rejects > self.config.get_int("dim_promotion.max_recent_rejects", 10):
            raise DataQualityError("%d promotion(s) starting after %s failed validation" % (recent_rejects,
                                                                                           recent_cutoff),
                                   rule_id="DIM_PROMOTION_REJECTS", details=reasons)

        suppliers = self.read_table(Tables.DIM_SUPPLIER, columns=["supplier_id"])
        unknown_funding = unknown_funding_suppliers(dim, suppliers).count()
        if unknown_funding:
            self.logger.warning("%d promotion(s) funded by suppliers missing from dim_supplier", unknown_funding)

        self.write_table(dim.coalesce(1), Tables.DIM_PROMOTION, mode="overwrite")
        metrics = collections.OrderedDict([
            ("promotions", report["rows"]),
            ("new_promotions", new_count),
            ("rejected_promotions", rejected_count),
            ("unknown_funding_suppliers", unknown_funding),
            ("max_promo_sk", report["max_sk"]),
        ])
        metrics.update(active_promotion_summary(dim, self.run_date))
        for reason, count in sorted(reasons.items()):
            metrics["reject_%s" % reason.lower()] = count
        return metrics


if __name__ == "__main__":
    import sys
    sys.exit(DimPromotionBuildJob.main())
