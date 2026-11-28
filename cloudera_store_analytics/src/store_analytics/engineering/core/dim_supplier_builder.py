"""
synth_core.dim_supplier - supplier dimension straight from the ERP (SQL Server) over JDBC.

There is no landing file and no stage table for suppliers: the master is ~3,000 rows, so
the job reads ``dbo.supplier_master`` through ``common.jdbc_utils`` (credentials from the
Hadoop credential provider, alias ``erp.db.password``) and rebuilds the dimension in full.

* ``supplier_sk`` is stable across runs (``surrogate_keys.stable_surrogate_keys``);
* ``rating`` is the vendor scorecard rating 0.00-5.00 (DECIMAL(3,2)); ``rating_band``
  follows BR-21 (``business_rules.rating_band``) - evaluated as a CASE expression here,
  keep the thresholds in step;
* ``active_flag`` = ERP status ``A`` (active) or ``H`` (payment hold, still delivering);
  ``I`` (inactive) and ``X`` (blocked) are inactive.  Suppliers no longer returned by the
  ERP stay in the dimension as inactive (open purchase orders still reference them);
* payment terms are normalised (``NET 30`` / ``Net30`` -> ``NET30``).

The source table name comes from ``feeds.yaml`` (``jdbc_extracts.supplier_master``) and must
be one of :data:`ALLOWED_SOURCE_TABLES`.
"""
import collections
import logging

from pyspark.sql import functions as F

from store_analytics.common.constants import ID_PATTERNS
from store_analytics.common.dataframe_utils import deduplicate, split_valid_invalid
from store_analytics.common.exceptions import ConfigError, DataQualityError
from store_analytics.common.job_base import SparkJob
from store_analytics.common.table_registry import Tables
from store_analytics.engineering.core.scd2_utils import materialize_for_overwrite
from store_analytics.engineering.core.surrogate_keys import stable_surrogate_keys, validate_surrogate_keys

LOG = logging.getLogger(__name__)

JDBC_SOURCE = "erp"
DEFAULT_SOURCE_TABLE = "dbo.supplier_master"
ALLOWED_SOURCE_TABLES = ("dbo.supplier_master", "dbo.supplier_master_v", "stage.supplier_master_snapshot")
SOURCE_COLUMNS = ("SUPPLIER_ID", "SUPPLIER_NAME", "COUNTRY_CODE", "LEAD_TIME_DAYS", "MIN_ORDER_QTY",
                  "PAYMENT_TERMS_CD", "VENDOR_RATING", "STATUS_CD", "LAST_MODIFIED_TS")
ACTIVE_STATUSES = ("A", "H")
DIM_SUPPLIER_COLUMNS = ("supplier_sk", "supplier_id", "supplier_name", "country_cd", "lead_time_days",
                        "min_order_qty", "payment_terms", "rating", "rating_band", "active_flag", "extract_ts",
                        "load_ts")
#: lead times above this are data entry errors (days typed as hours); capped, not rejected
MAX_LEAD_TIME_DAYS = 180
DEFAULT_LEAD_TIME_DAYS = 7


def rating_band_expr(column="rating"):
    """BR-21 as a Spark expression (mirror of business_rules.rating_band)."""
    rating = F.col(column)
    return (F.when(rating.isNull(), F.lit("UNRATED"))
            .when(rating >= 4.5, F.lit("PREFERRED"))
            .when(rating >= 3.5, F.lit("APPROVED"))
            .when(rating >= 2.5, F.lit("WATCHLIST"))
            .otherwise(F.lit("PROBATION")))


def normalize_payment_terms_expr(column="payment_terms_cd"):
    """``NET 30``/``net30``/``N30`` -> ``NET30``; ``2/10 NET 30`` -> ``2/10NET30``; blanks -> NULL."""
    text = F.upper(F.regexp_replace(F.trim(F.col(column)), r"\s+", ""))
    text = F.regexp_replace(text, r"^N(\d+)$", "NET$1")
    return F.when(text == "", F.lit(None)).otherwise(text)


def source_table_name(config):
    """Configured ERP table (validated against the whitelist)."""
    table = DEFAULT_SOURCE_TABLE
    if config is not None:
        table = config.get("feeds.jdbc_extracts.supplier_master.source_table",
                           config.get("jdbc_extracts.supplier_master.source_table", DEFAULT_SOURCE_TABLE)) \
            or DEFAULT_SOURCE_TABLE
    if table not in ALLOWED_SOURCE_TABLES:
        raise ConfigError("supplier master table %r is not an allowed source (%s)"
                          % (table, ", ".join(ALLOWED_SOURCE_TABLES)), key="jdbc_extracts.supplier_master.source_table")
    return table


def supplier_pushdown_query(table):
    """``(SELECT <columns> FROM <table>) q`` - the column list is fixed, the table whitelisted."""
    from store_analytics.common.jdbc_utils import build_pushdown_query
    return build_pushdown_query(table, list(SOURCE_COLUMNS), alias="q")


def normalize_supplier_extract(extract_df, extract_ts=None):
    """ERP rows -> dimension attribute columns (no keys yet); returns ``(valid, rejected)``."""
    renamed = extract_df.toDF(*[c.lower() for c in extract_df.columns])
    # ids are typed by hand in the ERP; " sup20001 " and "SUP20001" are the same supplier
    renamed = renamed.withColumn("supplier_id", F.upper(F.trim(F.col("supplier_id"))))
    latest = deduplicate(renamed, ["supplier_id"], ["last_modified_ts"], keep="last")
    extract_value = F.current_timestamp() if extract_ts is None else F.lit(str(extract_ts)).cast("timestamp")
    lead = F.col("lead_time_days").cast("int")
    rating = F.col("vendor_rating").cast("decimal(5,2)")
    shaped = latest.select(
        F.upper(F.trim(F.col("supplier_id"))).alias("supplier_id"),
        F.regexp_replace(F.trim(F.col("supplier_name")), r"\s+", " ").alias("supplier_name"),
        F.upper(F.trim(F.col("country_code"))).alias("country_cd"),
        F.when(lead.isNull() | (lead < 0), F.lit(DEFAULT_LEAD_TIME_DAYS))
         .when(lead > MAX_LEAD_TIME_DAYS, F.lit(MAX_LEAD_TIME_DAYS)).otherwise(lead).alias("lead_time_days"),
        F.when(F.col("min_order_qty").cast("int") > 0, F.col("min_order_qty").cast("int"))
         .otherwise(F.lit(1)).alias("min_order_qty"),
        normalize_payment_terms_expr("payment_terms_cd").alias("payment_terms"),
        F.when((rating >= 0) & (rating <= 5), rating).cast("decimal(3,2)").alias("rating"),
        F.upper(F.trim(F.col("status_cd"))).isin(*ACTIVE_STATUSES).alias("active_flag"),
        extract_value.alias("extract_ts"),
    ).withColumn("rating_band", rating_band_expr("rating"))
    checks = F.when(F.col("supplier_id").isNull() | ~F.col("supplier_id").rlike(ID_PATTERNS["supplier_id"]),
                    F.lit("BAD_SUPPLIER_ID")) \
        .when(F.col("supplier_name").isNull() | (F.col("supplier_name") == ""), F.lit("MISSING_NAME")) \
        .when(F.length(F.col("country_cd")) != 2, F.lit("BAD_COUNTRY"))
    flagged = shaped.withColumn("reject_reason", checks.otherwise(F.lit(None)))
    valid, rejected = split_valid_invalid(flagged, F.col("reject_reason").isNull())
    return valid.drop("reject_reason"), rejected


def build_dim_supplier(extract_df, existing_dim_df, extract_ts=None, load_ts=None):
    """Full dim_supplier frame (DDL order); ``existing_dim_df`` may be ``None`` on the first load.

    Returns ``(dim_df, rejected_df, new_supplier_count)``.
    """
    valid, rejected = normalize_supplier_extract(extract_df, extract_ts)
    keyed, new_count = stable_surrogate_keys(valid, existing_dim_df, ["supplier_id"], "supplier_sk")
    load_value = F.current_timestamp() if load_ts is None else F.lit(str(load_ts)).cast("timestamp")
    keyed = keyed.withColumn("load_ts", load_value)
    if existing_dim_df is not None:
        dropped = (existing_dim_df.join(valid.select("supplier_id"), "supplier_id", "left_anti")
                   .withColumn("active_flag", F.lit(False)))
        keyed = keyed.select(*DIM_SUPPLIER_COLUMNS).unionByName(dropped.select(*DIM_SUPPLIER_COLUMNS))
    return keyed.select(*DIM_SUPPLIER_COLUMNS), rejected, new_count


BAND_RANKS = {"PREFERRED": 4, "APPROVED": 3, "WATCHLIST": 2, "PROBATION": 1, "UNRATED": 0}


def _band_rank(column):
    expr = None
    for band, rank in sorted(BAND_RANKS.items(), key=lambda item: -item[1]):
        expr = F.when(F.col(column) == band, F.lit(rank)) if expr is None else expr.when(F.col(column) == band,
                                                                                           F.lit(rank))
    return expr.otherwise(F.lit(0))


def supplier_change_summary(new_dim_df, existing_dim_df, lead_time_jump_days=7):
    """What changed since the last build, for the replenishment team's morning mail.

    ``{"lead_time_changes", "lead_time_jumps", "rating_downgrades", "rating_upgrades",
    "deactivated", "reactivated", "payment_terms_changes"}``.  A "jump" is a lead time that
    grew by ``lead_time_jump_days`` or more - those break the reorder points computed by
    analytics.replenishment_analysis until the next weekly run.
    """
    keys = ["supplier_id"]
    old = existing_dim_df.select(*(keys + [F.col("lead_time_days").alias("old_lead"),
                                           F.col("rating_band").alias("old_band"),
                                           F.col("active_flag").alias("old_active"),
                                           F.col("payment_terms").alias("old_terms")]))
    joined = new_dim_df.select("supplier_id", "lead_time_days", "rating_band", "active_flag", "payment_terms") \
        .join(old, keys, "inner")
    row = joined.agg(
        F.sum(F.when(F.col("lead_time_days") != F.col("old_lead"), 1).otherwise(0)).alias("lead_time_changes"),
        F.sum(F.when(F.col("lead_time_days") - F.col("old_lead") >= int(lead_time_jump_days), 1).otherwise(0))
         .alias("lead_time_jumps"),
        F.sum(F.when(_band_rank("rating_band") < _band_rank("old_band"), 1).otherwise(0)).alias("rating_downgrades"),
        F.sum(F.when(_band_rank("rating_band") > _band_rank("old_band"), 1).otherwise(0)).alias("rating_upgrades"),
        F.sum(F.when(F.col("old_active") & ~F.col("active_flag"), 1).otherwise(0)).alias("deactivated"),
        F.sum(F.when(~F.col("old_active") & F.col("active_flag"), 1).otherwise(0)).alias("reactivated"),
        F.sum(F.when(~F.col("payment_terms").eqNullSafe(F.col("old_terms")), 1).otherwise(0))
         .alias("payment_terms_changes"),
    ).collect()[0]
    return collections.OrderedDict((name, int(row[name] or 0)) for name in (
        "lead_time_changes", "lead_time_jumps", "rating_downgrades", "rating_upgrades", "deactivated",
        "reactivated", "payment_terms_changes"))


class DimSupplierBuildJob(SparkJob):
    """Rebuild synth_core.dim_supplier from the ERP supplier master (JDBC)."""

    job_name = "build_dim_supplier"
    pipeline = "inventory_replenishment"
    input_tables = (Tables.DIM_SUPPLIER,)
    input_sources = ("jdbc:erp/dbo.supplier_master",)
    output_tables = (Tables.DIM_SUPPLIER,)
    spark_profile = "small"

    def read_supplier_master(self):
        """The ERP extract; isolated so tests can replace the JDBC read."""
        from store_analytics.common import jdbc_utils
        table = source_table_name(self.config)
        query = supplier_pushdown_query(table)
        self.logger.info("Reading supplier master %s from JDBC source %s", table, JDBC_SOURCE)
        return jdbc_utils.read_jdbc_table(self.spark, JDBC_SOURCE, query, self.config)

    def execute(self):
        extract = self.persist(self.read_supplier_master())
        extracted = extract.count()
        min_rows = self.config.get_int("dim_supplier.min_extract_rows", 1)
        if extracted < min_rows:
            raise DataQualityError("supplier master returned %d row(s), expected at least %d" % (extracted, min_rows),
                                   rule_id="DIM_SUPPLIER_EXTRACT_ROWS")
        existing = self.persist(self.read_table(Tables.DIM_SUPPLIER))
        existing_count = existing.count()
        if existing_count and extracted < existing_count * self.config.get_float("dim_supplier.min_ratio", 0.5):
            # an ERP view returning half the suppliers means a broken filter, not a purge
            raise DataQualityError("supplier master shrank from %d to %d rows" % (existing_count, extracted),
                                   rule_id="DIM_SUPPLIER_SHRINK")
        dim, rejected, new_count = build_dim_supplier(extract, existing if existing_count else None)
        dim = materialize_for_overwrite(dim)
        report = validate_surrogate_keys(dim, "supplier_sk", key_cols=["supplier_id"], table_name=Tables.DIM_SUPPLIER)
        rejected_count = rejected.count()
        if rejected_count:
            self.logger.warning("%d supplier row(s) rejected, e.g. %s", rejected_count,
                                [r["supplier_id"] for r in rejected.select("supplier_id").limit(5).collect()])
        changes = supplier_change_summary(dim, existing) if existing_count else {}
        if changes.get("lead_time_jumps"):
            self.logger.warning("%d supplier(s) with a lead time increase of a week or more", changes["lead_time_jumps"])
        self.write_table(dim.coalesce(1), Tables.DIM_SUPPLIER, mode="overwrite")
        bands = dict((r["rating_band"], int(r["count"])) for r in dim.groupBy("rating_band").count().collect())
        active = dim.where(F.col("active_flag")).count()
        metrics = collections.OrderedDict([
            ("extracted_rows", extracted),
            ("rejected_rows", rejected_count),
            ("suppliers", report["rows"]),
            ("active_suppliers", active),
            ("new_suppliers", new_count),
            ("max_supplier_sk", report["max_sk"]),
        ])
        metrics.update(changes)
        for band, count in sorted(bands.items(), key=lambda item: str(item[0])):
            metrics["rating_band_%s" % str(band).lower()] = count
        return metrics


if __name__ == "__main__":
    import sys
    sys.exit(DimSupplierBuildJob.main())
