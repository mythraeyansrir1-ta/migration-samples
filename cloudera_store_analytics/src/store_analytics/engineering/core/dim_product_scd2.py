"""
synth_core.dim_product - product dimension, SCD type 2 over the merchandising catalog.

Source: ``synth_stage.stg_product`` (``StageProductJob``; the PRODUCT_CATALOG file is a
delta of changed SKUs on weekdays and a full catalog on Sundays).

Change handling
---------------
* tracked (new version): name, brand, hierarchy, supplier, unit cost, list price,
  private label flag, attributes;
* type 1 (overwritten on every version): ``upc`` - a corrected UPC must also apply to
  history, last year's POS scan data joins on it;
* a version becomes effective at ``dim_product.effective_hour`` (06:00 UTC) of the business
  date of the catalog file: the file is published at 05:30 and the stores load the new
  prices before opening.  On the very first load the launch date is used instead, so old
  sales find a version;
* SKUs with a ``discontinue_date`` on/before the business date are closed (no open version
  left) when ``dim_product.close_discontinued`` is on (default).  Sales of a closed SKU
  after that date get ``UNKNOWN_SK`` and show up in the DQ report - which is the point;
* the unknown member ``product_sk = -1`` is kept.

Rows failing validation are not merged; they are counted and written to the reject
directory by the staging job already, so here they only produce metrics and a log line.
"""
import collections
import datetime
import logging

from pyspark.sql import functions as F

from store_analytics.common.constants import CATEGORIES, DEPARTMENTS, ID_PATTERNS
from store_analytics.common.dataframe_utils import deduplicate, split_valid_invalid
from store_analytics.common.date_utils import format_date
from store_analytics.common.exceptions import DataQualityError
from store_analytics.common.job_base import SparkJob
from store_analytics.common.table_registry import Tables
from store_analytics.engineering.core.scd2_utils import (
    Scd2Result,
    apply_scd2,
    assert_scd2_integrity,
    materialize_for_overwrite,
    overwrite_type1_columns,
    propagate_type1_columns,
)
from store_analytics.engineering.core.surrogate_keys import ensure_unknown_member, validate_surrogate_keys

LOG = logging.getLogger(__name__)

KEY_COLUMNS = ("sku_id",)
TRACKED_COLUMNS = ("product_name", "brand", "dept_cd", "dept_name", "category_cd", "category_name",
                   "subcategory_cd", "subcategory_name", "supplier_id", "unit_cost", "list_price",
                   "private_label_flag", "attributes")
TYPE1_COLUMNS = ("upc",)
UNKNOWN_PRODUCT_DEFAULTS = {"sku_id": "UNKNOWN", "product_name": "Unknown product", "dept_cd": "D00",
                            "dept_name": "UNKNOWN", "category_cd": "C0000", "category_name": "Unknown"}
DEFAULT_EFFECTIVE_HOUR = 6
#: unit cost above list price is a loss leader in GROCERY, a data error anywhere else
LOSS_LEADER_DEPARTMENTS = ("D10",)
#: attributes the e-commerce team asked us not to version (they change daily)
VOLATILE_ATTRIBUTES = ("rating_avg", "review_count", "web_rank")
MAX_REASONABLE_MARKUP = 20.0


def _mapping_expr(column, mapping, default=None):
    expr = None
    for key, value in sorted(mapping.items()):
        expr = F.when(F.col(column) == key, F.lit(value)) if expr is None else \
            expr.when(F.col(column) == key, F.lit(value))
    return expr.otherwise(F.lit(default))


def category_department_expr(column="category_cd"):
    """Department code a category belongs to according to constants.CATEGORIES."""
    return _mapping_expr(column, dict((cat, dept) for cat, (dept, _) in CATEGORIES.items()))


def clean_attributes_expr(column="attributes"):
    """Attributes map with lower-case keys, no empty values and no volatile keys.

    Spark 2.4: built with ``filter``/``transform`` + ``map_from_arrays`` (no map_filter).
    """
    volatile = ", ".join("'%s'" % key for key in VOLATILE_ATTRIBUTES)
    return F.expr(
        "CASE WHEN {c} IS NULL THEN NULL ELSE map_from_arrays("
        "transform(filter(map_keys({c}), k -> {c}[k] IS NOT NULL AND trim({c}[k]) != '' "
        "AND NOT lower(k) IN ({v})), k -> lower(trim(k))), "
        "transform(filter(map_keys({c}), k -> {c}[k] IS NOT NULL AND trim({c}[k]) != '' "
        "AND NOT lower(k) IN ({v})), k -> trim({c}[k]))) END".format(c=column, v=volatile))


def prepare_incoming_products(stg_df):
    """Latest catalog row per SKU, conformed: trimmed text, upper codes, rounded prices.

    Department/category names missing in the file are filled from constants (the vendor
    portal sends codes only for new SKUs since 2022).
    """
    latest = deduplicate(stg_df, ["sku_id"], ["load_ts", "ingest_dt"], keep="last")
    dept_names = _mapping_expr("dept_cd", DEPARTMENTS)
    cat_names = _mapping_expr("category_cd", dict((k, v[1]) for k, v in CATEGORIES.items()))
    conformed = latest.select(
        F.upper(F.trim(F.col("sku_id"))).alias("sku_id"),
        F.regexp_replace(F.trim(F.col("upc")), r"[^0-9]", "").alias("upc"),
        F.regexp_replace(F.trim(F.col("product_name")), r"\s+", " ").alias("product_name"),
        F.trim(F.col("brand")).alias("brand"),
        F.upper(F.trim(F.col("dept_cd"))).alias("dept_cd"),
        F.col("dept_name"),
        F.upper(F.trim(F.col("category_cd"))).alias("category_cd"),
        F.col("category_name"),
        F.upper(F.trim(F.col("subcategory_cd"))).alias("subcategory_cd"),
        F.trim(F.col("subcategory_name")).alias("subcategory_name"),
        F.upper(F.trim(F.col("supplier_id"))).alias("supplier_id"),
        F.round(F.col("unit_cost").cast("decimal(18,4)"), 4).cast("decimal(18,4)").alias("unit_cost"),
        F.round(F.col("list_price").cast("decimal(18,2)"), 2).cast("decimal(18,2)").alias("list_price"),
        F.coalesce(F.col("private_label_flag"), F.lit(False)).alias("private_label_flag"),
        clean_attributes_expr("attributes").alias("attributes"),
        F.col("launch_date"),
        F.col("discontinue_date"),
        F.col("ingest_dt"),
    )
    return (conformed
            .withColumn("dept_name", F.coalesce(F.upper(F.trim(F.col("dept_name"))), dept_names))
            .withColumn("category_name", F.coalesce(F.trim(F.col("category_name")), cat_names)))


def validate_products(df):
    """Split into ``(valid, rejected)``; rejected rows carry ``reject_reason``."""
    checks = [
        (F.col("sku_id").isNull() | ~F.col("sku_id").rlike(ID_PATTERNS["sku_id"]), "BAD_SKU_ID"),
        (F.col("product_name").isNull() | (F.col("product_name") == ""), "MISSING_NAME"),
        (~F.col("dept_cd").isin(*sorted(DEPARTMENTS)), "UNKNOWN_DEPARTMENT"),
        (~F.col("category_cd").isin(*sorted(CATEGORIES)), "UNKNOWN_CATEGORY"),
        (category_department_expr() != F.col("dept_cd"), "CATEGORY_DEPT_MISMATCH"),
        (F.col("subcategory_cd").isNotNull() &
         (F.substring(F.col("subcategory_cd"), 2, 4) != F.substring(F.col("category_cd"), 2, 4)), "SUBCATEGORY_MISMATCH"),
        (F.col("list_price").isNull() | (F.col("list_price") <= 0), "BAD_LIST_PRICE"),
        (F.col("unit_cost").isNull() | (F.col("unit_cost") < 0), "BAD_UNIT_COST"),
        ((F.col("unit_cost") > 0) & (F.col("list_price") / F.col("unit_cost") > MAX_REASONABLE_MARKUP),
         "IMPLAUSIBLE_MARKUP"),
    ]
    reason = None
    for condition, label in checks:
        reason = F.when(condition, F.lit(label)) if reason is None else reason.when(condition, F.lit(label))
    flagged = df.withColumn("reject_reason", reason.otherwise(F.lit(None)))
    valid, rejected = split_valid_invalid(flagged, F.col("reject_reason").isNull())
    # UPCs are optional (store-made items); a malformed one is nulled, not rejected
    valid = valid.withColumn("upc", F.when(F.col("upc").rlike(ID_PATTERNS["upc"]), F.col("upc")))
    return valid.drop("reject_reason"), rejected


def effective_ts_for(run_date, hour=DEFAULT_EFFECTIVE_HOUR):
    """``datetime`` at which a catalog change of business date ``run_date`` takes effect."""
    return datetime.datetime.combine(run_date, datetime.time(int(hour), 0, 0))


def add_effective_ts(df, run_date, hour=DEFAULT_EFFECTIVE_HOUR, initial_load=False, column="catalog_effective_ts"):
    """Add the effective timestamp column; the first load back-dates versions to the launch date."""
    run_ts = F.lit(effective_ts_for(run_date, hour).strftime("%Y-%m-%d %H:%M:%S")).cast("timestamp")
    if initial_load:
        launch = F.col("launch_date").cast("timestamp")
        return df.withColumn(column, F.when(launch.isNotNull() & (launch < run_ts), launch).otherwise(run_ts))
    return df.withColumn(column, run_ts)


def flag_discontinued(df, run_date, column="is_discontinued"):
    """Boolean column: discontinue date reached on/before the business date."""
    as_of = F.lit(format_date(run_date)).cast("date")
    return df.withColumn(column, F.col("discontinue_date").isNotNull() & (F.col("discontinue_date") <= as_of))


def price_change_summary(incoming_df, current_df):
    """Counts of price increases / decreases against the open versions (merch KPI log line)."""
    open_versions = current_df.where(F.col("is_current")).select(
        "sku_id", F.col("list_price").alias("old_price"), F.col("unit_cost").alias("old_cost"))
    joined = incoming_df.select("sku_id", "list_price", "unit_cost").join(open_versions, "sku_id")
    row = joined.agg(
        F.sum(F.when(F.col("list_price") > F.col("old_price"), 1).otherwise(0)).alias("price_up"),
        F.sum(F.when(F.col("list_price") < F.col("old_price"), 1).otherwise(0)).alias("price_down"),
        F.sum(F.when(F.col("unit_cost") != F.col("old_cost"), 1).otherwise(0)).alias("cost_changed"),
    ).collect()[0]
    return dict((k, int(row[k] or 0)) for k in ("price_up", "price_down", "cost_changed"))


def loss_leader_count(df):
    """SKUs priced under cost outside the loss-leader departments."""
    return df.where((F.col("unit_cost") > F.col("list_price")) &
                    ~F.col("dept_cd").isin(*LOSS_LEADER_DEPARTMENTS)).count()


def build_dim_product(current_df, incoming_df, run_date, effective_hour=DEFAULT_EFFECTIVE_HOUR, initial_load=False,
                      close_discontinued=True, load_ts=None):
    """Merge prepared+validated catalog rows into the dimension; returns the Scd2Result.

    The result's ``dimension_df`` has the type-1 columns propagated and the unknown member.
    """
    staged = add_effective_ts(incoming_df, run_date, effective_hour, initial_load=initial_load)
    delete_col = None
    if close_discontinued:
        staged = flag_discontinued(staged, run_date)
        delete_col = "is_discontinued"
    result = apply_scd2(current_df, staged, list(KEY_COLUMNS), list(TRACKED_COLUMNS), "catalog_effective_ts",
                        "product_sk", delete_flag_col=delete_col, load_ts=load_ts)
    dimension = overwrite_type1_columns(result.dimension_df, incoming_df, list(KEY_COLUMNS), list(TYPE1_COLUMNS))
    dimension = propagate_type1_columns(dimension, list(KEY_COLUMNS), list(TYPE1_COLUMNS))
    dimension = ensure_unknown_member(dimension, "product_sk", UNKNOWN_PRODUCT_DEFAULTS)
    return Scd2Result(dimension, result.inserted, result.updated, result.unchanged, result.deleted, result.details)


class DimProductScd2Job(SparkJob):
    """Merge the day's catalog delivery into synth_core.dim_product (SCD2)."""

    job_name = "build_dim_product"
    pipeline = "reference_data"
    input_tables = (Tables.STG_PRODUCT, Tables.DIM_PRODUCT)
    output_tables = (Tables.DIM_PRODUCT,)
    spark_profile = "medium"

    def catalog_ingest_dt(self):
        return self.param("ingest_dt", self.run_date_str)

    def read_catalog(self):
        ingest_dt = self.catalog_ingest_dt()
        catalog = self.read_table(Tables.STG_PRODUCT)
        if self.param("all_deliveries", False, cast=bool):
            return catalog
        return catalog.where(F.col("ingest_dt") == ingest_dt)

    def execute(self):
        catalog = self.persist(self.read_catalog())
        if not catalog.take(1):
            return self.skip("no catalog delivery for ingest_dt=%s" % self.catalog_ingest_dt())

        current = self.persist(self.read_table(Tables.DIM_PRODUCT))
        initial_load = self.param("initial_load", None, cast=bool)
        if initial_load is None:
            initial_load = not current.where(F.col("product_sk") > 0).take(1)
        if initial_load:
            self.logger.warning("dim_product has no members: initial load, versions start at the launch date")

        prepared = prepare_incoming_products(catalog)
        valid, rejected = validate_products(prepared)
        valid = self.persist(valid)
        rejected_count = rejected.count()
        incoming_count = valid.count()
        reject_limit = self.config.get_float("dim_product.max_reject_pct", 2.0)
        total = incoming_count + rejected_count
        reject_pct = round(100.0 * rejected_count / total, 4) if total else 0.0
        if rejected_count:
            reasons = dict((r["reject_reason"], int(r["count"]))
                           for r in rejected.groupBy("reject_reason").count().collect())
            self.logger.warning("%d catalog row(s) rejected (%.2f%%): %s", rejected_count, reject_pct, reasons)
            if reject_pct > reject_limit:
                raise DataQualityError("%.2f%% of the catalog rows were rejected (limit %.2f%%)"
                                       % (reject_pct, reject_limit), rule_id="DIM_PRODUCT_REJECT_PCT",
                                       details=reasons)

        price_changes = price_change_summary(valid, current) if not initial_load else {}
        loss_leaders = loss_leader_count(valid)
        result = build_dim_product(
            current, valid, self.run_date,
            effective_hour=self.config.get_int("dim_product.effective_hour", DEFAULT_EFFECTIVE_HOUR),
            initial_load=initial_load,
            close_discontinued=self.config.get_bool("dim_product.close_discontinued", True))

        dimension = materialize_for_overwrite(result.dimension_df)
        integrity = assert_scd2_integrity(dimension, list(KEY_COLUMNS), sk_col="product_sk",
                                          table_name=Tables.DIM_PRODUCT)
        sk_report = validate_surrogate_keys(dimension, "product_sk", key_cols=list(KEY_COLUMNS), current_only=True,
                                            table_name=Tables.DIM_PRODUCT)
        self.write_table(dimension, Tables.DIM_PRODUCT, mode="overwrite")

        metrics = collections.OrderedDict([
            ("catalog_rows", incoming_count),
            ("rejected_rows", rejected_count),
            ("reject_pct", reject_pct),
            ("initial_load", bool(initial_load)),
            ("loss_leader_skus", loss_leaders),
            ("versions", sk_report["rows"]),
            ("products", integrity["keys"]),
            ("closed_products", integrity["no_current"]),
            ("max_product_sk", sk_report["max_sk"]),
        ])
        metrics.update(result.metrics(prefix="scd2_"))
        metrics.update(price_changes)
        return metrics


if __name__ == "__main__":
    import sys
    sys.exit(DimProductScd2Job.main())
