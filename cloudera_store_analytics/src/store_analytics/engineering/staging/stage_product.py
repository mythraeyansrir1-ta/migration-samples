"""
Stage the product catalog: synth_raw.product_catalog_raw -> synth_stage.stg_product.

PRODUCT_CATALOG_yyyymmdd.csv is a *full* catalog extract from the PIM (OpenCSV quoting,
OpenCSVSerde raw table, every column STRING).  stg_product is therefore not partitioned and
is overwritten with the latest complete catalog; core/dim_product_scd2.py compares it with
the dimension to build the SCD2 history.

Because a truncated PIM extract would make every missing SKU look discontinued downstream,
the job refuses to replace the catalog when it shrinks by more than
``staging.product.max_catalog_shrink_pct`` (default 20%) compared with the staged one.

Rules:

* ``attributes_json`` -> MAP<STRING,STRING> with ``from_json`` (malformed JSON -> NULL map,
  counted).  Non-string JSON values are kept as their JSON text ("pack_count": 6 -> "6").
* the category must belong to the department (constants.CATEGORIES) and the subcategory to
  the category (S + category digits + 2); missing names are filled from the constants
* list price > 0, unit cost >= 0; cost above list price is legal (loss leaders) but counted
* a SKU listed twice keeps the last line of the file (PIM appends corrections at the end)
"""
from pyspark.sql import functions as F
from pyspark.sql.types import MapType, StringType

from store_analytics.common.constants import CATEGORIES, DEPARTMENTS, UOMS
from store_analytics.common.dataframe_utils import add_record_hash
from store_analytics.common.exceptions import DataQualityError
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
from store_analytics.engineering.staging.stage_pos_line_items import normalize_upc

ATTRIBUTES_SCHEMA = MapType(StringType(), StringType())
DEFAULT_MAX_SHRINK_PCT = 20.0
DEFAULT_UOM = "EA"
RECORD_HASH_COLUMNS = ("sku_id", "upc", "product_name", "brand", "dept_cd", "category_cd", "subcategory_cd",
                       "supplier_id", "unit_cost", "list_price", "uom", "pack_size", "discontinue_date",
                       "private_label_flag", "attributes")


def _literal_map(pairs):
    items = []
    for key, value in sorted(pairs):
        items.extend([F.lit(key), F.lit(value)])
    return F.create_map(*items)


def category_reference():
    """``(category -> dept, category -> name, dept -> name)`` map columns from constants."""
    return (_literal_map((code, dept) for code, (dept, _) in CATEGORIES.items()),
            _literal_map((code, name) for code, (_, name) in CATEGORIES.items()),
            _literal_map(DEPARTMENTS.items()))


def parse_attributes(column="attributes_json"):
    """JSON object text -> MAP<STRING,STRING>; blank -> empty map, malformed -> NULL."""
    text = clean_string(column)
    return F.when(text.isNull(), F.create_map().cast(ATTRIBUTES_SCHEMA)) \
            .otherwise(F.from_json(text, ATTRIBUTES_SCHEMA))


def cleanse_products(df):
    """Typed, trimmed catalog rows with names filled from the reference constants."""
    cat_dept, cat_name, dept_name = category_reference()
    category = clean_string("category_cd", upper=True)
    dept = clean_string("dept_cd", upper=True)
    attributes_text = clean_string("attributes_json")
    cleansed = df.select(
        clean_string("sku_id", upper=True).alias("sku_id"),
        normalize_upc(clean_string("upc")).alias("upc"),
        F.regexp_replace(clean_string("product_name"), "\\s+", " ").alias("product_name"),
        clean_string("brand").alias("brand"),
        dept.alias("dept_cd"),
        F.coalesce(clean_string("dept_name", upper=True), dept_name[dept]).alias("dept_name"),
        category.alias("category_cd"),
        F.coalesce(clean_string("category_name"), cat_name[category]).alias("category_name"),
        clean_string("subcategory_cd", upper=True).alias("subcategory_cd"),
        clean_string("subcategory_name").alias("subcategory_name"),
        clean_string("supplier_id", upper=True).alias("supplier_id"),
        parse_amount("unit_cost", 18, 4).alias("unit_cost"),
        parse_amount("list_price").alias("list_price"),
        F.coalesce(clean_string("uom", upper=True), F.lit(DEFAULT_UOM)).alias("uom"),
        F.coalesce(parse_int("pack_size"), F.lit(1)).alias("pack_size"),
        parse_date("launch_date").alias("launch_date"),
        parse_date("discontinue_date").alias("discontinue_date"),
        F.coalesce(parse_flag("private_label_flag"), F.lit(False)).alias("private_label_flag"),
        parse_attributes("attributes_json").alias("attributes"),
        attributes_text.isNotNull().alias("_has_attributes_text"),
        cat_dept[category].alias("_expected_dept"),
        F.col("ingest_dt"),
    )
    cleansed = cleansed.withColumn("attributes_invalid",
                                   F.col("_has_attributes_text") & F.col("attributes").isNull())
    return add_record_hash(cleansed.drop("_has_attributes_text"), list(RECORD_HASH_COLUMNS))


PRODUCT_REJECT_RULES = (
    reject_rule("BAD_SKU", "sku_id IS NULL OR NOT sku_id RLIKE '^SKU[0-9]{7}$'"),
    reject_rule("MISSING_NAME", "product_name IS NULL"),
    reject_rule("BAD_DEPT", "dept_cd IS NULL OR dept_cd NOT IN (%s)" % ", ".join("'%s'" % d for d in sorted(DEPARTMENTS))),
    reject_rule("CATEGORY_DEPT_MISMATCH", "_expected_dept IS NOT NULL AND _expected_dept <> dept_cd"),
    reject_rule("SUBCATEGORY_MISMATCH", "subcategory_cd IS NOT NULL AND (NOT subcategory_cd RLIKE '^S[0-9]{6}$' "
                                        "OR substr(subcategory_cd, 2, 4) <> substr(category_cd, 2, 4))"),
    reject_rule("BAD_LIST_PRICE", "list_price IS NULL OR list_price <= 0"),
    reject_rule("BAD_UNIT_COST", "unit_cost IS NULL OR unit_cost < 0"),
    reject_rule("BAD_UOM", "uom NOT IN (%s)" % ", ".join("'%s'" % u for u in UOMS)),
    reject_rule("BAD_PACK_SIZE", "pack_size < 1"),
    reject_rule("DISCONTINUED_BEFORE_LAUNCH", "discontinue_date IS NOT NULL AND launch_date IS NOT NULL "
                                              "AND discontinue_date < launch_date"),
    reject_rule("BAD_SUPPLIER_ID", "supplier_id IS NOT NULL AND NOT supplier_id RLIKE '^SUP[0-9]{5}$'"),
)


class StageProductJob(StageJob):
    """Stage the full PIM catalog into synth_stage.stg_product (unpartitioned overwrite)."""

    job_name = "stage_product"
    pipeline = "reference_data"
    input_tables = (Tables.RAW_PRODUCT_CATALOG, Tables.STG_PRODUCT)
    output_tables = (Tables.STG_PRODUCT,)
    output_paths = ("hdfs:/data/synthmart/reject/product_catalog",)
    spark_profile = "small"

    feed = "product_catalog"
    source_table = Tables.RAW_PRODUCT_CATALOG
    target_table = Tables.STG_PRODUCT
    target_partition_col = None
    reject_rules = PRODUCT_REJECT_RULES

    def transform(self, df):
        # narrow transformations only, so the id still follows the file order
        return cleanse_products(df).withColumn("_line_seq", F.monotonically_increasing_id())

    def dedup_strategy(self):
        return LatestRecordStrategy(["sku_id"], ["_line_seq"])

    def profile_cleansed(self, cleansed, metrics):
        stats = cleansed.agg(
            F.sum(F.when(F.col("attributes_invalid"), 1).otherwise(0)).alias("bad_json"),
            F.sum(F.when(F.col("_expected_dept").isNull(), 1).otherwise(0)).alias("unknown_category"),
            F.sum(F.when(F.col("unit_cost") > F.col("list_price"), 1).otherwise(0)).alias("negative_margin"),
            F.sum(F.when(F.col("upc").isNull(), 1).otherwise(0)).alias("no_upc"),
        ).collect()[0]
        metrics["invalid_attribute_json"] = int(stats["bad_json"] or 0)
        metrics["unknown_category_skus"] = int(stats["unknown_category"] or 0)
        metrics["negative_margin_skus"] = int(stats["negative_margin"] or 0)
        metrics["skus_without_upc"] = int(stats["no_upc"] or 0)
        return metrics

    def post_validate(self, final_df, metrics):
        """Refuse to replace the catalog with a much smaller one (truncated PIM extract)."""
        new_count = metrics.get("written_rows", 0)
        minimum = int(self.feed_setting("min_expected_records", 1) or 1)
        if new_count < minimum:
            raise DataQualityError("catalog has %d SKU(s), fewer than the expected minimum %d" % (new_count, minimum),
                                   rule_id="product_catalog_min_records")
        current = self.read_table(Tables.STG_PRODUCT).count()
        metrics["previous_catalog_skus"] = current
        if current:
            shrink_pct = round(100.0 * (current - new_count) / current, 4)
            metrics["catalog_shrink_pct"] = shrink_pct
            limit = float(self.feed_setting("max_catalog_shrink_pct", DEFAULT_MAX_SHRINK_PCT))
            if shrink_pct > limit and not self.param("force", False, cast=bool):
                raise DataQualityError("catalog shrinks from %d to %d SKUs (%.2f%% > %.2f%%); rerun with "
                                       "--param force=true if the PIM confirms the delisting"
                                       % (current, new_count, shrink_pct, limit),
                                       rule_id="product_catalog_shrink",
                                       details={"previous": current, "new": new_count})
        return metrics


if __name__ == "__main__":  # pragma: no cover
    import sys
    sys.exit(StageProductJob.main())
