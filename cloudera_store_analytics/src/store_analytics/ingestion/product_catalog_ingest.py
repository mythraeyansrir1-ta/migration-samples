"""
Merchandising product catalog (``PRODUCT_CATALOG_yyyymmdd.csv``) -> synth_raw.product_catalog_raw.

The PIM export is a *full snapshot* of the active assortment in OpenCSV style (every field
quoted, embedded quotes doubled - ``attributes_json`` is a JSON object inside a CSV field).
The raw table uses the OpenCSVSerde, so the files are published as delivered.

Because downstream dim_product is an SCD2 built from this snapshot, a truncated catalog
would close thousands of product versions.  The shrink guard compares today's SKU count
with the previous raw partition and stops the load when it drops by more than
``max_shrink_pct`` (feeds.yaml) unless ``--param allow_shrink=true``.

Other upstream habits:
* a SKU occasionally appears twice (two PIM workflows touching the same item) - counted;
  conflicting duplicates (different content) make the run PARTIAL;
* discontinue dates in the future are planned delistings and valid;
* unit_cost above list_price happens for loss leaders but more than 50% above is a keying
  error in the PIM and is rejected.
"""
import collections
import datetime
import json
import logging

from store_analytics.common.constants import CATEGORIES, DEPARTMENTS, UOMS
from store_analytics.common.exceptions import DataQualityError
from store_analytics.common.table_registry import Tables
from store_analytics.ingestion.base_ingest import (
    BaseFileIngestJob,
    invalid_date,
    invalid_flag,
    invalid_int,
    invalid_number,
    invalid_pattern,
    not_in,
)

LOG = logging.getLogger(__name__)

SKU_REGEX = r"SKU\d{7}"
UPC_REGEX = r"\d{12}"
SUPPLIER_REGEX = r"SUP\d{5}"
SUBCATEGORY_REGEX = r"S\d{6}"
MAX_COST_TO_PRICE_RATIO = 1.5
DEFAULT_MAX_SHRINK_PCT = 10.0


def upc_check_digit_valid(upc):
    """GS1 mod-10 check digit of a 12-digit UPC-A (pure python, used for sampling)."""
    text = str(upc or "")
    if len(text) != 12 or not text.isdigit():
        return False
    digits = [int(c) for c in text]
    total = 3 * sum(digits[0:11:2]) + sum(digits[1:11:2])
    return (10 - total % 10) % 10 == digits[11]


def parse_attributes(text):
    """``attributes_json`` -> dict of strings; ``None`` for blank, ``ValueError`` when invalid."""
    if text is None or not str(text).strip():
        return None
    value = json.loads(text)
    if not isinstance(value, dict):
        raise ValueError("attributes_json must be a JSON object")
    return dict((str(k), None if v is None else str(v)) for k, v in value.items())


def category_department_pairs():
    """``[(category_cd, dept_cd), ...]`` from the merchandise hierarchy constants."""
    return [(category, info[0]) for category, info in sorted(CATEGORIES.items())]


class ProductCatalogIngestJob(BaseFileIngestJob):
    """Ingest the PIM product catalog snapshot into synth_raw.product_catalog_raw."""

    job_name = "ingest_product_catalog"
    pipeline = "reference_data"
    feed_name = "product_catalog"
    input_tables = (Tables.RAW_PRODUCT_CATALOG,)
    output_tables = (Tables.RAW_PRODUCT_CATALOG,)
    input_sources = ("hdfs:/data/synthmart/landing/product_catalog",)
    output_paths = ("hdfs:/data/synthmart/raw/product_catalog",
                    "hdfs:/data/synthmart/archive/product_catalog",
                    "hdfs:/data/synthmart/reject/product_catalog")
    spark_profile = "small"

    def _hierarchy_mismatch(self):
        from pyspark.sql import functions as F
        mapping = F.create_map(*[F.lit(x) for pair in category_department_pairs() for x in pair])
        expected_dept = mapping.getItem(F.col("category_cd"))
        return expected_dept.isNotNull() & (expected_dept != F.col("dept_cd"))

    def feed_rules(self, frame, batch):
        from pyspark.sql import functions as F
        from pyspark.sql.types import MapType, StringType
        cost = F.col("unit_cost").cast("double")
        price = F.col("list_price").cast("double")
        attrs = F.from_json(F.col("attributes_json"), MapType(StringType(), StringType()))
        attrs_bad = F.col("attributes_json").isNotNull() & (F.trim(F.col("attributes_json")) != "") & attrs.isNull()
        discontinue_before_launch = F.to_date("discontinue_date") < F.to_date("launch_date")
        return [
            ("INVALID_SKU_ID", invalid_pattern("sku_id", SKU_REGEX)),
            ("INVALID_UPC", invalid_pattern("upc", UPC_REGEX, optional=True)),
            ("INVALID_DEPT", not_in("dept_cd", sorted(DEPARTMENTS))),
            ("INVALID_CATEGORY", not_in("category_cd", sorted(CATEGORIES))),
            ("HIERARCHY_MISMATCH", self._hierarchy_mismatch()),
            ("INVALID_SUBCATEGORY", invalid_pattern("subcategory_cd", SUBCATEGORY_REGEX, optional=True)
             | (F.substring(F.col("subcategory_cd"), 2, 4) != F.substring(F.col("category_cd"), 2, 4))),
            ("INVALID_SUPPLIER", invalid_pattern("supplier_id", SUPPLIER_REGEX, optional=True)),
            ("INVALID_UNIT_COST", invalid_number("unit_cost", allow_negative=False) | (cost == 0)),
            ("INVALID_LIST_PRICE", invalid_number("list_price", allow_negative=False) | (price == 0)),
            ("COST_ABOVE_PRICE", cost > price * MAX_COST_TO_PRICE_RATIO),
            ("INVALID_UOM", not_in("uom", UOMS, optional=True)),
            ("INVALID_PACK_SIZE", invalid_int("pack_size", optional=True, allow_negative=False)
             | (F.col("pack_size").cast("int") == 0)),
            ("INVALID_LAUNCH_DATE", invalid_date("launch_date", optional=True)),
            ("INVALID_DISCONTINUE_DATE", invalid_date("discontinue_date", optional=True)),
            ("DISCONTINUE_BEFORE_LAUNCH", F.coalesce(discontinue_before_launch, F.lit(False))),
            ("INVALID_PRIVATE_LABEL_FLAG", invalid_flag("private_label_flag")),
            ("INVALID_ATTRIBUTES_JSON", attrs_bad),
        ]

    def previous_sku_count(self):
        """Distinct SKUs of the latest earlier raw partition (``None`` when unavailable)."""
        from pyspark.sql import functions as F
        lookback = int(self.param("shrink_lookback_days", 7, cast=int))
        start = (self.ingest_date - datetime.timedelta(days=lookback)).strftime("%Y-%m-%d")
        end = (self.ingest_date - datetime.timedelta(days=1)).strftime("%Y-%m-%d")
        try:
            previous = self.read_table(Tables.RAW_PRODUCT_CATALOG, self.partition_range_filter("ingest_dt", start, end),
                                       columns=["sku_id", "ingest_dt"])
            latest = previous.agg(F.max("ingest_dt")).collect()[0][0]
            if latest is None:
                return None, None
            count = previous.where(F.col("ingest_dt") == latest).select("sku_id").distinct().count()
            return latest, count
        except Exception as exc:  # pylint: disable=broad-except
            self.logger.warning("Shrink guard skipped, previous catalog unreadable: %s", exc)
            return None, None

    def post_read_checks(self, valid, stats, batch):
        from pyspark.sql import functions as F
        dup = valid.groupBy("sku_id").agg(F.count(F.lit(1)).alias("n"),
                                          F.countDistinct(F.concat_ws("|", "product_name", "unit_cost", "list_price",
                                                                      "category_cd", "discontinue_date"))
                                          .alias("variants"))
        dup_summary = dup.where(F.col("n") > 1).agg(
            F.count(F.lit(1)).alias("dups"),
            F.sum(F.when(F.col("variants") > 1, 1).otherwise(0)).alias("conflicts")).collect()[0]
        skus = valid.select("sku_id").distinct().count()
        today = self.ingest_date.strftime("%Y-%m-%d")
        summary = valid.agg(
            F.sum(F.when(F.to_date("discontinue_date") > F.lit(today).cast("date"), 1).otherwise(0)).alias("future"),
            F.sum(F.when(F.to_date("discontinue_date") <= F.lit(today).cast("date"), 1).otherwise(0)).alias("gone"),
            F.sum(F.when(F.col("private_label_flag") == "Y", 1).otherwise(0)).alias("private_label"),
            F.sum(F.when(F.col("unit_cost").cast("double") > F.col("list_price").cast("double"), 1)
                  .otherwise(0)).alias("loss_leaders"),
        ).collect()[0]
        metrics = collections.OrderedDict([
            ("distinct_skus", skus),
            ("duplicate_skus", int(dup_summary["dups"] or 0)),
            ("conflicting_duplicate_skus", int(dup_summary["conflicts"] or 0)),
            ("future_discontinue_skus", int(summary["future"] or 0)),
            ("discontinued_skus", int(summary["gone"] or 0)),
            ("private_label_skus", int(summary["private_label"] or 0)),
            ("cost_above_price_skus", int(summary["loss_leaders"] or 0)),
        ])
        if metrics["conflicting_duplicate_skus"]:
            self.warn_partial(stats, "%d SKU(s) delivered twice with different content"
                              % metrics["conflicting_duplicate_skus"])
        latest, previous = self.previous_sku_count()
        if previous:
            shrink = 100.0 * (previous - skus) / previous
            metrics["previous_catalog_dt"] = latest
            metrics["previous_distinct_skus"] = previous
            metrics["catalog_shrink_pct"] = round(max(shrink, 0.0), 4)
            limit = float(self.feed_spec.get("max_shrink_pct") or DEFAULT_MAX_SHRINK_PCT)
            if shrink > limit and not self.param("allow_shrink", False, cast=bool):
                raise DataQualityError("catalog shrank from %d to %d SKUs (%.1f%% > %.1f%%) since %s; "
                                       "confirm with merchandising and re-run with allow_shrink=true"
                                       % (previous, skus, shrink, limit, latest),
                                       rule_id="CATALOG_SHRINK", details={"previous": previous, "current": skus})
        return metrics
