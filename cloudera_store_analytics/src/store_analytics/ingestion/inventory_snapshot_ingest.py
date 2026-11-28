"""
WMS end-of-day inventory snapshot (``WMS_INV_SNAP_yyyymmdd.txt``) -> synth_raw.inventory_snapshot_raw.

The WMS (a mainframe-era system) writes one fixed-width record of 74 characters per
location and SKU, no header, no delimiter::

    pos  len  field              notes
    1    5    store_id           S0101 / DC01 (DCs are left aligned, blank padded)
    6    10   sku_id             SKU0000101
    16   7    on_hand_qty        right aligned, zero padded; '-000012' for negative book stock
    23   7    on_order_qty
    30   7    in_transit_qty
    37   7    reserved_qty
    44   7    safety_stock_qty
    51   19   snapshot_ts        yyyy-MM-dd HH:mm:ss
    70   5    location_type      STORE / DC (blank padded)

The raw table reads the files with a RegexSerDe (one group per field), so the files are
published as delivered and partitioned by ``snapshot_dt``.  Besides the record checks the
job verifies *store completeness*: every active, non-online store of dim_store must be in
the snapshot - a missing store means the WMS extract for that store failed and inventory
health would report a phantom stock-out for its whole assortment.
"""
import collections
import datetime
import logging

from store_analytics.common.constants import LOCATION_TYPES, ONLINE_DC_STORE_ID
from store_analytics.common.table_registry import Tables
from store_analytics.ingestion.base_ingest import (
    BaseFileIngestJob,
    invalid_int,
    invalid_pattern,
    invalid_timestamp,
    not_in,
)

LOG = logging.getLogger(__name__)

RECORD_LENGTH = 74
#: (field, start position (1-based), length) - keep in step with the RegexSerDe in sql/ddl/raw/040
FIXED_WIDTH_LAYOUT = (
    ("store_id", 1, 5),
    ("sku_id", 6, 10),
    ("on_hand_qty", 16, 7),
    ("on_order_qty", 23, 7),
    ("in_transit_qty", 30, 7),
    ("reserved_qty", 37, 7),
    ("safety_stock_qty", 44, 7),
    ("snapshot_ts", 51, 19),
    ("location_type", 70, 5),
)
QUANTITY_FIELDS = ("on_hand_qty", "on_order_qty", "in_transit_qty", "reserved_qty", "safety_stock_qty")
LOCATION_REGEX = r"S\d{4}|DC\d{2}"
SKU_REGEX = r"SKU\d{7}"
DEFAULT_MAX_MISSING_STORE_PCT = 5.0


def parse_fixed_width_line(line, typed=True):
    """Split one WMS record into a dict (pure python).

    ``typed`` converts the quantity fields to ``int`` and ``snapshot_ts`` to ``datetime``;
    otherwise the stripped strings are returned.  Raises ``ValueError`` for records that do
    not have exactly :data:`RECORD_LENGTH` characters (a trailing ``\\r`` is tolerated).
    """
    text = (line or "").rstrip("\n").rstrip("\r")
    if len(text) != RECORD_LENGTH:
        raise ValueError("WMS record has %d characters, expected %d: %r" % (len(text), RECORD_LENGTH, text[:40]))
    record = collections.OrderedDict()
    for name, start, length in FIXED_WIDTH_LAYOUT:
        record[name] = text[start - 1:start - 1 + length].strip()
    if typed:
        for name in QUANTITY_FIELDS:
            record[name] = int(record[name]) if record[name] else None
        record["snapshot_ts"] = datetime.datetime.strptime(record["snapshot_ts"], "%Y-%m-%d %H:%M:%S")
    return record


def format_fixed_width_record(record):
    """Inverse of :func:`parse_fixed_width_line` (test data and the WMS replay tool)."""
    parts = []
    for name, _, length in FIXED_WIDTH_LAYOUT:
        value = record.get(name)
        if name in QUANTITY_FIELDS:
            number = int(value or 0)
            text = ("-%0*d" % (length - 1, -number)) if number < 0 else "%0*d" % (length, number)
        elif name == "snapshot_ts" and isinstance(value, datetime.datetime):
            text = value.strftime("%Y-%m-%d %H:%M:%S")
        else:
            text = str(value or "")
        if len(text) > length:
            raise ValueError("%s value %r longer than %d characters" % (name, text, length))
        parts.append(text.ljust(length))
    return "".join(parts)


def available_qty(record):
    """on_hand - reserved, floored at zero (same rule as fact_inventory_builder.compute_available)."""
    on_hand = record.get("on_hand_qty") or 0
    reserved = record.get("reserved_qty") or 0
    return max(on_hand - reserved, 0)


class InventorySnapshotIngestJob(BaseFileIngestJob):
    """Ingest the WMS fixed-width inventory snapshot into synth_raw.inventory_snapshot_raw."""

    job_name = "ingest_inventory_snapshot"
    pipeline = "inventory_replenishment"
    feed_name = "inventory_snapshot"
    input_tables = (Tables.DIM_STORE,)
    output_tables = (Tables.RAW_INVENTORY_SNAPSHOT,)
    input_sources = ("hdfs:/data/synthmart/landing/inventory_snapshot",)
    output_paths = ("hdfs:/data/synthmart/raw/inventory_snapshot",
                    "hdfs:/data/synthmart/archive/inventory_snapshot",
                    "hdfs:/data/synthmart/reject/inventory_snapshot")
    spark_profile = "medium"
    fixed_width_layout = FIXED_WIDTH_LAYOUT

    def feed_rules(self, frame, batch):
        from pyspark.sql import functions as F
        snapshot_date = F.to_date(F.col("snapshot_ts"))
        ingest = F.lit(self.ingest_date.strftime("%Y-%m-%d")).cast("date")
        location = F.col("store_id")
        rules = [
            ("INVALID_LOCATION", invalid_pattern("store_id", LOCATION_REGEX)),
            ("INVALID_SKU_ID", invalid_pattern("sku_id", SKU_REGEX)),
            ("INVALID_SNAPSHOT_TS", invalid_timestamp("snapshot_ts")),
            # the WMS closes the day after midnight, a snapshot of the evening before is fine
            ("SNAPSHOT_DATE_MISMATCH", F.coalesce((snapshot_date > ingest) |
                                                  (snapshot_date < F.date_sub(ingest, 1)), F.lit(False))),
            ("INVALID_LOCATION_TYPE", not_in("location_type", LOCATION_TYPES)),
            ("LOCATION_TYPE_MISMATCH", ((F.col("location_type") == "DC") & location.startswith("S")) |
             ((F.col("location_type") == "STORE") & location.startswith("DC"))),
        ]
        for column in QUANTITY_FIELDS:
            negative_ok = column == "on_hand_qty"
            rules.append(("INVALID_" + column.upper(), invalid_int(column, allow_negative=negative_ok)))
        return rules

    def post_read_checks(self, valid, stats, batch):
        from pyspark.sql import functions as F
        on_hand = F.col("on_hand_qty").cast("int")
        summary = valid.agg(
            F.sum(F.when(F.col("location_type") == "DC", 1).otherwise(0)).alias("dc_rows"),
            F.sum(F.when((F.col("location_type") == "STORE") & (on_hand == 0), 1).otherwise(0)).alias("stockouts"),
            F.sum(F.when(on_hand < 0, 1).otherwise(0)).alias("negative"),
            F.sum(F.when((F.col("location_type") == "STORE") &
                         (on_hand < F.col("safety_stock_qty").cast("int")), 1).otherwise(0)).alias("below_safety"),
            F.countDistinct("sku_id").alias("skus"),
            F.sum(F.when(F.col("location_type") == "STORE", on_hand).otherwise(0)).alias("store_units"),
        ).collect()[0]
        duplicates = valid.groupBy("store_id", "sku_id").count().where(F.col("count") > 1).count()
        metrics = collections.OrderedDict([
            ("dc_positions", int(summary["dc_rows"] or 0)),
            ("store_positions", stats.records_valid - int(summary["dc_rows"] or 0)),
            ("stockout_positions", int(summary["stockouts"] or 0)),
            ("negative_on_hand_positions", int(summary["negative"] or 0)),
            ("below_safety_positions", int(summary["below_safety"] or 0)),
            ("distinct_skus", int(summary["skus"] or 0)),
            ("store_units_on_hand", int(summary["store_units"] or 0)),
            ("duplicate_positions", duplicates),
        ])
        if duplicates:
            self.warn_partial(stats, "%d store/SKU position(s) appear more than once" % duplicates)
        return metrics

    def expected_stores(self):
        """Active physical stores of dim_store as of the snapshot date."""
        from pyspark.sql import functions as F
        stores = self.read_table(Tables.DIM_STORE, columns=["store_id", "store_format", "open_date", "close_date",
                                                            "is_active"])
        as_of = F.lit(self.ingest_date.strftime("%Y-%m-%d")).cast("date")
        active = stores.where(F.coalesce(F.col("is_active"), F.lit(True))
                              & (F.col("store_id") != ONLINE_DC_STORE_ID)
                              & (F.col("store_format") != "ONLINE_DC")
                              & (F.col("open_date").isNull() | (F.col("open_date") <= as_of))
                              & (F.col("close_date").isNull() | (F.col("close_date") > as_of)))
        return set(r["store_id"] for r in active.select("store_id").distinct().collect())

    def post_ingest_checks(self, valid, stats, batch):
        try:
            expected = self.expected_stores()
        except Exception as exc:  # pylint: disable=broad-except
            self.warn_partial(stats, "store completeness not checked, dim_store unreadable: %s" % exc)
            return {}
        from pyspark.sql import functions as F
        delivered = set(r["store_id"] for r in valid.where(F.col("location_type") == "STORE")
                        .select("store_id").distinct().collect())
        missing = sorted(expected - delivered)
        unknown = sorted(delivered - expected)
        missing_pct = round(100.0 * len(missing) / len(expected), 4) if expected else 0.0
        if missing:
            self.logger.warning("WMS snapshot misses %d active store(s): %s", len(missing), ", ".join(missing[:20]))
        limit = float(self.feed_spec.get("max_missing_store_pct") or DEFAULT_MAX_MISSING_STORE_PCT)
        if missing_pct > limit:
            self.warn_partial(stats, "%.1f%% of the active stores missing from the WMS snapshot (limit %.1f%%)"
                              % (missing_pct, limit))
        if unknown:
            self.logger.info("Snapshot holds %d store(s) not active in dim_store: %s", len(unknown),
                             ", ".join(unknown[:20]))
        return collections.OrderedDict([
            ("expected_stores", len(expected)),
            ("missing_stores", len(missing)),
            ("missing_store_pct", missing_pct),
            ("unknown_stores", len(unknown)),
        ])
