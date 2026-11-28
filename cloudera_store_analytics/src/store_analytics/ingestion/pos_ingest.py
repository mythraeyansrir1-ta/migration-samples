"""
StoreLine POS ingest: transaction headers (POS_TXN) and lines (POS_LINE).

Every store's back-office server pushes two ``|`` delimited files per business day shortly
after store close (``POS_TXN_S0101_20240115.csv``, ``POS_LINE_S0101_20240115.csv``) plus one
control record per feed covering all stores.  Both feeds are published with ``move``: the
raw partition keeps the files as delivered; the rules below decide what is counted as
rejected and copied to the reject area, and staging (stage_pos_transactions /
stage_pos_line_items) applies the same rules again when it builds the typed tables.

Known upstream behaviour the rules tolerate (see hdfs_download/README.md):

* register re-sends: the same transaction appears twice in a file - counted, not
  rejected, staging de-duplicates on txn_id + record_hash;
* ``NO_SALE`` transactions carry no tender and no lines, ``VOID`` ones carry zero amounts;
* the register rounding defect (RDE-1517) produces line ``ext_price`` values off by a
  dollar - counted as ``line_math_mismatches`` and left for staging to repair;
* trickle-fed stores send yesterday's late transactions in today's file - accepted when
  the business date lies inside the late-arrival window (business.late_arrival_window_days).
"""
import collections
import datetime
import logging

from store_analytics.common.constants import SUPPORTED_CURRENCIES, TENDER_TYPES, TXN_TYPES
from store_analytics.common.table_registry import Tables
from store_analytics.ingestion.base_ingest import (
    BaseFileIngestJob,
    SOURCE_FILE_COLUMN,
    invalid_date,
    invalid_flag,
    invalid_int,
    invalid_number,
    invalid_pattern,
    invalid_timestamp,
    is_blank,
    not_in,
)

LOG = logging.getLogger(__name__)

TXN_ID_REGEX = r"TS\d{4}\d{8}\d{5}"
STORE_ID_REGEX = r"S\d{4}"
REGISTER_REGEX = r"R\d{2}"
CASHIER_REGEX = r"E\d{6}"
LOYALTY_REGEX = r"L\d{9}"
SKU_REGEX = r"SKU\d{7}"
UPC_REGEX = r"\d{12}"
PROMO_REGEX = r"PRM\d{6}"
TAX_CODES = ("STD", "FOOD", "EXEMPT", "RX")
#: transaction types that legitimately carry no tender
NO_TENDER_TYPES = ("NO_SALE", "VOID")
DEFAULT_AMOUNT_TOLERANCE = 0.02
DEFAULT_LATE_WINDOW_DAYS = 7


# ---------------------------------------------------------------------------------------------
# pure helpers (also used by scripts/validate_landing_files.py)
# ---------------------------------------------------------------------------------------------
def header_amounts_consistent(subtotal, discount, tax, total, tolerance=DEFAULT_AMOUNT_TOLERANCE):
    """``total == subtotal - discount + tax`` within ``tolerance`` (all values numeric or str)."""
    try:
        values = [float(v) for v in (subtotal, discount, tax, total)]
    except (TypeError, ValueError):
        return False
    subtotal, discount, tax, total = values
    return abs((subtotal - discount + tax) - total) <= tolerance + 1e-9


def line_amount_consistent(qty, unit_price, ext_price, tolerance=DEFAULT_AMOUNT_TOLERANCE):
    """``ext_price == qty * unit_price`` within ``tolerance``."""
    try:
        return abs(float(qty) * float(unit_price) - float(ext_price)) <= tolerance + 1e-9
    except (TypeError, ValueError):
        return False


def txn_id_parts(txn_id):
    """``TS01012024011500012`` -> ``("S0101", date(2024, 1, 15), 12)`` (``None`` if malformed)."""
    text = str(txn_id or "")
    if len(text) != 19 or not text.startswith("T"):
        return None
    try:
        business = datetime.datetime.strptime(text[6:14], "%Y%m%d").date()
        return text[1:6], business, int(text[14:])
    except ValueError:
        return None


def late_window(ingest_date, window_days):
    """``(earliest, latest)`` business dates accepted in the files of ``ingest_date``."""
    return ingest_date - datetime.timedelta(days=int(window_days)), ingest_date


class _PosIngestMixin(object):
    """Shared POS rules: store from the file name, business date window."""

    def file_store_column(self):
        from pyspark.sql import functions as F
        return F.regexp_extract(F.col(SOURCE_FILE_COLUMN), r"_(S\d{4})_\d{8}\.", 1)

    def late_window_days(self):
        return int(self.feed_spec.get("late_window_days") or
                   self.config.get("business.late_arrival_window_days", DEFAULT_LATE_WINDOW_DAYS))

    def business_date_rules(self):
        from pyspark.sql import functions as F
        earliest, latest = late_window(self.ingest_date, self.late_window_days())
        business = F.to_date(F.col("business_date"), "yyyy-MM-dd")
        outside = (business < F.lit(earliest.strftime("%Y-%m-%d")).cast("date")) | \
                  (business > F.lit(latest.strftime("%Y-%m-%d")).cast("date"))
        return [
            ("INVALID_BUSINESS_DATE", invalid_date("business_date")),
            ("BUSINESS_DATE_OUTSIDE_WINDOW", outside),
        ]

    def store_mismatch_rule(self):
        file_store = self.file_store_column()
        from pyspark.sql import functions as F
        return ("STORE_FILE_MISMATCH", (file_store != "") & (F.col("store_id") != file_store))

    def amount_tolerance(self):
        return float(self.feed_spec.get("amount_tolerance") or DEFAULT_AMOUNT_TOLERANCE)


class PosTransactionsIngestJob(_PosIngestMixin, BaseFileIngestJob):
    """Ingest StoreLine POS transaction headers into synth_raw.pos_transactions_raw."""

    job_name = "ingest_pos_transactions"
    pipeline = "daily_sales"
    feed_name = "pos_transactions"
    input_tables = ()
    output_tables = (Tables.RAW_POS_TRANSACTIONS,)
    input_sources = ("hdfs:/data/synthmart/landing/pos_transactions",
                     "hdfs:/data/synthmart/control/pos_transactions")
    output_paths = ("hdfs:/data/synthmart/raw/pos_transactions",
                    "hdfs:/data/synthmart/archive/pos_transactions",
                    "hdfs:/data/synthmart/reject/pos_transactions")
    spark_profile = "medium"

    def feed_rules(self, frame, batch):
        from pyspark.sql import functions as F
        tolerance = self.amount_tolerance()
        amount_cols = ("subtotal_amt", "discount_amt", "tax_amt", "total_amt")
        amounts = dict((c, F.col(c).cast("double")) for c in amount_cols)
        total_off = F.abs(amounts["subtotal_amt"] - amounts["discount_amt"] + amounts["tax_amt"]
                          - amounts["total_amt"]) > F.lit(tolerance)
        tender_missing = is_blank("tender_type") & ~F.coalesce(F.col("txn_type").isin(list(NO_TENDER_TYPES)),
                                                               F.lit(False))
        rules = [
            ("INVALID_TXN_ID", invalid_pattern("txn_id", TXN_ID_REGEX)),
            ("INVALID_STORE_ID", invalid_pattern("store_id", STORE_ID_REGEX)),
            self.store_mismatch_rule(),
            ("TXN_ID_STORE_MISMATCH", F.substring(F.col("txn_id"), 2, 5) != F.col("store_id")),
            ("INVALID_REGISTER_ID", invalid_pattern("register_id", REGISTER_REGEX, optional=True)),
            ("INVALID_CASHIER_ID", invalid_pattern("cashier_id", CASHIER_REGEX, optional=True)),
            ("INVALID_LOYALTY_ID", invalid_pattern("loyalty_id", LOYALTY_REGEX, optional=True)),
            ("INVALID_TXN_TS", invalid_timestamp("txn_ts")),
        ]
        rules.extend(self.business_date_rules())
        rules.extend([
            ("INVALID_TXN_TYPE", not_in("txn_type", TXN_TYPES)),
            ("INVALID_TENDER_TYPE", not_in("tender_type", TENDER_TYPES, optional=True)),
            ("MISSING_TENDER_TYPE", tender_missing),
            ("INVALID_ITEM_COUNT", invalid_int("item_count", optional=True)),
        ])
        for column in amount_cols:
            rules.append(("INVALID_" + column.upper(), invalid_number(column)))
        rules.extend([
            # returns carry negated amounts, only a sale with a negative discount is wrong
            ("NEGATIVE_DISCOUNT", (amounts["discount_amt"] < 0) & (F.col("txn_type") == "SALE")),
            ("AMOUNT_MISMATCH", total_off),
            ("INVALID_CURRENCY", not_in("currency_cd", SUPPORTED_CURRENCIES)),
            ("INVALID_SOURCE_SYSTEM", F.coalesce(F.col("source_system"), F.lit("POS_STORELINE")) != "POS_STORELINE"),
        ])
        return rules

    def post_read_checks(self, valid, stats, batch):
        from pyspark.sql import functions as F
        by_type = dict((row["txn_type"], int(row["count"]))
                       for row in valid.groupBy("txn_type").count().collect())
        dup = valid.groupBy("txn_id").agg(F.count(F.lit(1)).alias("n"),
                                          F.countDistinct("record_hash").alias("hashes"))
        dup_stats = dup.where(F.col("n") > 1).agg(
            F.count(F.lit(1)).alias("txns"),
            F.sum(F.when(F.col("hashes") > 1, 1).otherwise(0)).alias("conflicting")).collect()[0]
        stores = valid.groupBy("store_id").count().collect()
        late = valid.where(F.col("business_date") != self.ingest_date.strftime("%Y-%m-%d")).count()
        metrics = collections.OrderedDict([
            ("stores_delivered", len(stores)),
            ("void_txns", by_type.get("VOID", 0)),
            ("no_sale_txns", by_type.get("NO_SALE", 0)),
            ("return_txns", by_type.get("RETURN", 0)),
            ("duplicate_txn_ids", int(dup_stats["txns"] or 0)),
            ("late_business_date_txns", late),
        ])
        if dup_stats["conflicting"]:
            self.warn_partial(stats, "%d transaction id(s) re-sent with different content"
                              % int(dup_stats["conflicting"]))
        expected = self.feed_spec.get("expected_store_count")
        if expected and len(stores) < int(expected):
            self.warn_partial(stats, "only %d of %d stores delivered POS headers" % (len(stores), int(expected)))
        return metrics


class PosLineItemsIngestJob(_PosIngestMixin, BaseFileIngestJob):
    """Ingest StoreLine POS transaction lines into synth_raw.pos_line_items_raw."""

    job_name = "ingest_pos_line_items"
    pipeline = "daily_sales"
    feed_name = "pos_line_items"
    input_tables = (Tables.RAW_POS_TRANSACTIONS,)
    output_tables = (Tables.RAW_POS_LINE_ITEMS,)
    input_sources = ("hdfs:/data/synthmart/landing/pos_line_items",
                     "hdfs:/data/synthmart/control/pos_line_items")
    output_paths = ("hdfs:/data/synthmart/raw/pos_line_items",
                    "hdfs:/data/synthmart/archive/pos_line_items",
                    "hdfs:/data/synthmart/reject/pos_line_items")
    spark_profile = "medium"

    def pre_checks(self):
        super(PosLineItemsIngestJob, self).pre_checks()
        if self.param("skip_header_check", False, cast=bool):
            return
        stats_file = self.paths.ingest_stats_file("pos_transactions", self.ingest_date)
        if not self.hdfs.exists(stats_file):
            from store_analytics.common.exceptions import PartitionNotFoundError
            raise PartitionNotFoundError("POS headers for %s have not been ingested (%s missing); lines are "
                                         "loaded after ingest_pos_transactions" % (self.ingest_date, stats_file),
                                         table=Tables.RAW_POS_TRANSACTIONS, partition=str(self.ingest_date))

    def feed_rules(self, frame, batch):
        from pyspark.sql import functions as F
        qty = F.col("qty").cast("double")
        rules = [
            ("INVALID_TXN_ID", invalid_pattern("txn_id", TXN_ID_REGEX)),
            ("INVALID_LINE_NBR", invalid_int("line_nbr", allow_negative=False) | (F.col("line_nbr").cast("int") < 1)),
            ("INVALID_STORE_ID", invalid_pattern("store_id", STORE_ID_REGEX)),
            self.store_mismatch_rule(),
            ("INVALID_SKU_ID", invalid_pattern("sku_id", SKU_REGEX)),
            ("INVALID_UPC", invalid_pattern("upc", UPC_REGEX, optional=True)),
            ("INVALID_QTY", invalid_int("qty") | (qty == 0)),
            ("INVALID_UNIT_PRICE", invalid_number("unit_price", allow_negative=False)),
            ("INVALID_EXT_PRICE", invalid_number("ext_price")),
            ("INVALID_LINE_DISCOUNT", invalid_number("line_discount_amt", optional=True)),
            # return lines give the discount back (negative); a sale line never does
            ("NEGATIVE_LINE_DISCOUNT", (F.col("line_discount_amt").cast("double") < 0) & (qty > 0)),
            ("INVALID_PROMO_ID", invalid_pattern("promo_id", PROMO_REGEX, optional=True)),
            ("INVALID_TAX_CODE", not_in("tax_code", TAX_CODES)),
            ("INVALID_RETURN_FLAG", invalid_flag("return_flag")),
            ("RETURN_FLAG_QTY_SIGN", (F.col("return_flag") == "Y") & (qty > 0)),
        ]
        rules.extend(self.business_date_rules())
        return rules

    def post_read_checks(self, valid, stats, batch):
        from pyspark.sql import functions as F
        tolerance = self.amount_tolerance()
        line_off = F.abs(F.col("qty").cast("double") * F.col("unit_price").cast("double")
                         - F.col("ext_price").cast("double")) > F.lit(tolerance)
        mismatches = valid.where(line_off).count()
        dup_lines = valid.groupBy("txn_id", "line_nbr").count().where(F.col("count") > 1).count()
        if mismatches:
            self.logger.warning("%d line(s) with ext_price != qty * unit_price (left for staging, RDE-1517)",
                                mismatches)
        return collections.OrderedDict([("line_math_mismatches", mismatches), ("duplicate_lines", dup_lines)])

    def headers_for_day(self):
        partition = self.partition_filter("ingest_dt", self.ingest_date.strftime("%Y-%m-%d"))
        return self.read_table(Tables.RAW_POS_TRANSACTIONS, partition,
                               columns=["txn_id", "store_id", "txn_type", "item_count"])

    def post_ingest_checks(self, valid, stats, batch):
        """Orphan lines (no header today) and header item_count vs delivered lines."""
        from pyspark.sql import functions as F
        try:
            headers = self.headers_for_day().dropDuplicates(["txn_id"])
        except Exception as exc:  # pylint: disable=broad-except
            self.warn_partial(stats, "orphan check skipped, headers unreadable: %s" % exc)
            return {}
        line_txns = valid.groupBy("txn_id").agg(
            F.sum(F.abs(F.col("qty").cast("int"))).alias("units"),
            F.count(F.lit(1)).alias("lines"))
        orphans = line_txns.join(headers, "txn_id", "left_anti")
        orphan_lines = orphans.agg(F.coalesce(F.sum("lines"), F.lit(0))).collect()[0][0]
        orphan_txns = orphans.count()
        joined = line_txns.join(headers, "txn_id", "inner")
        count_mismatch = joined.where(F.col("item_count").isNotNull()
                                      & (F.col("item_count").cast("int") != F.col("units"))).count()
        headers_without_lines = headers.where(F.col("txn_type") == "SALE").join(line_txns, "txn_id",
                                                                                 "left_anti").count()
        orphan_pct = round(100.0 * float(orphan_lines or 0) / stats.records_valid, 4) if stats.records_valid else 0.0
        limit = float(self.feed_spec.get("max_orphan_pct") or 2.0)
        if orphan_pct > limit:
            self.warn_partial(stats, "%.2f%% of the lines have no header (limit %.2f%%)" % (orphan_pct, limit))
        return collections.OrderedDict([
            ("orphan_txns", orphan_txns),
            ("orphan_lines", int(orphan_lines or 0)),
            ("orphan_line_pct", orphan_pct),
            ("item_count_mismatch_txns", count_mismatch),
            ("sale_headers_without_lines", headers_without_lines),
        ])
