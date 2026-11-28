"""
SQL driven staging jobs: price history, inventory snapshot and shipments.

These three feeds are staged by HiveQL files under ``sql/staging`` (the same files serve the
beeline DR runbook), run through SqlRunner with their hivevars:

==============================  ======================================  ===========================
job                             SQL file                                hivevars
==============================  ======================================  ===========================
StagePriceHistoryJob            staging/stg_price_history_load.hql      business_dt, ingest_dt
StageInventorySnapshotJob       staging/stg_inventory_snapshot_load.hql snapshot_dt
StageShipmentsJob               staging/stg_shipments_load.hql          business_dt, ingest_dt
==============================  ======================================  ===========================

The last statement of each file returns a profile result set (reject profile for price
history and inventory, carrier performance for shipments).  After the load the jobs read
the loaded partition back through ``read_table`` and validate it:

* price history - no overlapping effective ranges left per sku/store/price type, store
  prices not wildly off the chain-wide price
* inventory snapshot - store completeness against synth_core.dim_store (a store missing the
  WMS cut makes the run PARTIAL, or FAILED with ``fail_on_missing_stores``)
* shipments - late shipment statistics per carrier, over-receipts, received lines without
  a receipt timestamp
"""
import collections
import datetime

from pyspark.sql import Window
from pyspark.sql import functions as F

from store_analytics.common.constants import STATUS_PARTIAL
from store_analytics.common.date_utils import format_date, parse_date
from store_analytics.common.exceptions import DataQualityError
from store_analytics.common.table_registry import Tables
from store_analytics.engineering.staging.stage_base import SqlStageJob

DEFAULT_MAX_MISSING_STORE_PCT = 2.0
DEFAULT_MAX_STORE_PRICE_DEVIATION_PCT = 50.0
DEFAULT_MAX_CARRIER_LATE_RATE = 0.25
SHIPMENT_WINDOW_DAYS = 35


def find_overlapping_ranges(prices_df):
    """Rows whose effective range starts on or before the end of the previous range.

    Ranges are compared per sku_id/store_id/price_type ordered by effective_start_date.
    """
    window = Window.partitionBy("sku_id", "store_id", "price_type").orderBy("effective_start_date",
                                                                           "effective_end_date")
    return (prices_df.withColumn("prev_end_date", F.lag("effective_end_date").over(window))
                     .filter(F.col("prev_end_date").isNotNull()
                             & (F.col("effective_start_date") <= F.col("prev_end_date"))))


def store_price_deviations(prices_df, as_of, max_deviation_pct=DEFAULT_MAX_STORE_PRICE_DEVIATION_PCT):
    """Store specific REGULAR prices deviating more than ``max_deviation_pct`` from the chain price.

    Only ranges active on ``as_of`` are compared.  CAD stores (S0109 ...) carry CAD shelf
    prices, so the deviation threshold is deliberately generous.
    """
    as_of_lit = F.lit(format_date(parse_date(as_of))).cast("date")
    active = prices_df.filter((F.col("price_type") == "REGULAR") & (F.col("effective_start_date") <= as_of_lit)
                              & (F.col("effective_end_date") >= as_of_lit))
    chain = active.filter(F.col("store_id") == "ALL").select("sku_id", F.col("price").alias("chain_price"))
    stores = active.filter(F.col("store_id") != "ALL")
    joined = stores.join(chain, on="sku_id", how="inner")
    deviation = F.abs(F.col("price") - F.col("chain_price")) / F.col("chain_price") * 100
    return joined.withColumn("deviation_pct", F.round(deviation, 2)) \
                 .filter(F.col("deviation_pct") > float(max_deviation_pct))


def store_completeness(snapshot_df, dim_store_df, snapshot_date):
    """``(expected, reporting, missing_ids, unknown_ids)`` of store locations for the snapshot.

    Expected: active stores opened on or before the snapshot date and not closed.
    """
    snap = F.lit(format_date(parse_date(snapshot_date))).cast("date")
    expected = (dim_store_df.filter(F.coalesce(F.col("is_active"), F.lit(True))
                                    & (F.col("open_date") <= snap)
                                    & (F.col("close_date").isNull() | (F.col("close_date") > snap)))
                            .select("store_id").distinct())
    reporting = snapshot_df.filter(F.col("location_type") == "STORE").select("store_id").distinct()
    missing = sorted(r["store_id"] for r in expected.join(reporting, "store_id", "left_anti").collect())
    unknown = sorted(r["store_id"] for r in reporting.join(expected, "store_id", "left_anti").collect())
    return expected.count(), reporting.count(), missing, unknown


class StagePriceHistoryJob(SqlStageJob):
    """Stage one PRICE_CHANGES delivery via sql/staging/stg_price_history_load.hql."""

    job_name = "stage_price_history"
    pipeline = "promo_pricing"
    input_tables = (Tables.RAW_PRICE_HISTORY, Tables.STG_PRICE_HISTORY)
    output_tables = (Tables.STG_PRICE_HISTORY,)
    spark_profile = "small"

    feed = "price_history"
    source_table = Tables.RAW_PRICE_HISTORY
    target_table = Tables.STG_PRICE_HISTORY
    target_partition_col = "ingest_dt"
    sql_file = "staging/stg_price_history_load.hql"

    def sql_params(self):
        return self.default_sql_params({"business_dt": self.run_date_str, "ingest_dt": self.ingest_date()})

    def validate_load(self, metrics):
        loaded = self.persist(self.read_table(Tables.STG_PRICE_HISTORY, {"ingest_dt": self.ingest_date()}))
        result = collections.OrderedDict()
        stats = loaded.agg(
            F.count(F.lit(1)).alias("rows"),
            F.sum(F.when(F.col("is_chain_wide"), 1).otherwise(0)).alias("chain_wide"),
            F.sum(F.when(F.col("effective_start_date") > F.lit(self.run_date_str).cast("date"), 1).otherwise(0))
             .alias("future"),
            F.sum(F.when(F.col("effective_end_date") == F.lit("9999-12-31").cast("date"), 1).otherwise(0))
             .alias("open_ended"),
        ).collect()[0]
        result["partition_rows"] = int(stats["rows"] or 0)
        result["chain_wide_rows"] = int(stats["chain_wide"] or 0)
        result["future_dated_rows"] = int(stats["future"] or 0)
        result["open_ended_rows"] = int(stats["open_ended"] or 0)
        if result["partition_rows"] != metrics.get("loaded_rows", result["partition_rows"]) and not self.dry_run:
            self.logger.warning("Partition has %d rows but the profile reports %s loaded", result["partition_rows"],
                                metrics.get("loaded_rows"))

        overlaps = find_overlapping_ranges(loaded)
        overlap_count = overlaps.count()
        result["overlapping_ranges"] = overlap_count
        if overlap_count:
            sample = [(r["sku_id"], r["store_id"], r["price_type"]) for r in overlaps.limit(5).collect()]
            raise DataQualityError("%d overlapping price range(s) left after the clamp in %s, e.g. %s"
                                   % (overlap_count, self.sql_file, sample),
                                   rule_id="stg_price_history_no_overlap", details={"sample": sample})

        limit = float(self.feed_setting("max_store_price_deviation_pct", DEFAULT_MAX_STORE_PRICE_DEVIATION_PCT))
        deviations = store_price_deviations(loaded, self.run_date, limit).count()
        result["store_price_deviations"] = deviations
        if deviations:
            self.logger.warning("%d store price(s) deviate more than %.0f%% from the chain-wide price",
                                deviations, limit)
        return result


class StageInventorySnapshotJob(SqlStageJob):
    """Stage the nightly WMS snapshot via sql/staging/stg_inventory_snapshot_load.hql."""

    job_name = "stage_inventory_snapshot"
    pipeline = "inventory_replenishment"
    input_tables = (Tables.RAW_INVENTORY_SNAPSHOT, Tables.DIM_STORE, Tables.STG_INVENTORY_SNAPSHOT)
    output_tables = (Tables.STG_INVENTORY_SNAPSHOT,)
    spark_profile = "large"

    feed = "inventory_snapshot"
    source_table = Tables.RAW_INVENTORY_SNAPSHOT
    target_table = Tables.STG_INVENTORY_SNAPSHOT
    source_partition_col = "snapshot_dt"
    target_partition_col = "snapshot_dt"
    sql_file = "staging/stg_inventory_snapshot_load.hql"

    def ingest_date(self):
        """The snapshot date (``--param snapshot_dt=``, default: the run date)."""
        return format_date(parse_date(self.param("snapshot_dt", self.run_date_str)))

    def sql_params(self):
        return self.default_sql_params({"snapshot_dt": self.ingest_date()})

    def interpret_profile(self, profile):
        metrics = self.reject_metrics(profile)
        for row in profile:
            if row.get("reject_reason") == "STALE_SNAPSHOT":
                metrics["stale_snapshot_locations"] = int(row.get("location_cnt") or 0)
                metrics["stale_snapshot_sample"] = row.get("sample_location")
        return metrics

    def validate_load(self, metrics):
        snapshot = self.read_table(Tables.STG_INVENTORY_SNAPSHOT, {"snapshot_dt": self.ingest_date()},
                                   columns=["store_id", "sku_id", "on_hand_qty", "location_type"])
        stores = self.read_table(Tables.DIM_STORE, columns=["store_id", "is_active", "open_date", "close_date"])
        expected, reporting, missing, unknown = store_completeness(snapshot, stores, self.ingest_date())
        result = collections.OrderedDict([
            ("expected_stores", expected),
            ("reporting_stores", reporting),
            ("missing_stores", len(missing)),
            ("missing_store_ids", ",".join(missing[:50])),
            ("unknown_store_ids", ",".join(unknown[:50])),
            ("dc_locations", snapshot.filter(F.col("location_type") == "DC").select("store_id").distinct().count()),
            ("negative_on_hand_rows", snapshot.filter(F.col("on_hand_qty") < 0).count()),
        ])
        missing_pct = round(100.0 * len(missing) / expected, 4) if expected else 0.0
        result["missing_store_pct"] = missing_pct
        limit = float(self.feed_setting("max_missing_store_pct", DEFAULT_MAX_MISSING_STORE_PCT))
        if missing and missing_pct > limit:
            message = ("%d of %d stores missing from the WMS snapshot of %s (%.2f%% > %.2f%%): %s"
                       % (len(missing), expected, self.ingest_date(), missing_pct, limit, ", ".join(missing[:20])))
            if self.config.get_bool("staging.inventory_snapshot.fail_on_missing_stores", False):
                raise DataQualityError(message, rule_id="stg_inventory_store_completeness",
                                       details={"missing": missing})
            self.logger.warning(message)
            result["status"] = STATUS_PARTIAL
            result["partial_reason"] = "stores missing from the snapshot: %s" % ", ".join(missing[:20])
        elif missing:
            self.logger.info("%d store(s) missing from the snapshot (within tolerance): %s", len(missing), missing)
        if unknown:
            self.logger.warning("Snapshot contains store(s) unknown to dim_store: %s", unknown[:20])
        return result


class StageShipmentsJob(SqlStageJob):
    """Stage the rolling TMS shipment extract via sql/staging/stg_shipments_load.hql."""

    job_name = "stage_shipments"
    pipeline = "inventory_replenishment"
    input_tables = (Tables.RAW_SHIPMENTS, Tables.STG_SHIPMENTS)
    output_tables = (Tables.STG_SHIPMENTS,)
    spark_profile = "small"

    feed = "shipments"
    source_table = Tables.RAW_SHIPMENTS
    target_table = Tables.STG_SHIPMENTS
    target_partition_col = "ship_dt"
    sql_file = "staging/stg_shipments_load.hql"

    def sql_params(self):
        return self.default_sql_params({"business_dt": self.run_date_str, "ingest_dt": self.ingest_date()})

    def window_start(self):
        return self.run_date - datetime.timedelta(days=SHIPMENT_WINDOW_DAYS - 1)

    def interpret_profile(self, profile):
        """Carrier performance rows -> late/fill rate metrics per carrier and overall."""
        metrics = collections.OrderedDict([("ingest_dt", self.ingest_date())])
        limit = float(self.feed_setting("max_carrier_late_rate", DEFAULT_MAX_CARRIER_LATE_RATE))
        total_lines, late_weighted, eligible_lines, breaches = 0, 0.0, 0, []
        for row in sorted(profile, key=lambda r: r.get("carrier_cd") or ""):
            carrier = row.get("carrier_cd") or "UNKNOWN"
            lines = int(row.get("line_cnt") or 0)
            cancelled = int(row.get("cancelled_cnt") or 0)
            late_rate = float(row["late_rate"]) if row.get("late_rate") is not None else None
            fill_rate = float(row["fill_rate"]) if row.get("fill_rate") is not None else None
            metrics["lines.%s" % carrier] = lines
            metrics["late_rate.%s" % carrier] = late_rate
            metrics["fill_rate.%s" % carrier] = fill_rate
            total_lines += lines
            if late_rate is not None:
                late_weighted += late_rate * (lines - cancelled)
                eligible_lines += lines - cancelled
                if late_rate > limit:
                    breaches.append(carrier)
        metrics["loaded_rows"] = total_lines
        metrics["late_rate"] = round(late_weighted / eligible_lines, 4) if eligible_lines else 0.0
        metrics["late_rate_breach_carriers"] = ",".join(breaches)
        if breaches:
            self.logger.warning("Late shipment rate above %.0f%% for carrier(s) %s", limit * 100, ", ".join(breaches))
        return metrics

    def validate_load(self, metrics):
        loaded = self.read_table(Tables.STG_SHIPMENTS, {"ingest_dt": self.ingest_date()}).where(
            self.partition_range_filter("ship_dt", self.window_start(), self.run_date))
        stats = loaded.agg(
            F.count(F.lit(1)).alias("rows"),
            F.sum(F.when(F.col("received_qty") > F.col("shipped_qty"), 1).otherwise(0)).alias("over_receipts"),
            F.sum(F.when((F.col("shipment_status") == "RECEIVED") & F.col("received_ts").isNull(), 1).otherwise(0))
             .alias("received_without_ts"),
            F.sum(F.when(F.col("transit_days") < 0, 1).otherwise(0)).alias("negative_transit"),
            F.sum(F.when(F.col("is_late") & (F.col("shipment_status") != "RECEIVED"), 1).otherwise(0))
             .alias("open_late"),
            F.max(F.when(F.col("received_ts").isNull() & (F.col("shipment_status") != "CANCELLED"),
                         F.col("transit_days"))).alias("oldest_open"),
        ).collect()[0]
        result = collections.OrderedDict([
            ("window_rows", int(stats["rows"] or 0)),
            ("over_receipt_lines", int(stats["over_receipts"] or 0)),
            ("received_without_ts", int(stats["received_without_ts"] or 0)),
            ("negative_transit_lines", int(stats["negative_transit"] or 0)),
            ("open_late_lines", int(stats["open_late"] or 0)),
            ("oldest_open_transit_days", int(stats["oldest_open"] or 0)),
        ])
        if result["negative_transit_lines"]:
            raise DataQualityError("%d shipment line(s) received before they were shipped"
                                   % result["negative_transit_lines"], rule_id="stg_shipments_transit_days")
        if result["over_receipt_lines"]:
            self.logger.warning("%d shipment line(s) received more than shipped (DC over-pick)",
                                result["over_receipt_lines"])
        return result


if __name__ == "__main__":  # pragma: no cover
    import sys
    sys.exit(StagePriceHistoryJob.main())
