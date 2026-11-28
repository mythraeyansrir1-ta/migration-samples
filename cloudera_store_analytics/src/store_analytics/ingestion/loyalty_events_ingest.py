"""
SynthRewards loyalty ledger events (``LOYALTY_EVENTS_yyyymmdd.avro``) -> synth_raw.loyalty_events_raw.

Since RDE-1188 (2021) the loyalty platform publishes Avro container files written with the
schema deployed at ``/apps/synthmart/schemas/loyalty_event.avsc`` - the same file the raw
table points to through ``avro.schema.url``.  Two things therefore matter here:

* **reader**: CDH 6.3 ships Spark 2.4 without the built-in ``avro`` source on our parcel
  build, so the job uses the Databricks package (``com.databricks.spark.avro``, added with
  ``--packages`` by spark_submit_wrapper.sh) and falls back to ``avro`` where available;
* **schema evolution**: the platform team has twice added fields without notice.  The
  deployed ``.avsc`` is compared with what the raw table expects; added nullable fields are
  a warning (Hive simply does not see them), removed or retyped fields stop the load because
  the table would return NULLs for the whole partition.

Dev and the hdfs_download sample receive JSON-encoded records (``.json``).  Those are read
as JSON lines and re-written as Avro so the raw partition has the table's storage format.

Sign conventions of ``points`` (from the platform's ledger spec): EARN > 0, REDEEM < 0,
EXPIRE <= 0, ADJUST any non-zero value, TIER_CHANGE = 0 with tier_before != tier_after.
"""
import collections
import json
import logging

from store_analytics.common.constants import CHANNELS, LOYALTY_EVENT_TYPES, LOYALTY_TIERS
from store_analytics.common.exceptions import SchemaMismatchError
from store_analytics.common.table_registry import Tables
from store_analytics.ingestion.base_ingest import (
    BaseFileIngestJob,
    invalid_iso_timestamp,
    invalid_pattern,
    is_blank,
    not_in,
)

LOG = logging.getLogger(__name__)

EVENT_ID_REGEX = r"[0-9a-f]{32}"
LOYALTY_REGEX = r"L\d{9}"
#: POS transaction id, or the web order id for points earned online
TXN_ID_REGEX = r"TS\d{4}\d{8}\d{5}|W\d{10}"
STORE_ID_REGEX = r"S\d{4}"
DEFAULT_AVRO_FORMATS = ("com.databricks.spark.avro", "avro")

#: Avro primitive -> Hive type of the raw table column (logical types are not used by the platform)
AVRO_TO_HIVE = {"string": "string", "enum": "string", "long": "bigint", "int": "int", "double": "double",
                "float": "float", "boolean": "boolean", "bytes": "binary"}


def avro_field_types(avsc):
    """``OrderedDict{field: hive_type}`` from a parsed ``.avsc`` record schema.

    Unions with ``null`` are unwrapped (``["null", "string"]`` -> ``string``); nested records
    and arrays are reported as ``complex``.
    """
    if not isinstance(avsc, dict) or avsc.get("type") != "record":
        raise SchemaMismatchError("Avro schema is not a record schema")
    fields = collections.OrderedDict()
    for field in avsc.get("fields", []):
        avro_type = field.get("type")
        if isinstance(avro_type, list):
            non_null = [t for t in avro_type if t != "null"]
            avro_type = non_null[0] if len(non_null) == 1 else "complex"
        if isinstance(avro_type, dict):
            avro_type = avro_type.get("type")
        fields[field["name"]] = AVRO_TO_HIVE.get(avro_type, "complex")
    return fields


def compare_avro_schema(expected_columns, avsc):
    """Differences between raw table columns ``[(name, hive_type)]`` and an ``.avsc``.

    Returns a list of dicts ``{column_name, change_type (ADDED|REMOVED|TYPE_CHANGED),
    expected_type, observed_type}`` (same shape as schema_registry.compare_schemas).
    """
    observed = avro_field_types(avsc)
    expected = collections.OrderedDict((name.lower(), str(type_).lower()) for name, type_ in expected_columns)
    changes = []
    for name, type_ in expected.items():
        if name not in observed:
            changes.append({"column_name": name, "change_type": "REMOVED", "expected_type": type_,
                            "observed_type": None})
        elif observed[name] != type_:
            changes.append({"column_name": name, "change_type": "TYPE_CHANGED", "expected_type": type_,
                            "observed_type": observed[name]})
    for name, type_ in observed.items():
        if name.lower() not in expected:
            changes.append({"column_name": name, "change_type": "ADDED", "expected_type": None,
                            "observed_type": type_})
    return changes


def points_sign_valid(event_type, points, tier_before=None, tier_after=None):
    """Pure-python version of the ledger sign rules (used by the reconciliation notebook)."""
    if points is None:
        return False
    points = int(points)
    if event_type == "EARN":
        return points > 0
    if event_type == "REDEEM":
        return points < 0
    if event_type == "EXPIRE":
        return points <= 0
    if event_type == "ADJUST":
        return points != 0
    if event_type == "TIER_CHANGE":
        return points == 0 and tier_before != tier_after
    return False


class LoyaltyEventsIngestJob(BaseFileIngestJob):
    """Ingest SynthRewards ledger events (Avro) into synth_raw.loyalty_events_raw."""

    job_name = "ingest_loyalty_events"
    pipeline = "customer_360"
    feed_name = "loyalty_events"
    input_tables = ()
    output_tables = (Tables.RAW_LOYALTY_EVENTS,)
    input_sources = ("hdfs:/data/synthmart/landing/loyalty_events",
                     "hdfs:/apps/synthmart/schemas/loyalty_event.avsc")
    output_paths = ("hdfs:/data/synthmart/raw/loyalty_events",
                    "hdfs:/data/synthmart/archive/loyalty_events",
                    "hdfs:/data/synthmart/reject/loyalty_events")
    spark_profile = "small"

    def avro_formats(self):
        return tuple(self.feed_spec.get("avro_formats") or DEFAULT_AVRO_FORMATS)

    # -- schema evolution ---------------------------------------------------------------------
    def schema_path(self):
        return self.paths.schema_file(self.feed_spec.get("avro_schema_name") or "loyalty_event")

    def check_avro_schema(self):
        """Compare the deployed .avsc with the raw table; returns the list of changes."""
        from store_analytics.common.schema_registry import ddl_columns
        path = self.schema_path()
        if not self.hdfs.exists(path):
            self.logger.warning("Avro schema %s not deployed; schema evolution check skipped", path)
            return None
        try:
            avsc = json.loads(self.hdfs.cat(path))
        except ValueError as exc:
            raise SchemaMismatchError("deployed Avro schema %s is not valid JSON: %s" % (path, exc),
                                      table=self.feed_spec.raw_table)
        expected = [(name, type_) for name, type_ in ddl_columns(self.feed_spec.raw_table)]
        changes = compare_avro_schema(expected, avsc)
        blocking = [c for c in changes if c["change_type"] in ("REMOVED", "TYPE_CHANGED")]
        for change in changes:
            self.logger.warning("loyalty_event.avsc vs %s: %s %s (expected %s, schema %s)", self.feed_spec.raw_table,
                                change["change_type"], change["column_name"], change["expected_type"],
                                change["observed_type"])
        if blocking and not self.param("allow_schema_drift", False, cast=bool):
            raise SchemaMismatchError("loyalty_event.avsc no longer matches %s: %s" % (
                self.feed_spec.raw_table, ", ".join("%s %s" % (c["change_type"], c["column_name"]) for c in blocking)),
                table=self.feed_spec.raw_table, differences=blocking)
        return changes

    def pre_checks(self):
        super(LoyaltyEventsIngestJob, self).pre_checks()
        self.schema_changes = self.check_avro_schema()

    # -- reading / validation ------------------------------------------------------------------
    def _read_avro(self, paths):
        if all(p.endswith(".json") for p in paths):
            self.logger.info("JSON-encoded loyalty events (dev / sample delivery); reading as JSON lines")
            return self._read_json(paths)
        try:
            return self.spark.read.format("com.databricks.spark.avro").load(paths)
        except Exception as exc:  # pylint: disable=broad-except
            self.logger.warning("com.databricks.spark.avro unavailable (%s); trying the built-in avro source",
                                str(exc).splitlines()[0] if str(exc) else type(exc).__name__)
        return self.spark.read.format("avro").load(paths)

    def read_landing(self, hdfs_paths):
        from pyspark.sql import functions as F
        frame = super(LoyaltyEventsIngestJob, self).read_landing(hdfs_paths)
        # Avro files come back with the writer's column order and an Avro enum as string
        expected = self.raw_columns()
        missing = [c for c in expected if c not in frame.columns]
        for column in missing:
            frame = frame.withColumn(column, F.lit(None).cast("string"))
        if "points" in frame.columns:
            frame = frame.withColumn("points", F.col("points").cast("bigint"))
        return frame.select(*(expected + ["_corrupt_record", "_source_file"]))

    def feed_rules(self, frame, batch):
        from pyspark.sql import functions as F
        etype = F.col("event_type")
        points = F.col("points")
        sign_ok = (F.when(etype == "EARN", points > 0)
                   .when(etype == "REDEEM", points < 0)
                   .when(etype == "EXPIRE", points <= 0)
                   .when(etype == "ADJUST", points != 0)
                   .when(etype == "TIER_CHANGE", points == 0)
                   .otherwise(F.lit(True)))
        tier_change_bad = (etype == "TIER_CHANGE") & (
            not_in("tier_after", LOYALTY_TIERS) | (F.coalesce(F.col("tier_before"), F.lit("")) ==
                                                    F.coalesce(F.col("tier_after"), F.lit(""))))
        earn_without_txn = (etype == "EARN") & is_blank("txn_id") & \
            ~F.coalesce(F.col("reason_cd").isin("BONUS", "SIGNUP", "PROMO_BONUS"), F.lit(False))
        return [
            ("INVALID_EVENT_ID", invalid_pattern("event_id", EVENT_ID_REGEX)),
            ("INVALID_LOYALTY_ID", invalid_pattern("loyalty_id", LOYALTY_REGEX)),
            ("INVALID_EVENT_TYPE", not_in("event_type", LOYALTY_EVENT_TYPES)),
            ("INVALID_EVENT_TS", invalid_iso_timestamp("event_ts")),
            ("POINTS_SIGN", ~F.coalesce(sign_ok, F.lit(False))),
            ("INVALID_TIER_CHANGE", tier_change_bad),
            ("INVALID_TIER_BEFORE", not_in("tier_before", LOYALTY_TIERS, optional=True)),
            ("INVALID_TXN_ID", invalid_pattern("txn_id", TXN_ID_REGEX, optional=True)),
            ("INVALID_STORE_ID", invalid_pattern("store_id", STORE_ID_REGEX, optional=True)),
            ("INVALID_CHANNEL", not_in("channel", CHANNELS, optional=True)),
            ("EARN_WITHOUT_TXN", earn_without_txn),
        ]

    def post_read_checks(self, valid, stats, batch):
        from pyspark.sql import functions as F
        rows = valid.groupBy("event_type").agg(F.count(F.lit(1)).alias("n"),
                                               F.sum("points").alias("points")).collect()
        by_type = dict((r["event_type"], (int(r["n"]), int(r["points"] or 0))) for r in rows)
        duplicates = valid.groupBy("event_id").count().where(F.col("count") > 1).count()
        metrics = collections.OrderedDict()
        for event_type in LOYALTY_EVENT_TYPES:
            count, points = by_type.get(event_type, (0, 0))
            metrics["events_%s" % event_type.lower()] = count
            metrics["points_%s" % event_type.lower()] = points
        metrics["net_points"] = sum(points for _, points in by_type.values())
        metrics["duplicate_event_ids"] = duplicates
        metrics["schema_changes"] = len(getattr(self, "schema_changes", None) or [])
        if duplicates:
            self.warn_partial(stats, "%d loyalty event id(s) delivered more than once" % duplicates)
        return metrics

    # -- publishing -----------------------------------------------------------------------------
    def publish(self, landing_paths, valid, raw_dir, stats, batch):
        if any(p.endswith(".json") for p in landing_paths):
            # the raw table is STORED AS AVRO: JSON-encoded deliveries are converted
            stats.publish_mode = "rewrite"
        return super(LoyaltyEventsIngestJob, self).publish(landing_paths, valid, raw_dir, stats, batch)

    def write_rewrite_output(self, out, uri):
        self.write_avro(out, uri)

    def write_avro(self, frame, uri):
        errors = []
        for fmt in self.avro_formats():
            try:
                frame.write.mode("overwrite").format(fmt).save(uri)
                return fmt
            except Exception as exc:  # pylint: disable=broad-except
                errors.append("%s: %s" % (fmt, str(exc).splitlines()[0] if str(exc) else type(exc).__name__))
        from store_analytics.common.exceptions import JobExecutionError
        raise JobExecutionError("cannot write Avro for %s (%s)" % (self.feed_name, "; ".join(errors)),
                                job_name=self.job_name, run_id=self.run_id)
