"""
synth_core.dim_customer - SynthRewards member dimension, SCD type 2 over the CRM CDC feed.

Source: ``synth_stage.stg_customer_cdc`` (one partition per ``ingest_dt``; every record is a
full image of the member with ``cdc_op`` I/U/D and ``cdc_ts`` from the CRM change log).

Rules (CRM interface agreement v3, 2021, plus the fixes listed in the change history)
--------------------------------------------------------------------------------------
* natural key ``customer_ref``; ``loyalty_id`` is a tracked attribute (cards are re-issued),
  the fact builders look members up by ``loyalty_id`` as of the sale timestamp;
* versions are effective at ``cdc_ts``; several changes of one member in a day become a
  chain of versions; records older than the open version are ignored (the CRM replays the
  last 48h after an outage, RDE-1488);
* ``I`` for a known member is processed as an update, ``U`` for an unknown member as an
  insert (the CRM loses the I when a member is created and edited in the same second);
* ``D`` = account closed: a new version with ``is_deleted = true``, PII removed (names,
  hashes, street line) and no contact channels.  The key and the region stay for the
  historical reports.  A later I/U re-activates the member with a new version;
* ``age_band`` is derived from ``birth_year`` as of the run year and refreshed on every
  version each run (type 1), so it never opens versions on New Year's Day;
* ``contact_channels``: EMAIL when an email hash exists, SMS when the member opted in to
  marketing and has a phone hash;
* the table is bucketed by loyalty_id (64 buckets) in the DDL.  Spark 2.4 cannot write Hive
  buckets; we repartition by loyalty_id so files at least cluster the same way, and keep
  ``hive.enforce.bucketing`` set as the original job did.

Change history: 2019-09 initial (jt) · 2020-04 soft deletes instead of physical deletes
(RDE-512) · 2021-03 PII masking on delete (RDE-1290) · 2021-11 late CDC replay handling
(RDE-1488) · 2023-01 loyalty_id conflict metric (RDE-2015).
"""
import collections
import datetime
import logging

from pyspark.sql import Window
from pyspark.sql import functions as F

from store_analytics.common.constants import CDC_OPS, GENDER_CODES, ID_PATTERNS, LOYALTY_TIERS, UNKNOWN_SK
from store_analytics.common.dataframe_utils import split_valid_invalid
from store_analytics.common.date_utils import add_days, format_date
from store_analytics.common.exceptions import DataQualityError, PartitionNotFoundError
from store_analytics.common.job_base import SparkJob
from store_analytics.common.table_registry import Tables
from store_analytics.common.udfs import AGE_BANDS, AGE_UNKNOWN, MAX_PLAUSIBLE_AGE, MIN_MEMBER_AGE
from store_analytics.engineering.core.scd2_utils import (
    Scd2Result,
    apply_scd2,
    assert_scd2_integrity,
    current_versions,
    materialize_for_overwrite,
)
from store_analytics.engineering.core.surrogate_keys import validate_surrogate_keys

LOG = logging.getLogger(__name__)

KEY_COLUMNS = ("customer_ref",)
TRACKED_COLUMNS = ("loyalty_id", "first_name", "last_name", "email_hash", "email_domain", "phone_hash",
                   "birth_year", "gender_cd", "address", "enrollment_date", "loyalty_tier", "marketing_opt_in",
                   "preferred_store_id")
DELETE_FLAG = "is_deleted"
BUCKET_COLUMN = "loyalty_id"
NUM_BUCKETS = 64
PII_COLUMNS = ("first_name", "last_name", "email_hash", "phone_hash")
TIER_RANKS = dict((tier, rank) for rank, tier in enumerate(LOYALTY_TIERS, start=1))
CDC_REJECT_LIMIT_PCT = 1.0


def age_band_expr(birth_year_col="birth_year", as_of_year=None):
    """Spark CASE version of ``common.udfs.age_band`` (no Python UDF on 40M rows)."""
    age = F.lit(int(as_of_year)) - F.col(birth_year_col).cast("int")
    expr = F.when(F.col(birth_year_col).isNull(), F.lit(AGE_UNKNOWN)) \
        .when((age < MIN_MEMBER_AGE) | (age > MAX_PLAUSIBLE_AGE), F.lit(AGE_UNKNOWN))
    for low, high, label in AGE_BANDS:
        expr = expr.when((age >= low) & (age <= high), F.lit(label))
    return expr.otherwise(F.lit("65+"))


def tier_rank_expr(column):
    expr = None
    for tier, rank in sorted(TIER_RANKS.items(), key=lambda item: item[1]):
        expr = F.when(F.col(column) == tier, F.lit(rank)) if expr is None else expr.when(F.col(column) == tier,
                                                                                           F.lit(rank))
    return expr.otherwise(F.lit(0))


def contact_channels_expr():
    """``array('EMAIL'[, 'SMS'])`` from the email/phone hashes and the marketing opt-in."""
    email = F.when(F.col("email_hash").isNotNull(), F.lit("EMAIL"))
    sms = F.when(F.coalesce(F.col("marketing_opt_in"), F.lit(False)) & F.col("phone_hash").isNotNull(), F.lit("SMS"))
    deleted = F.coalesce(F.col(DELETE_FLAG), F.lit(False))
    channels = F.expr("filter(array(_sa_email_channel, _sa_sms_channel), x -> x IS NOT NULL)")
    return deleted, email, sms, channels


def with_contact_channels(df):
    deleted, email, sms, channels = contact_channels_expr()
    return (df.withColumn("_sa_email_channel", email).withColumn("_sa_sms_channel", sms)
            .withColumn("contact_channels", F.when(deleted, F.array().cast("array<string>")).otherwise(channels))
            .drop("_sa_email_channel", "_sa_sms_channel"))


# ---------------------------------------------------------------------------------------
# CDC preparation
# ---------------------------------------------------------------------------------------
def validate_cdc_records(cdc_df, run_year):
    """Split CDC records into ``(valid, rejected)`` with a ``reject_reason`` column.

    Rejected: unknown op, missing key or timestamp, malformed customer_ref/loyalty_id.
    Soft problems are repaired instead: unknown gender -> ``U``, implausible birth year ->
    NULL, malformed preferred store -> NULL, unknown tier -> BASIC (counted separately).
    """
    checks = [
        (F.col("cdc_op").isNull() | ~F.upper(F.col("cdc_op")).isin(*CDC_OPS), "UNKNOWN_CDC_OP"),
        (F.col("customer_ref").isNull() | ~F.col("customer_ref").rlike(ID_PATTERNS["customer_ref"]),
         "BAD_CUSTOMER_REF"),
        (F.col("cdc_ts").isNull(), "MISSING_CDC_TS"),
        (F.col("loyalty_id").isNotNull() & ~F.col("loyalty_id").rlike(ID_PATTERNS["loyalty_id"]), "BAD_LOYALTY_ID"),
    ]
    reason = None
    for condition, label in checks:
        reason = F.when(condition, F.lit(label)) if reason is None else reason.when(condition, F.lit(label))
    flagged = cdc_df.withColumn("reject_reason", reason.otherwise(F.lit(None)))
    valid, rejected = split_valid_invalid(flagged, F.col("reject_reason").isNull())
    min_year = int(run_year) - MAX_PLAUSIBLE_AGE
    max_year = int(run_year) - MIN_MEMBER_AGE
    repaired = (valid.drop("reject_reason")
                .withColumn("cdc_op", F.upper(F.trim(F.col("cdc_op"))))
                .withColumn("gender_cd", F.when(F.upper(F.col("gender_cd")).isin(*GENDER_CODES),
                                                F.upper(F.col("gender_cd"))).otherwise(F.lit("U")))
                .withColumn("birth_year", F.when((F.col("birth_year") >= min_year) & (F.col("birth_year") <= max_year),
                                                 F.col("birth_year")).cast("int"))
                .withColumn("preferred_store_id",
                            F.when(F.col("preferred_store_id").rlike(ID_PATTERNS["store_id"]),
                                   F.upper(F.col("preferred_store_id"))))
                .withColumn("_sa_tier_repaired", ~F.upper(F.col("loyalty_tier")).isin(*LOYALTY_TIERS) |
                            F.col("loyalty_tier").isNull())
                .withColumn("loyalty_tier", F.when(F.upper(F.col("loyalty_tier")).isin(*LOYALTY_TIERS),
                                                   F.upper(F.col("loyalty_tier"))).otherwise(F.lit("BASIC")))
                .withColumn("email_domain", F.lower(F.trim(F.col("email_domain"))))
                .withColumn("marketing_opt_in", F.coalesce(F.col("marketing_opt_in"), F.lit(False))))
    return repaired, rejected


def reconcile_cdc_ops(cdc_df, open_versions_df):
    """Fix I/U semantics against the dimension; adds ``effective_op`` and ``is_deleted``.

    Returns ``(frame, counters_frame)`` where the counters frame has one row per category
    (computed lazily by the caller).
    """
    known = open_versions_df.select(F.col("customer_ref").alias("_sa_known_ref")).distinct()
    joined = cdc_df.join(known, cdc_df["customer_ref"] == F.col("_sa_known_ref"), "left")
    is_known = F.col("_sa_known_ref").isNotNull()
    effective = (F.when(F.col("cdc_op") == "D", F.lit("D"))
                 .when((F.col("cdc_op") == "I") & is_known, F.lit("U"))
                 .when((F.col("cdc_op") == "U") & ~is_known, F.lit("I"))
                 .otherwise(F.col("cdc_op")))
    result = (joined.withColumn("effective_op", effective)
              .withColumn("op_reinterpreted", F.col("effective_op") != F.col("cdc_op"))
              .withColumn(DELETE_FLAG, F.col("effective_op") == "D")
              .drop("_sa_known_ref"))
    return result


def mask_deleted_members(df):
    """Remove PII from delete images (RDE-1290); key, region and postal code stay."""
    deleted = F.coalesce(F.col(DELETE_FLAG), F.lit(False))
    masked = df
    for column in PII_COLUMNS:
        masked = masked.withColumn(column, F.when(deleted, F.lit(None).cast("string")).otherwise(F.col(column)))
    masked = masked.withColumn("marketing_opt_in", F.when(deleted, F.lit(False)).otherwise(F.col("marketing_opt_in")))
    masked = masked.withColumn(
        "address",
        F.when(deleted & F.col("address").isNotNull(),
               F.struct(F.lit(None).cast("string").alias("line1"), F.col("address.city").alias("city"),
                        F.col("address.region_cd").alias("region_cd"), F.col("address.postal_cd").alias("postal_cd"),
                        F.col("address.country_cd").alias("country_cd")))
        .otherwise(F.col("address")))
    return masked


def prepare_incoming_customers(cdc_df, open_versions_df, run_year):
    """CDC records ready for :func:`apply_scd2`; returns ``(incoming, rejected)``."""
    valid, rejected = validate_cdc_records(cdc_df, run_year)
    reconciled = reconcile_cdc_ops(valid, open_versions_df)
    masked = mask_deleted_members(reconciled)
    prepared = with_contact_channels(masked).withColumn("age_band", age_band_expr("birth_year", run_year))
    return prepared, rejected


def refresh_age_bands(dim_df, run_year):
    """Recompute ``age_band`` on every row (type 1, see module docstring)."""
    return dim_df.withColumn("age_band", age_band_expr("birth_year", run_year))


# ---------------------------------------------------------------------------------------
# post-merge checks and metrics
# ---------------------------------------------------------------------------------------
def loyalty_id_conflicts(dim_df):
    """Current, non-deleted members sharing a loyalty_id with another customer_ref."""
    live = current_versions(dim_df, include_deleted=False).where(F.col("customer_sk") != UNKNOWN_SK)
    return (live.where(F.col("loyalty_id").isNotNull())
            .groupBy("loyalty_id").agg(F.countDistinct("customer_ref").alias("refs"),
                                       F.collect_set("customer_ref").alias("customer_refs"))
            .where(F.col("refs") > 1))


def tier_movements(previous_dim_df, new_dim_df):
    """``{"tier_upgrades", "tier_downgrades", "reactivations"}`` between two dimension states."""
    before = current_versions(previous_dim_df).select(
        "customer_ref", F.col("loyalty_tier").alias("old_tier"),
        F.coalesce(F.col(DELETE_FLAG), F.lit(False)).alias("was_deleted"))
    after = current_versions(new_dim_df).select(
        "customer_ref", F.col("loyalty_tier").alias("new_tier"),
        F.coalesce(F.col(DELETE_FLAG), F.lit(False)).alias("now_deleted"))
    joined = before.join(after, "customer_ref")
    row = joined.agg(
        F.sum(F.when(tier_rank_expr("new_tier") > tier_rank_expr("old_tier"), 1).otherwise(0)).alias("up"),
        F.sum(F.when(tier_rank_expr("new_tier") < tier_rank_expr("old_tier"), 1).otherwise(0)).alias("down"),
        F.sum(F.when(F.col("was_deleted") & ~F.col("now_deleted"), 1).otherwise(0)).alias("reactivated"),
    ).collect()[0]
    return {"tier_upgrades": int(row["up"] or 0), "tier_downgrades": int(row["down"] or 0),
            "reactivations": int(row["reactivated"] or 0)}


def cdc_profile(cdc_df):
    """Counts per operation plus the time span of the batch (for the job log and audit)."""
    stats = cdc_df.groupBy(F.upper(F.col("cdc_op")).alias("op")).count().collect()
    span = cdc_df.agg(F.min("cdc_ts").alias("first"), F.max("cdc_ts").alias("last")).collect()[0]
    profile = collections.OrderedDict(("cdc_%s" % (row["op"] or "null").lower(), int(row["count"])) for row in stats)
    profile["cdc_first_ts"] = str(span["first"]) if span["first"] is not None else None
    profile["cdc_last_ts"] = str(span["last"]) if span["last"] is not None else None
    return profile


def bucket_layout(df, num_buckets=NUM_BUCKETS):
    """Cluster rows like the Hive buckets (``loyalty_id``); NULL loyalty ids go together."""
    return df.repartition(int(num_buckets), F.col(BUCKET_COLUMN)).sortWithinPartitions(BUCKET_COLUMN, "customer_ref",
                                                                                       "effective_start_ts")


def merge_customer_cdc(current_df, incoming_df, run_year, load_ts=None):
    """Apply the prepared CDC batch; returns an :class:`Scd2Result` with age bands refreshed."""
    result = apply_scd2(current_df, incoming_df, list(KEY_COLUMNS), list(TRACKED_COLUMNS), "cdc_ts", "customer_sk",
                        delete_flag_col=DELETE_FLAG, load_ts=load_ts)
    dimension = refresh_age_bands(result.dimension_df, run_year)
    return Scd2Result(dimension, result.inserted, result.updated, result.unchanged, result.deleted, result.details)


class DimCustomerScd2Job(SparkJob):
    """Merge the CRM CDC delivery into synth_core.dim_customer (SCD2, soft deletes)."""

    job_name = "build_dim_customer"
    pipeline = "customer_360"
    input_tables = (Tables.STG_CUSTOMER_CDC, Tables.DIM_CUSTOMER)
    output_tables = (Tables.DIM_CUSTOMER,)
    spark_profile = "large"

    def cdc_window(self):
        """Ingest dates read this run: the run date plus ``cdc_lookback_days`` before it.

        Re-reading days that were merged already is harmless (same effective timestamps ->
        equal or late records), which is what makes the CRM replays safe to pick up.
        """
        lookback = self.param("cdc_lookback_days", self.config.get_int("dim_customer.cdc_lookback_days", 0), cast=int)
        start = add_days(self.run_date, -max(int(lookback), 0))
        return format_date(start), self.run_date_str

    def pre_checks(self):
        super(DimCustomerScd2Job, self).pre_checks()
        if self.param("allow_empty_cdc", False, cast=bool):
            return
        try:
            self.assert_partition_has_data(Tables.STG_CUSTOMER_CDC, "ingest_dt", self.run_date_str)
        except PartitionNotFoundError:
            # the CRM sends a file every day, even an empty-change day has heartbeat updates
            self.logger.error("No CDC records for %s; pass --param allow_empty_cdc=true to run anyway",
                              self.run_date_str)
            raise

    def read_cdc(self):
        start, end = self.cdc_window()
        return self.read_table(Tables.STG_CUSTOMER_CDC, self.partition_range_filter("ingest_dt", start, end))

    def _configure_bucketing(self):
        # Spark 2.4 ignores these for Hive tables; they document the intended layout and keep
        # the Hive-side INSERTs of the DR scripts consistent when they share the session conf
        for key, value in (("hive.enforce.bucketing", "true"), ("hive.enforce.sorting", "true")):
            try:
                self.spark.conf.set(key, value)
            except Exception as exc:  # pylint: disable=broad-except
                self.logger.debug("could not set %s: %s", key, exc)

    def execute(self):
        run_year = self.run_date.year
        cdc = self.persist(self.read_cdc())
        profile = cdc_profile(cdc)
        if not cdc.take(1):
            return self.skip("no CDC records in %s..%s" % self.cdc_window(), **profile)

        current = self.persist(self.read_table(Tables.DIM_CUSTOMER))
        open_versions = current_versions(current)
        incoming, rejected = prepare_incoming_customers(cdc, open_versions, run_year)
        incoming = self.persist(incoming)

        total = cdc.count()
        rejected_count = rejected.count()
        reject_pct = round(100.0 * rejected_count / total, 4) if total else 0.0
        limit = self.config.get_float("dim_customer.max_reject_pct", CDC_REJECT_LIMIT_PCT)
        if rejected_count:
            reasons = dict((r["reject_reason"], int(r["count"]))
                           for r in rejected.groupBy("reject_reason").count().collect())
            self.logger.warning("%d CDC record(s) rejected: %s", rejected_count, reasons)
            if reject_pct > limit:
                raise DataQualityError("%.2f%% of the CDC records were rejected (limit %.2f%%)" % (reject_pct, limit),
                                       rule_id="DIM_CUSTOMER_CDC_REJECTS", details=reasons)
        repairs = incoming.agg(
            F.sum(F.when(F.col("op_reinterpreted"), 1).otherwise(0)).alias("reinterpreted"),
            F.sum(F.when(F.col("_sa_tier_repaired"), 1).otherwise(0)).alias("tier_repaired")).collect()[0]

        result = merge_customer_cdc(current, incoming.drop("op_reinterpreted", "_sa_tier_repaired", "effective_op"),
                                    run_year)
        dimension = materialize_for_overwrite(result.dimension_df)
        integrity = assert_scd2_integrity(dimension, list(KEY_COLUMNS), sk_col="customer_sk",
                                          table_name=Tables.DIM_CUSTOMER)
        sk_report = validate_surrogate_keys(dimension, "customer_sk", key_cols=list(KEY_COLUMNS), current_only=True,
                                            table_name=Tables.DIM_CUSTOMER)
        conflicts = loyalty_id_conflicts(dimension)
        conflict_count = conflicts.count()
        if conflict_count:
            sample = [r["loyalty_id"] for r in conflicts.limit(5).collect()]
            self.logger.warning("%d loyalty_id(s) shared by several live members, e.g. %s", conflict_count, sample)
        movements = tier_movements(current, dimension)

        self._configure_bucketing()
        num_buckets = self.config.get_int("dim_customer.num_buckets", NUM_BUCKETS)
        self.write_table(bucket_layout(dimension, num_buckets), Tables.DIM_CUSTOMER, mode="overwrite")

        metrics = collections.OrderedDict([
            ("cdc_records", total),
            ("rejected_records", rejected_count),
            ("reject_pct", reject_pct),
            ("ops_reinterpreted", int(repairs["reinterpreted"] or 0)),
            ("tiers_repaired", int(repairs["tier_repaired"] or 0)),
            ("members", integrity["keys"]),
            ("versions", sk_report["rows"]),
            ("max_customer_sk", sk_report["max_sk"]),
            ("loyalty_id_conflicts", conflict_count),
        ])
        metrics.update(profile)
        metrics.update(result.metrics(prefix="scd2_"))
        metrics.update(movements)
        return metrics


def describe_member_history(dim_df, customer_ref):
    """Version history of one member, oldest first (support tool used from the notebooks)."""
    window = Window.partitionBy("customer_ref").orderBy("effective_start_ts")
    return (dim_df.where(F.col("customer_ref") == customer_ref)
            .withColumn("version_nbr", F.row_number().over(window))
            .select("version_nbr", "customer_sk", "loyalty_id", "loyalty_tier", "marketing_opt_in", DELETE_FLAG,
                    "effective_start_ts", "effective_end_ts", "is_current")
            .orderBy("effective_start_ts"))


def as_of_member_count(dim_df, as_of):
    """Live (non-deleted) members at ``as_of`` - used by the loyalty penetration KPI checks."""
    instant = F.lit(as_of.strftime("%Y-%m-%d %H:%M:%S") if isinstance(as_of, datetime.datetime)
                    else "%s 23:59:59" % format_date(as_of)).cast("timestamp")
    return (dim_df.where((F.col("effective_start_ts") <= instant) & (F.col("effective_end_ts") >= instant))
            .where(~F.coalesce(F.col(DELETE_FLAG), F.lit(False))).where(F.col("customer_sk") != UNKNOWN_SK).count())


if __name__ == "__main__":
    import sys
    sys.exit(DimCustomerScd2Job.main())
