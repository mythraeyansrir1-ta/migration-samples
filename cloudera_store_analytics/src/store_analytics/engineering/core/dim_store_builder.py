"""
synth_core.dim_store - store dimension (SCD type 1) built from the ERP store master.

Source: ``synth_stage.stg_store`` (``StoreMasterJdbcExtractJob``, full extract of
``dbo.store_master`` every night).  The dimension is rebuilt in full each run:

* ``store_sk`` is stable - known stores keep their key, new stores are numbered after the
  current maximum (facts reference the key, it must never change);
* attributes are overwritten in place (type 1); ``load_ts`` only moves when the attribute
  hash (``scd_hash``) changes, so "what changed last night" is a simple filter;
* stores that disappear from the extract (ERP purges closed stores after 2 years) stay in
  the dimension with ``is_active = false`` - the facts still point to them;
* ``is_active`` = opened on/before the run date and not closed;
* ``is_comparable`` (BR-10) = open, and traded ``business.comparable_store_min_periods``
  complete fiscal periods.  The rule is the same as
  ``common.business_rules.is_comparable_store`` but evaluated with a join against the
  fiscal period calendar, because the Python UDF version took 9 minutes on the 2020 YARN
  queue for 1,200 rows (Python worker start-up per partition).  Keep both in step;
  test_dim_store_builder compares them.
* an unknown member (``store_sk = -1``) is kept for facts with a missing store id.
"""
import collections
import logging

from pyspark.sql import functions as F

from store_analytics.common.constants import (
    ID_PATTERNS,
    REGIONS,
    STORE_FORMATS,
    SUPPORTED_CURRENCIES,
    UNKNOWN_SK,
)
from store_analytics.common.dataframe_utils import deduplicate, split_valid_invalid
from store_analytics.common.date_utils import fiscal_period_bounds, fiscal_year_of, format_date, parse_date
from store_analytics.common.exceptions import DataQualityError
from store_analytics.common.job_base import SparkJob
from store_analytics.common.table_registry import Tables
from store_analytics.engineering.core.scd2_utils import compute_scd_hash, materialize_for_overwrite
from store_analytics.engineering.core.surrogate_keys import (
    ensure_unknown_member,
    stable_surrogate_keys,
    validate_surrogate_keys,
)

LOG = logging.getLogger(__name__)

DIM_STORE_COLUMNS = (
    "store_sk", "store_id", "store_name", "store_format", "region_cd", "region_name", "district_cd", "address",
    "geo", "open_date", "close_date", "sq_footage", "timezone", "currency_cd", "is_active", "is_comparable",
    "scd_hash", "load_ts",
)
SCD1_HASH_COLUMNS = ("store_name", "store_format", "region_cd", "district_cd", "address", "geo", "open_date",
                     "close_date", "sq_footage", "timezone", "currency_cd")
UNKNOWN_STORE_DEFAULTS = {"store_id": "UNKNOWN", "store_name": "Unknown store", "region_cd": "UNK",
                          "region_name": "Unknown"}
DEFAULT_MIN_PERIODS = 13
# Canadian stores sell in CAD; anything else in R04 is a data entry error (RDE-1167)
CANADA_COUNTRY = "CA"


def region_name_expr(column="region_cd"):
    """CASE expression mapping region codes to names (constants.REGIONS)."""
    expr = None
    for code, name in sorted(REGIONS.items()):
        clause = F.when(F.col(column) == code, F.lit(name))
        expr = clause if expr is None else expr.when(F.col(column) == code, F.lit(name))
    return expr.otherwise(F.lit("Unknown"))


def fiscal_period_calendar(spark, first_year, last_year):
    """Small frame of fiscal periods (period_start, period_end) for the comparable-store rule."""
    rows = []
    for year in range(int(first_year), int(last_year) + 1):
        for period in range(1, 13):
            start, end = fiscal_period_bounds(year, period)
            rows.append((year, period, start, end))
    return spark.createDataFrame(rows, "fiscal_year INT, fiscal_period INT, period_start DATE, period_end DATE")


def comparable_flags(stores_df, periods_df, as_of_date, min_periods=DEFAULT_MIN_PERIODS):
    """``store_id, complete_periods, is_comparable`` for every row of ``stores_df``.

    Counting starts with the period in which the store opened only when it opened on the
    first day of that period, otherwise with the following period; only periods ending on
    or before ``as_of_date`` count.  Closed stores (close_date on/before as_of) are never
    comparable.
    """
    as_of = F.lit(format_date(as_of_date)).cast("date")
    periods = F.broadcast(periods_df)
    opening = (stores_df.select("store_id", "open_date", "close_date").alias("s")
               .join(periods.alias("p"),
                     (F.col("s.open_date") >= F.col("p.period_start")) & (F.col("s.open_date") <= F.col("p.period_end")),
                     "left")
               .select(F.col("s.store_id").alias("store_id"), F.col("s.open_date").alias("open_date"),
                       F.col("s.close_date").alias("close_date"),
                       F.when(F.col("s.open_date") == F.col("p.period_start"), F.col("p.period_start"))
                       .otherwise(F.date_add(F.col("p.period_end"), 1)).alias("count_from")))
    counted = (opening.alias("o")
               .join(periods.alias("c"),
                     (F.col("c.period_start") >= F.col("o.count_from")) & (F.col("c.period_end") <= as_of),
                     "left")
               .groupBy(F.col("o.store_id").alias("store_id"), F.col("o.open_date").alias("open_date"),
                        F.col("o.close_date").alias("close_date"))
               .agg(F.count(F.col("c.period_start")).alias("complete_periods")))
    is_open = F.col("open_date").isNotNull() & (F.col("open_date") <= as_of) & \
        (F.col("close_date").isNull() | (F.col("close_date") > as_of))
    comparable = is_open & (F.col("complete_periods") >= F.lit(int(min_periods)))
    if int(min_periods) <= 0:
        comparable = is_open
    return counted.select("store_id", F.col("complete_periods").cast("int"), comparable.alias("is_comparable"))


def validate_store_rows(stg_df):
    """Split the extract into valid rows and rejects (with a ``reject_reason`` column)."""
    reasons = [
        (~F.col("store_id").rlike(ID_PATTERNS["store_id"]) | F.col("store_id").isNull(), "BAD_STORE_ID"),
        (~F.col("region_cd").isin(*sorted(REGIONS)) | F.col("region_cd").isNull(), "UNKNOWN_REGION"),
        (~F.col("store_format").isin(*STORE_FORMATS) | F.col("store_format").isNull(), "UNKNOWN_FORMAT"),
        (~F.col("currency_cd").isin(*SUPPORTED_CURRENCIES) | F.col("currency_cd").isNull(), "UNSUPPORTED_CURRENCY"),
        (F.col("close_date").isNotNull() & F.col("open_date").isNotNull() & (F.col("close_date") < F.col("open_date")),
         "CLOSE_BEFORE_OPEN"),
    ]
    reason_expr = None
    for condition, label in reasons:
        reason_expr = F.when(condition, F.lit(label)) if reason_expr is None else reason_expr.when(condition,
                                                                                                    F.lit(label))
    flagged = stg_df.withColumn("reject_reason", reason_expr.otherwise(F.lit(None)))
    valid, rejected = split_valid_invalid(flagged, F.col("reject_reason").isNull())
    return valid.drop("reject_reason"), rejected


def prepare_store_rows(stg_store_df):
    """Latest extract row per store, trimmed and upper-cased codes, geo struct."""
    latest = deduplicate(stg_store_df, ["store_id"], ["extract_ts", "load_ts"], keep="last")
    return latest.select(
        F.upper(F.trim(F.col("store_id"))).alias("store_id"),
        F.trim(F.col("store_name")).alias("store_name"),
        F.upper(F.trim(F.col("store_format"))).alias("store_format"),
        F.upper(F.trim(F.col("region_cd"))).alias("region_cd"),
        F.upper(F.trim(F.col("district_cd"))).alias("district_cd"),
        F.col("address"),
        F.when(F.col("latitude").isNull() & F.col("longitude").isNull(), F.lit(None))
         .otherwise(F.struct(F.col("latitude").cast("double").alias("latitude"),
                             F.col("longitude").cast("double").alias("longitude"))).alias("geo"),
        F.col("open_date"),
        F.col("close_date"),
        F.col("sq_footage").cast("int").alias("sq_footage"),
        F.col("timezone"),
        F.upper(F.trim(F.col("currency_cd"))).alias("currency_cd"),
    )


def build_dim_store(stg_store_df, existing_dim_df, as_of_date, min_periods=DEFAULT_MIN_PERIODS, load_ts=None,
                    rejected_out=None):
    """New full dim_store frame (DDL column order) from the extract and the current dimension.

    ``existing_dim_df`` may be ``None`` (first load).  ``rejected_out``, when a list, receives
    the DataFrame of rejected extract rows.
    """
    as_of = parse_date(as_of_date)
    spark = getattr(stg_store_df, "sparkSession", None) or stg_store_df.sql_ctx.sparkSession
    prepared = prepare_store_rows(stg_store_df)
    valid, rejected = validate_store_rows(prepared)
    if isinstance(rejected_out, list):
        rejected_out.append(rejected)
    hashed = compute_scd_hash(valid, list(SCD1_HASH_COLUMNS), out_col="scd_hash")

    existing = None
    if existing_dim_df is not None:
        existing = existing_dim_df.where(F.col("store_sk") != UNKNOWN_SK)
        # stores rejected tonight keep yesterday's row instead of disappearing
        kept_ids = hashed.select("store_id")
        carried = existing.join(kept_ids, "store_id", "left_anti")
    else:
        carried = None

    keyed, _ = stable_surrogate_keys(hashed, existing, ["store_id"], "store_sk")
    if existing is not None:
        previous = existing.select("store_id", F.col("scd_hash").alias("_prev_hash"),
                                   F.col("load_ts").alias("_prev_load_ts"))
        keyed = keyed.join(previous, "store_id", "left")
    else:
        keyed = keyed.withColumn("_prev_hash", F.lit(None).cast("string")) \
            .withColumn("_prev_load_ts", F.lit(None).cast("timestamp"))
    new_load_ts = F.current_timestamp() if load_ts is None else F.lit(str(load_ts)).cast("timestamp")
    keyed = keyed.withColumn("load_ts", F.when(F.col("scd_hash") == F.col("_prev_hash"), F.col("_prev_load_ts"))
                             .otherwise(new_load_ts)).drop("_prev_hash", "_prev_load_ts")

    rows = keyed.withColumn("region_name", region_name_expr())
    if carried is not None:
        retired = carried.select(*[c for c in DIM_STORE_COLUMNS if c not in ("is_active", "is_comparable")])
        rows = rows.select(*retired.columns).unionByName(retired.withColumn(
            "close_date", F.coalesce(F.col("close_date"), F.lit(format_date(as_of)).cast("date"))))

    oldest = rows.agg(F.min("open_date").alias("oldest")).collect()[0]["oldest"]
    first_year = fiscal_year_of(oldest) if oldest is not None else fiscal_year_of(as_of)
    periods = fiscal_period_calendar(spark, first_year, fiscal_year_of(as_of) + 1)
    flags = comparable_flags(rows, periods, as_of, min_periods)
    as_of_lit = F.lit(format_date(as_of)).cast("date")
    result = (rows.join(flags.select("store_id", "is_comparable"), "store_id", "left")
              .withColumn("is_active", F.col("open_date").isNotNull() & (F.col("open_date") <= as_of_lit) &
                          (F.col("close_date").isNull() | (F.col("close_date") > as_of_lit)))
              .withColumn("is_comparable", F.coalesce(F.col("is_comparable"), F.lit(False))))
    result = result.select(*DIM_STORE_COLUMNS)
    return ensure_unknown_member(result, "store_sk", UNKNOWN_STORE_DEFAULTS)


def classify_store_changes(new_dim_df, existing_dim_df):
    """``{"new", "changed", "unchanged", "retired"}`` store counts between two versions."""
    new_rows = new_dim_df.where(F.col("store_sk") != UNKNOWN_SK).select("store_id", "scd_hash", "is_active")
    if existing_dim_df is None:
        return {"new": new_rows.count(), "changed": 0, "unchanged": 0, "retired": 0}
    old_rows = existing_dim_df.where(F.col("store_sk") != UNKNOWN_SK).select(
        "store_id", F.col("scd_hash").alias("old_hash"), F.col("is_active").alias("was_active"))
    joined = new_rows.join(old_rows, "store_id", "full_outer")
    retired = F.coalesce(F.col("was_active"), F.lit(False)) & ~F.coalesce(F.col("is_active"), F.lit(False))
    row = joined.agg(
        F.sum(F.when(F.col("old_hash").isNull() & F.col("scd_hash").isNotNull(), 1).otherwise(0)).alias("new"),
        F.sum(F.when(F.col("old_hash").isNotNull() & (F.col("old_hash") != F.col("scd_hash")), 1).otherwise(0))
         .alias("changed"),
        F.sum(F.when((F.col("old_hash") == F.col("scd_hash")) & ~retired, 1).otherwise(0)).alias("unchanged"),
        F.sum(F.when(retired, 1).otherwise(0)).alias("retired"),
    ).collect()[0]
    return dict((k, int(row[k] or 0)) for k in ("new", "changed", "unchanged", "retired"))


def currency_mismatches(dim_df):
    """Stores whose currency does not match their country (CA must be CAD, others USD)."""
    country = F.col("address.country_cd")
    wrong = ((country == CANADA_COUNTRY) & (F.col("currency_cd") != "CAD")) | \
            ((country != CANADA_COUNTRY) & (F.col("currency_cd") == "CAD"))
    return dim_df.where((F.col("store_sk") != UNKNOWN_SK) & wrong).select("store_id", "currency_cd", country)


class DimStoreBuildJob(SparkJob):
    """Rebuild synth_core.dim_store from the ERP store master extract."""

    job_name = "build_dim_store"
    pipeline = "reference_data"
    input_tables = (Tables.STG_STORE, Tables.DIM_STORE)
    output_tables = (Tables.DIM_STORE,)
    spark_profile = "small"

    def pre_checks(self):
        super(DimStoreBuildJob, self).pre_checks()
        if not self.read_table(Tables.STG_STORE, columns=["store_id"]).take(1):
            raise DataQualityError("synth_stage.stg_store is empty - the store master extract did not run",
                                   rule_id="STG_STORE_NOT_EMPTY")

    def execute(self):
        min_periods = self.config.get_int("business.comparable_store_min_periods", DEFAULT_MIN_PERIODS)
        stg = self.read_table(Tables.STG_STORE)
        existing = self.persist(self.read_table(Tables.DIM_STORE))
        if not existing.take(1):
            self.logger.warning("dim_store is empty: first load, all stores get new keys")
            existing_for_build = None
        else:
            existing_for_build = existing

        rejected_holder = []
        dim = build_dim_store(stg, existing_for_build, self.run_date, min_periods=min_periods,
                              rejected_out=rejected_holder)
        dim = materialize_for_overwrite(dim)
        report = validate_surrogate_keys(dim, "store_sk", key_cols=["store_id"], table_name=Tables.DIM_STORE)
        changes = classify_store_changes(dim, existing_for_build)
        rejected = rejected_holder[0].count() if rejected_holder else 0
        max_rejects = self.config.get_int("dim_store.max_rejected_rows", 5)
        if rejected > max_rejects:
            sample = [r["store_id"] for r in rejected_holder[0].select("store_id").limit(10).collect()]
            raise DataQualityError("%d store master rows rejected (limit %d), e.g. %s" % (rejected, max_rejects, sample),
                                   rule_id="DIM_STORE_REJECTS", details={"rejected": rejected})
        mismatches = currency_mismatches(dim).count()
        if mismatches:
            self.logger.warning("%d store(s) with a currency that does not match their country", mismatches)

        self.write_table(dim.coalesce(1), Tables.DIM_STORE, mode="overwrite")
        stats = dim.where(F.col("store_sk") != UNKNOWN_SK).agg(
            F.sum(F.when(F.col("is_active"), 1).otherwise(0)).alias("active"),
            F.sum(F.when(F.col("is_comparable"), 1).otherwise(0)).alias("comparable")).collect()[0]
        metrics = collections.OrderedDict([
            ("stores", report["rows"] - report["unknown_members"]),
            ("active_stores", int(stats["active"] or 0)),
            ("comparable_stores", int(stats["comparable"] or 0)),
            ("rejected_rows", rejected),
            ("currency_mismatches", mismatches),
            ("max_store_sk", report["max_sk"]),
        ])
        for key, value in changes.items():
            metrics["stores_%s" % key] = value
        return metrics


if __name__ == "__main__":
    import sys
    sys.exit(DimStoreBuildJob.main())
