"""
JDBC extracts from the operational databases (no landing files).

==========================  ==========================  ======================================
job                         source                      target
==========================  ==========================  ======================================
StoreMasterJdbcExtractJob   erp  dbo.store_master        synth_stage.stg_store (full refresh)
FxRatesJdbcExtractJob       finance fin.daily_fx_rates   synth_stage.stg_fx_rates (rate_dt window)
CrmCustomerFullExtractJob   crm  CRM.CUSTOMER_MASTER_V   raw customer_master partition (fallback)
==========================  ==========================  ======================================

(``supplier_master`` is read by engineering/core/dim_supplier_builder.py with the
``jdbc_extracts.supplier_master`` settings of feeds.yaml and the query built here.)

Pushdown queries are built only for the source tables listed in :data:`SOURCE_QUERIES`;
table and column names come from that whitelist and the configured ``source_table`` must
match it, the only variable parts are dates rendered from ``datetime.date`` objects.  No
value from the command line ever reaches the SQL text.  Credentials are resolved by
common.jdbc_utils through password aliases in the Hadoop credential store.
"""
import collections
import datetime
import logging
import os
import posixpath

from store_analytics.common import hive_utils
from store_analytics.common import jdbc_utils
from store_analytics.common.constants import REGIONS, STORE_FORMATS, SUPPORTED_CURRENCIES
from store_analytics.common.exceptions import ConfigError, DataQualityError, JobExecutionError
from store_analytics.common.hdfs_utils import HdfsClient
from store_analytics.common.job_base import SparkJob
from store_analytics.common.table_registry import Tables
from store_analytics.ingestion.feed_registry import get_feed_spec, get_jdbc_extract_spec

LOG = logging.getLogger(__name__)

#: whitelist of extractable source objects: name -> source, table, select list
SOURCE_QUERIES = collections.OrderedDict([
    ("store_master", {
        "source": "erp",
        "table": "dbo.store_master",
        "columns": ["store_id", "store_name", "store_format", "region_cd", "district_cd", "address_line1", "city",
                    "state_cd", "postal_cd", "country_cd", "latitude", "longitude", "open_date", "close_date",
                    "sq_footage", "manager_emp_id", "timezone", "currency_cd", "last_modified_ts"],
        "date_columns": ["last_modified_ts"],
    }),
    ("supplier_master", {
        "source": "erp",
        "table": "dbo.supplier_master",
        "columns": ["supplier_id", "supplier_name", "country_cd", "lead_time_days", "min_order_qty",
                    "payment_terms", "rating", "active_flag", "last_modified_ts"],
        "date_columns": ["last_modified_ts"],
    }),
    ("fx_rates", {
        "source": "finance",
        "table": "fin.daily_fx_rates",
        "columns": ["rate_date", "from_currency_cd", "to_currency_cd", "rate", "rate_type", "source_ts"],
        "date_columns": ["rate_date"],
    }),
    ("crm_customer_full", {
        "source": "crm",
        "table": "CRM.CUSTOMER_MASTER_V",
        "columns": ["CUSTOMER_ID_NUM", "CUSTOMER_REF", "LOYALTY_ID", "FIRST_NAME", "LAST_NAME", "EMAIL", "PHONE",
                    "BIRTH_DATE", "GENDER_CD", "ADDRESS_LINE1", "CITY", "REGION_CD", "POSTAL_CD", "COUNTRY_CD",
                    "ENROLLMENT_DATE", "LOYALTY_TIER", "MARKETING_OPT_IN", "PREFERRED_STORE_ID", "LAST_UPDATE_TS"],
        "date_columns": ["LAST_UPDATE_TS"],
    }),
])

#: date literal per source database dialect
_DATE_LITERALS = {
    "erp": "CAST('{0}' AS DATE)",                 # SQL Server
    "finance": "DATE '{0}'",                      # PostgreSQL
    "crm": "TO_DATE('{0}', 'YYYY-MM-DD')",        # Oracle
}
REGION_TIMEZONES = {"R01": "America/Los_Angeles", "R02": "America/Chicago", "R03": "America/Denver",
                    "R04": "America/Vancouver", "ONL": "America/Chicago"}
STORE_ID_REGEX = r"^S\d{4}$"


def _date_literal(source, value):
    if not isinstance(value, (datetime.date, datetime.datetime)):
        raise TypeError("pushdown dates must be date objects, got %r" % (value,))
    return _DATE_LITERALS[source].format(value.strftime("%Y-%m-%d"))


def build_extract_query(spec, start_date=None, end_date=None, alias="q"):
    """``(SELECT <whitelisted columns> FROM <whitelisted table> [WHERE date window]) q``.

    ``spec`` is a :class:`~store_analytics.ingestion.feed_registry.JdbcExtractSpec`.  The
    configured source and table must equal the whitelist entry; the optional window filters
    the spec's ``incremental_column`` (which must be one of the whitelisted date columns).
    """
    entry = SOURCE_QUERIES.get(spec.name)
    if entry is None:
        raise ConfigError("JDBC extract %r is not in SOURCE_QUERIES" % spec.name, key="jdbc_extracts.%s" % spec.name)
    if spec.source != entry["source"] or str(spec.source_table).lower() != entry["table"].lower():
        raise ConfigError("jdbc_extracts.%s points to %s:%s, only %s:%s is allowed"
                          % (spec.name, spec.source, spec.source_table, entry["source"], entry["table"]),
                          key="jdbc_extracts.%s.source_table" % spec.name)
    where = None
    if start_date is not None or end_date is not None:
        column = spec.incremental_column
        if column not in entry["date_columns"]:
            raise ConfigError("incremental_column %r of %s is not a whitelisted date column" % (column, spec.name),
                              key="jdbc_extracts.%s.incremental_column" % spec.name)
        clauses = []
        if start_date is not None:
            clauses.append("%s >= %s" % (column, _date_literal(spec.source, start_date)))
        if end_date is not None:
            # end is inclusive for whole days: < end + 1 day keeps timestamps of the last day
            clauses.append("%s < %s" % (column, _date_literal(spec.source, end_date + datetime.timedelta(days=1))))
        where = " AND ".join(clauses)
    return jdbc_utils.build_pushdown_query(entry["table"], list(entry["columns"]), where=where, alias=alias)


class JdbcExtractJob(SparkJob):
    """Common read / guard / metrics logic of the JDBC extracts."""

    extract_name = None
    spark_profile = "small"

    def __init__(self, spark, config, run_date, dry_run=False, params=None):
        super(JdbcExtractJob, self).__init__(spark, config, run_date, dry_run=dry_run, params=params)
        self.spec = get_jdbc_extract_spec(self.extract_name, self.config)
        self.hdfs = HdfsClient(self.config, dry_run=self.dry_run)

    def spark_path(self, hdfs_path):
        local_root = self.param("local_fs_root") or self.config.get("ingestion.local_fs_root")
        if local_root:
            return "file://" + os.path.abspath(str(local_root)).rstrip("/") + "/" + str(hdfs_path).lstrip("/")
        return self.paths.qualify(hdfs_path)

    def extract_window(self):
        """``(start, end)`` dates for incremental extracts, ``(None, None)`` for full ones."""
        return None, None

    def read_source(self):
        start, end = self.extract_window()
        query = build_extract_query(self.spec, start, end)
        self.logger.info("Extracting %s from %s (%s)", self.extract_name, self.spec.source,
                         "window %s..%s" % (start, end) if start or end else "full")
        partitioned = self.spec.is_partitioned_read and int(self.spec.num_partitions or 1) > 1
        return jdbc_utils.read_jdbc_table(
            self.spark, self.spec.source, query, self.config,
            partition_column=self.spec.partition_column if partitioned else None,
            lower_bound=self.spec.lower_bound if partitioned else None,
            upper_bound=self.spec.upper_bound if partitioned else None,
            num_partitions=self.spec.num_partitions if partitioned else None)

    def check_min_rows(self, count):
        minimum = int(self.spec.min_expected_rows or 0)
        if count < minimum:
            raise DataQualityError("%s returned %d row(s), at least %d expected" % (self.extract_name, count, minimum),
                                   rule_id="JDBC_MIN_ROWS", details={"extract": self.extract_name})

    def check_drop(self, current_count, new_count):
        limit = self.spec.max_drop_pct
        if limit is None or not current_count:
            return None
        drop = 100.0 * (current_count - new_count) / current_count
        if drop > float(limit) and not self.param("allow_drop", False, cast=bool):
            raise DataQualityError("%s dropped from %d to %d rows (%.1f%% > %.1f%%)" % (
                self.extract_name, current_count, new_count, drop, float(limit)), rule_id="JDBC_ROW_DROP")
        return round(drop, 4)


# ---------------------------------------------------------------------------------------------
# store master
# ---------------------------------------------------------------------------------------------
def transform_store_master(frame, extract_ts):
    """ERP store rows -> synth_stage.stg_store columns (pure DataFrame logic)."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F
    latest = Window.partitionBy("store_id").orderBy(F.col("last_modified_ts").cast("timestamp").desc_nulls_last())
    tz_map = F.create_map(*[F.lit(x) for pair in sorted(REGION_TIMEZONES.items()) for x in pair])
    deduped = (frame.withColumn("store_id", F.upper(F.trim(F.col("store_id"))))
               .withColumn("_rn", F.row_number().over(latest)).where(F.col("_rn") == 1).drop("_rn"))
    lat = F.col("latitude").cast("double")
    lon = F.col("longitude").cast("double")
    country = F.upper(F.trim(F.col("country_cd")))
    return deduped.select(
        "store_id",
        F.trim(F.col("store_name")).alias("store_name"),
        F.upper(F.trim(F.col("store_format"))).alias("store_format"),
        F.upper(F.trim(F.col("region_cd"))).alias("region_cd"),
        F.upper(F.trim(F.col("district_cd"))).alias("district_cd"),
        F.struct(F.trim(F.col("address_line1")).alias("line1"), F.trim(F.col("city")).alias("city"),
                 F.upper(F.trim(F.col("state_cd"))).alias("state_cd"), F.trim(F.col("postal_cd")).alias("postal_cd"),
                 country.alias("country_cd")).alias("address"),
        F.when(lat.between(-90.0, 90.0), lat).alias("latitude"),
        F.when(lon.between(-180.0, 180.0), lon).alias("longitude"),
        F.to_date(F.col("open_date").cast("string")).alias("open_date"),
        F.to_date(F.col("close_date").cast("string")).alias("close_date"),
        F.col("sq_footage").cast("int").alias("sq_footage"),
        F.trim(F.col("manager_emp_id")).alias("manager_emp_id"),
        F.coalesce(F.trim(F.col("timezone")), tz_map.getItem(F.upper(F.col("region_cd")))).alias("timezone"),
        F.coalesce(F.upper(F.trim(F.col("currency_cd"))),
                   F.when(country == "CA", F.lit("CAD")).otherwise(F.lit("USD"))).alias("currency_cd"),
        F.lit(extract_ts.strftime("%Y-%m-%d %H:%M:%S")).cast("timestamp").alias("extract_ts"),
        F.current_timestamp().alias("load_ts"),
    )


class StoreMasterJdbcExtractJob(JdbcExtractJob):
    """Full extract of the ERP store master into synth_stage.stg_store."""

    job_name = "extract_store_master"
    pipeline = "reference_data"
    extract_name = "store_master"
    input_tables = (Tables.STG_STORE,)
    output_tables = (Tables.STG_STORE,)
    input_sources = ("jdbc:erp/dbo.store_master",)
    output_paths = ()

    def execute(self):
        from pyspark.sql import functions as F
        source = self.persist(self.read_source())
        source_rows = source.count()
        self.check_min_rows(source_rows)
        stores = self.persist(transform_store_master(source, datetime.datetime.utcnow()))
        valid_id = F.col("store_id").rlike(STORE_ID_REGEX)
        problems = stores.agg(
            F.sum(F.when(~valid_id, 1).otherwise(0)).alias("bad_id"),
            F.sum(F.when(~F.col("store_format").isin(list(STORE_FORMATS)), 1).otherwise(0)).alias("bad_format"),
            F.sum(F.when(~F.col("region_cd").isin(list(REGIONS)), 1).otherwise(0)).alias("bad_region"),
            F.sum(F.when(F.col("latitude").isNull() | F.col("longitude").isNull(), 1).otherwise(0)).alias("no_geo"),
            F.sum(F.when(F.col("close_date").isNotNull(), 1).otherwise(0)).alias("closed"),
            F.sum(F.when(F.col("currency_cd") == "CAD", 1).otherwise(0)).alias("cad"),
        ).collect()[0]
        stores = stores.where(valid_id)
        store_count = stores.count()
        try:
            current = self.read_table(Tables.STG_STORE, columns=["store_id"]).count()
        except Exception as exc:  # pylint: disable=broad-except
            self.logger.warning("stg_store not readable (%s); first load assumed", exc)
            current = 0
        drop_pct = self.check_drop(current, store_count)
        self.write_table(stores, Tables.STG_STORE, mode="overwrite")
        metrics = collections.OrderedDict([
            ("source_rows", source_rows),
            ("records_read", source_rows),
            ("records_loaded", store_count),
            ("records_rejected", int(problems["bad_id"] or 0)),
            ("duplicate_store_rows", source_rows - store_count - int(problems["bad_id"] or 0)),
            ("unknown_store_formats", int(problems["bad_format"] or 0)),
            ("unknown_regions", int(problems["bad_region"] or 0)),
            ("stores_without_geo", int(problems["no_geo"] or 0)),
            ("closed_stores", int(problems["closed"] or 0)),
            ("cad_stores", int(problems["cad"] or 0)),
            ("previous_store_count", current),
        ])
        if drop_pct is not None:
            metrics["store_count_drop_pct"] = drop_pct
        return metrics


# ---------------------------------------------------------------------------------------------
# FX rates
# ---------------------------------------------------------------------------------------------
def transform_fx_rates(frame, supported=SUPPORTED_CURRENCIES):
    """Finance rates -> stg_fx_rates rows, adding missing inverse pairs (1 / rate)."""
    from pyspark.sql import functions as F
    base = (frame.select(
        F.date_format(F.to_date(F.col("rate_date").cast("string")), "yyyy-MM-dd").alias("rate_dt"),
        F.upper(F.trim(F.col("from_currency_cd"))).alias("from_currency_cd"),
        F.upper(F.trim(F.col("to_currency_cd"))).alias("to_currency_cd"),
        F.col("rate").cast("double").alias("rate"),
        F.upper(F.coalesce(F.col("rate_type"), F.lit("DAILY_CLOSE"))).alias("rate_type"),
        F.col("source_ts").cast("timestamp").alias("source_ts"))
        .where(F.col("from_currency_cd").isin(list(supported)) & F.col("to_currency_cd").isin(list(supported))
               & (F.col("from_currency_cd") != F.col("to_currency_cd"))))
    inverse = base.select("rate_dt", F.col("to_currency_cd").alias("from_currency_cd"),
                          F.col("from_currency_cd").alias("to_currency_cd"),
                          F.when(F.col("rate") > 0, F.lit(1.0) / F.col("rate")).alias("rate"),
                          "rate_type", "source_ts")
    missing_inverse = inverse.join(base.select("rate_dt", "from_currency_cd", "to_currency_cd", "rate_type"),
                                   ["rate_dt", "from_currency_cd", "to_currency_cd", "rate_type"], "left_anti")
    combined = base.unionByName(missing_inverse)
    return combined.select(
        "from_currency_cd", "to_currency_cd",
        F.col("rate").cast("decimal(18,8)").alias("rate"),
        "rate_type", "source_ts",
        F.lit(False).alias("is_carried_forward"),
        F.current_timestamp().alias("load_ts"),
        "rate_dt")


class FxRatesJdbcExtractJob(JdbcExtractJob):
    """Daily FX rates from the finance database into synth_stage.stg_fx_rates."""

    job_name = "extract_fx_rates"
    pipeline = "reference_data"
    extract_name = "fx_rates"
    input_tables = (Tables.STG_FX_RATES,)
    output_tables = (Tables.STG_FX_RATES,)
    input_sources = ("jdbc:finance/fin.daily_fx_rates",)
    output_paths = ()

    def extract_window(self):
        lookback = int(self.param("lookback_days", self.spec.lookback_days or 7, cast=int))
        return self.run_date - datetime.timedelta(days=lookback), self.run_date

    def execute(self):
        from pyspark.sql import Window
        from pyspark.sql import functions as F
        start, end = self.extract_window()
        source = self.persist(self.read_source())
        source_rows = source.count()
        self.check_min_rows(source_rows)
        rates = self.persist(transform_fx_rates(source))
        invalid = rates.where(F.col("rate").isNull() | (F.col("rate") <= 0))
        rejected = invalid.count()
        rates = rates.where(F.col("rate") > 0)
        loaded = rates.count()
        pair = Window.partitionBy("from_currency_cd", "to_currency_cd", "rate_type").orderBy("rate_dt")
        moves = rates.withColumn("_prev", F.lag("rate").over(pair)).where(F.col("_prev").isNotNull()).select(
            (F.abs(F.col("rate") / F.col("_prev") - 1) * 100).alias("move_pct"), "rate_dt", "from_currency_cd")
        limit = float(self.spec.get("max_daily_move_pct", 10.0))
        big_moves = moves.where(F.col("move_pct") > limit).count()
        dates = set(r["rate_dt"] for r in rates.select("rate_dt").distinct().collect())
        weekdays = [start + datetime.timedelta(days=i) for i in range((end - start).days + 1)]
        missing_weekdays = [d.strftime("%Y-%m-%d") for d in weekdays
                            if d.weekday() < 5 and d.strftime("%Y-%m-%d") not in dates]
        self.write_table(rates, Tables.STG_FX_RATES, mode="overwrite")
        metrics = collections.OrderedDict([
            ("source_rows", source_rows),
            ("records_read", source_rows),
            ("records_loaded", loaded),
            ("records_rejected", rejected),
            ("rate_dates", len(dates)),
            ("missing_weekday_rates", len(missing_weekdays)),
            ("large_daily_moves", big_moves),
            ("window_start", start.strftime("%Y-%m-%d")),
            ("window_end", end.strftime("%Y-%m-%d")),
        ])
        if missing_weekdays:
            self.logger.warning("No finance rates for weekday(s) %s", ", ".join(missing_weekdays))
        if self.param("backfill_gaps", False, cast=bool):
            params = self.default_sql_params({"start_dt": start.strftime("%Y-%m-%d"),
                                              "end_dt": end.strftime("%Y-%m-%d")})
            self.sql.run_file("staging/stg_fx_rates_backfill.hql", params)
            metrics["gap_fill"] = "staging/stg_fx_rates_backfill.hql"
        if big_moves:
            metrics["status"] = "PARTIAL"
            metrics["partial_reason"] = "%d rate move(s) above %.1f%% day over day" % (big_moves, limit)
        return metrics


# ---------------------------------------------------------------------------------------------
# CRM full extract (fallback for the CDC feed)
# ---------------------------------------------------------------------------------------------
CRM_TO_RAW = collections.OrderedDict([
    ("customer_ref", "CUSTOMER_REF"), ("loyalty_id", "LOYALTY_ID"), ("first_name", "FIRST_NAME"),
    ("last_name", "LAST_NAME"), ("email", "EMAIL"), ("phone", "PHONE"), ("birth_date", "BIRTH_DATE"),
    ("gender_cd", "GENDER_CD"), ("address_line1", "ADDRESS_LINE1"), ("city", "CITY"), ("region_cd", "REGION_CD"),
    ("postal_cd", "POSTAL_CD"), ("country_cd", "COUNTRY_CD"), ("enrollment_date", "ENROLLMENT_DATE"),
    ("loyalty_tier", "LOYALTY_TIER"), ("marketing_opt_in", "MARKETING_OPT_IN"),
    ("preferred_store_id", "PREFERRED_STORE_ID"),
])
FULL_EXTRACT_PREFIX = "CRM_FULL_"


def transform_crm_full(frame):
    """CRM view rows -> raw customer_master columns as text (CDC layout, ``cdc_op = U``)."""
    from pyspark.sql import functions as F
    columns = []
    for raw_name, crm_name in CRM_TO_RAW.items():
        value = F.col(crm_name)
        if raw_name in ("birth_date", "enrollment_date"):
            value = F.date_format(F.to_date(value.cast("string")), "yyyy-MM-dd")
        elif raw_name == "marketing_opt_in":
            value = F.when(F.upper(value.cast("string")).isin("Y", "1", "TRUE"), "Y").otherwise("N")
        columns.append(F.trim(value.cast("string")).alias(raw_name))
    # a full extract is the current state of every customer: staging applies it as updates
    columns.append(F.lit("U").alias("cdc_op"))
    columns.append(F.date_format(F.col("LAST_UPDATE_TS").cast("timestamp"), "yyyy-MM-dd HH:mm:ss").alias("cdc_ts"))
    return frame.select(*columns)


class CrmCustomerFullExtractJob(JdbcExtractJob):
    """Full CRM customer extract into the raw customer_master partition (CDC fallback)."""

    job_name = "extract_crm_customer_full"
    pipeline = "customer_360"
    extract_name = "crm_customer_full"
    input_tables = ()
    output_tables = (Tables.RAW_CUSTOMER_MASTER,)
    input_sources = ("jdbc:crm/CRM.CUSTOMER_MASTER_V",)
    output_paths = ("hdfs:/data/synthmart/raw/customer_master",)
    spark_profile = "medium"

    def cdc_missing_days(self, days):
        """Business days (counting back from the run date) without an ingested CDC file."""
        missing = []
        for offset in range(days):
            day = self.run_date - datetime.timedelta(days=offset)
            if not self.hdfs.exists(self.paths.ingest_stats_file("customer_master", day)):
                missing.append(day)
        return missing

    def should_run(self):
        if self.param("full_refresh", False, cast=bool):
            return True, "full_refresh requested"
        days = int(get_feed_spec("customer_master", self.config).get("full_refresh_after_missing_days") or 3)
        missing = self.cdc_missing_days(days)
        if len(missing) == days:
            return True, "no CDC file for the last %d day(s)" % days
        return False, "CDC feed delivered within the last %d day(s)" % days

    def execute(self):
        run, reason = self.should_run()
        if not run:
            return self.skip(reason)
        self.logger.warning("Running CRM full extract: %s", reason)
        customers = self.persist(transform_crm_full(self.read_source()))
        total = customers.count()
        self.check_min_rows(total)
        from pyspark.sql import functions as F
        no_ref = customers.where(F.col("customer_ref").isNull()).count()
        customers = customers.where(F.col("customer_ref").isNotNull())
        partition_dir = self.paths.raw_partition_dir("customer_master", self.run_date, partition_col="ingest_dt")
        moved = self.publish(customers, partition_dir)
        spec = collections.OrderedDict([("ingest_dt", self.run_date_str)])
        if not self.dry_run:
            try:
                hive_utils.add_partition(self.spark, Tables.RAW_CUSTOMER_MASTER, spec,
                                         location=self.paths.qualify(partition_dir))
            except Exception as exc:
                raise JobExecutionError("CRM full extract written to %s but not registered: %s" % (partition_dir, exc),
                                        job_name=self.job_name, run_id=self.run_id)
        return collections.OrderedDict([
            ("reason", reason),
            ("records_read", total),
            ("records_loaded", total - no_ref),
            ("records_rejected", no_ref),
            ("files_written", len(moved)),
            ("raw_partition", partition_dir),
        ])

    def publish(self, customers, partition_dir):
        """Write ``|`` delimited files with header to scratch, then rename them into the partition."""
        tmp_dir = self.paths.tmp_dir(self.job_name, self.run_id)
        if self.dry_run:
            self.logger.info("[dry-run] would write the CRM full extract to %s", partition_dir)
            return []
        files = int(self.param("output_files", 8, cast=int))
        (customers.repartition(files).write.mode("overwrite")
         .option("sep", "|").option("header", "true").option("quote", "\u0000")
         .csv(self.spark_path(tmp_dir)))
        self.hdfs.mkdir(partition_dir)
        for path in self.hdfs.list_files(partition_dir):
            if posixpath.basename(path).startswith(FULL_EXTRACT_PREFIX):
                self.hdfs.rm(path, skip_trash=True)
        moved = []
        parts = [p for p in self.hdfs.list_files(tmp_dir) if posixpath.basename(p).startswith("part-")]
        for index, part in enumerate(parts):
            target = posixpath.join(partition_dir, "%s%s_%05d.dat" % (FULL_EXTRACT_PREFIX,
                                                                      self.run_date.strftime("%Y%m%d"), index))
            self.hdfs.mv(part, target)
            moved.append(target)
        self.hdfs.rm(tmp_dir, recursive=True, skip_trash=True, missing_ok=True)
        return moved
