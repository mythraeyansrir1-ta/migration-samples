"""
CRM customer change-data-capture ingest (``CUST_CDC_yyyymmdd.dat``) -> synth_raw.customer_master_raw.

The CRM integration layer extracts the day's inserts (``I``), updates (``U``) and deletes
(``D``) from the CUSTOMER_MASTER journal as a ``|`` delimited file with a control record.
Rules agreed with the CRM team (RDE-1303):

* ``customer_ref`` and ``cdc_ts`` are always present; ``D`` records may carry nothing else;
* ``I`` records must carry name and enrollment date, the loyalty id once enrolled;
* the journal is not strictly ordered - an update can follow a newer update of the same
  customer.  Such out-of-order changes are counted here and resolved in staging
  (latest ``cdc_ts`` wins, stage_customer_cdc.latest_cdc_per_customer);
* malformed e-mail addresses and phone numbers in mixed formats are normal; staging
  normalises and hashes them.  They are counted, never rejected.

The file contains personal data: logs carry counts and masked customer references only,
and the reject copy drops the PII columns listed in ``reject_drop_columns``.
When the CDC feed misses several days the CRM full extract
(``jdbc_extracts.CrmCustomerFullExtractJob``) writes into the same raw partition layout.
"""
import collections
import logging

from store_analytics.common.constants import CDC_OPS, GENDER_CODES, LOYALTY_TIERS
from store_analytics.common.table_registry import Tables
from store_analytics.ingestion.base_ingest import (
    BaseFileIngestJob,
    invalid_date,
    invalid_flag,
    invalid_pattern,
    invalid_timestamp,
    is_blank,
    not_in,
)

LOG = logging.getLogger(__name__)

CUSTOMER_REF_REGEX = r"CRM\d{8}"
LOYALTY_REGEX = r"L\d{9}"
STORE_ID_REGEX = r"S\d{4}"
EMAIL_REGEX = r"[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}"
PHONE_DIGITS_REGEX = r"[^0-9]"
COUNTRY_CODES = ("US", "CA")
PII_COLUMNS = ("first_name", "last_name", "email", "phone", "birth_date", "address_line1", "postal_cd")


def mask_customer_ref(customer_ref):
    """``CRM40021000`` -> ``CRM4****000`` for log lines."""
    text = str(customer_ref or "")
    if len(text) < 8:
        return "*" * len(text)
    return text[:4] + "*" * (len(text) - 7) + text[-3:]


def cdc_sequence_problems(records):
    """Pure-python out-of-order detection on ``[(customer_ref, cdc_ts_text), ...]`` in file order.

    Returns the customer refs whose ``cdc_ts`` goes backwards within the file.
    """
    latest = {}
    problems = []
    for customer_ref, cdc_ts in records:
        previous = latest.get(customer_ref)
        if previous is not None and cdc_ts < previous:
            problems.append(customer_ref)
        else:
            latest[customer_ref] = cdc_ts
    return problems


class CustomerCdcIngestJob(BaseFileIngestJob):
    """Ingest the CRM customer CDC file into synth_raw.customer_master_raw."""

    job_name = "ingest_customer_master"
    pipeline = "customer_360"
    feed_name = "customer_master"
    input_tables = ()
    output_tables = (Tables.RAW_CUSTOMER_MASTER,)
    input_sources = ("hdfs:/data/synthmart/landing/customer_master",
                     "hdfs:/data/synthmart/control/customer_master")
    output_paths = ("hdfs:/data/synthmart/raw/customer_master",
                    "hdfs:/data/synthmart/archive/customer_master",
                    "hdfs:/data/synthmart/reject/customer_master")
    spark_profile = "small"

    def feed_rules(self, frame, batch):
        from pyspark.sql import functions as F
        op = F.upper(F.trim(F.col("cdc_op")))
        is_insert = op == "I"
        not_delete = op != "D"
        return [
            ("INVALID_CUSTOMER_REF", invalid_pattern("customer_ref", CUSTOMER_REF_REGEX)),
            ("INVALID_CDC_OP", not_in(op, CDC_OPS)),
            ("INVALID_CDC_TS", invalid_timestamp("cdc_ts")),
            ("INVALID_LOYALTY_ID", invalid_pattern("loyalty_id", LOYALTY_REGEX, optional=True)),
            ("INSERT_WITHOUT_NAME", is_insert & (is_blank("first_name") | is_blank("last_name"))),
            ("INSERT_WITHOUT_ENROLLMENT", is_insert & is_blank("enrollment_date")),
            ("INVALID_BIRTH_DATE", not_delete & invalid_date("birth_date", optional=True)),
            ("INVALID_ENROLLMENT_DATE", not_delete & invalid_date("enrollment_date", optional=True)),
            ("INVALID_GENDER", not_delete & not_in("gender_cd", GENDER_CODES, optional=True)),
            ("INVALID_TIER", not_delete & not_in("loyalty_tier", LOYALTY_TIERS, optional=True)),
            ("INVALID_OPT_IN", not_delete & invalid_flag("marketing_opt_in")),
            ("INVALID_PREFERRED_STORE", not_delete & invalid_pattern("preferred_store_id", STORE_ID_REGEX,
                                                                     optional=True)),
            ("INVALID_COUNTRY", not_delete & not_in("country_cd", COUNTRY_CODES, optional=True)),
            ("CDC_TS_AFTER_DELIVERY", F.to_date(F.col("cdc_ts")) >
             F.date_add(F.lit(self.ingest_date.strftime("%Y-%m-%d")).cast("date"), 1)),
        ]

    def post_read_checks(self, valid, stats, batch):
        from pyspark.sql import Window
        from pyspark.sql import functions as F
        op = F.upper(F.trim(F.col("cdc_op")))
        phone_digits = F.regexp_replace(F.coalesce(F.col("phone"), F.lit("")), PHONE_DIGITS_REGEX, "")
        ordered = valid.select(
            "customer_ref", "cdc_ts", op.alias("op"), "email", "phone", "loyalty_id",
            F.monotonically_increasing_id().alias("_file_seq"))
        window = Window.partitionBy("customer_ref").orderBy("_file_seq")
        sequenced = ordered.withColumn("_max_before", F.max("cdc_ts").over(
            window.rowsBetween(Window.unboundedPreceding, -1)))
        summary = sequenced.agg(
            F.sum(F.when(F.col("op") == "I", 1).otherwise(0)).alias("inserts"),
            F.sum(F.when(F.col("op") == "U", 1).otherwise(0)).alias("updates"),
            F.sum(F.when(F.col("op") == "D", 1).otherwise(0)).alias("deletes"),
            F.countDistinct("customer_ref").alias("customers"),
            F.sum(F.when(F.col("_max_before").isNotNull() & (F.col("cdc_ts") < F.col("_max_before")), 1)
                  .otherwise(0)).alias("out_of_order"),
            F.sum(F.when((F.col("op") != "D") & F.col("email").isNotNull() & ~F.col("email").rlike(
                "^(?:%s)$" % EMAIL_REGEX), 1).otherwise(0)).alias("bad_email"),
            F.sum(F.when((F.col("op") != "D") & F.col("phone").isNotNull() &
                         ~F.length(phone_digits).isin(10, 11), 1).otherwise(0)).alias("bad_phone"),
            F.sum(F.when(F.col("phone").rlike(r"^\(\d{3}\)"), 1).otherwise(0)).alias("phone_paren_format"),
            F.sum(F.when((F.col("op") != "D") & F.col("loyalty_id").isNull(), 1).otherwise(0))
            .alias("not_enrolled"),
        ).collect()[0]
        records = stats.records_read or 1
        metrics = collections.OrderedDict([
            ("cdc_inserts", int(summary["inserts"] or 0)),
            ("cdc_updates", int(summary["updates"] or 0)),
            ("cdc_deletes", int(summary["deletes"] or 0)),
            ("customers_changed", int(summary["customers"] or 0)),
            ("out_of_order_changes", int(summary["out_of_order"] or 0)),
            ("malformed_emails", int(summary["bad_email"] or 0)),
            ("unparseable_phones", int(summary["bad_phone"] or 0)),
            ("phones_parenthesised", int(summary["phone_paren_format"] or 0)),
            ("customers_without_loyalty_id", int(summary["not_enrolled"] or 0)),
        ])
        if metrics["out_of_order_changes"]:
            sample = [mask_customer_ref(r["customer_ref"]) for r in sequenced.where(
                F.col("_max_before").isNotNull() & (F.col("cdc_ts") < F.col("_max_before"))).select(
                "customer_ref").limit(5).collect()]
            self.logger.info("%d out-of-order CDC change(s), e.g. %s - resolved by staging",
                             metrics["out_of_order_changes"], ", ".join(sample))
        delete_pct = 100.0 * metrics["cdc_deletes"] / records
        if delete_pct > float(self.feed_spec.get("max_delete_pct") or 20.0):
            self.warn_partial(stats, "%.1f%% of the CDC records are deletes (CRM purge job?)" % delete_pct)
        return metrics

    def post_ingest_checks(self, valid, stats, batch):
        """Flag a CRM full extract sitting in the same partition (both loads are kept)."""
        raw_dir = stats.raw_partition_dir
        full_files = [p for p in self.hdfs.list_files(raw_dir) if p.rsplit("/", 1)[-1].startswith("CRM_FULL_")]
        if full_files:
            self.logger.warning("Partition %s also holds %d CRM full-extract file(s); staging keeps the latest "
                                "cdc_ts per customer", raw_dir, len(full_files))
        return {"full_extract_files_in_partition": len(full_files)}
