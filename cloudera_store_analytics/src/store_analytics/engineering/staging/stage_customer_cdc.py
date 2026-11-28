"""
Stage CRM customer CDC: synth_raw.customer_master_raw -> synth_stage.stg_customer_cdc.

The CRM change feed (CUST_CDC_yyyymmdd.dat) carries one record per insert / update /
delete with the full customer image.  The stage table keeps every change of the delivery
(``ingest_dt`` partition); core/dim_customer_scd2.py orders them by ``cdc_ts`` and applies
them.  A full refresh from ``CRM.CUSTOMER_MASTER_V`` (CrmCustomerFullExtractJob) lands in
the same raw table with ``cdc_op = 'U'`` for every member.

Privacy (DPIA-2020-07, approved by the privacy office):

* e-mail and phone never leave this job in clear text - only ``email_hash``/``phone_hash``
  (SHA-256 of the normalised value, optionally prefixed with the salt behind the
  ``staging.customer_cdc.pii_salt_alias`` alias) and the e-mail domain are staged
* birth date is reduced to the birth year; street address is kept (store catchment analysis)
* nothing customer level is logged - only counts

Hashes are unsalted by default because marketing matches them against the hashed audience
lists of the ad platforms; changing the salt changes every hash in dim_customer history.
"""
from pyspark.sql import Window
from pyspark.sql import functions as F

from store_analytics.common.constants import CDC_OPS, GENDER_CODES, LOYALTY_TIERS
from store_analytics.common.dataframe_utils import add_record_hash
from store_analytics.common.table_registry import Tables
from store_analytics.engineering.dedup_engine import HashDedupStrategy, LatestRecordStrategy
from store_analytics.engineering.staging.stage_base import (
    StageJob,
    clean_string,
    map_codes,
    parse_date,
    parse_flag,
    parse_timestamp,
    reject_rule,
)
from store_analytics.engineering.staging.stage_pos_transactions import normalize_loyalty_id

GENDER_MAP = {"FEMALE": "F", "WOMAN": "F", "W": "F", "MALE": "M", "MAN": "M", "NONBINARY": "X",
              "NON_BINARY": "X", "DIVERSE": "X", "UNKNOWN": "U", "N/A": "U"}
TIER_MAP = {"BSC": "BASIC", "SLV": "SILVER", "SILV": "SILVER", "GLD": "GOLD", "PLT": "PLATINUM", "PLAT": "PLATINUM"}
CDC_OP_MAP = {"INSERT": "I", "C": "I", "CREATE": "I", "UPDATE": "U", "DELETE": "D", "DEL": "D"}
OP_PRIORITY = {"I": 1, "U": 2, "D": 3}
MIN_BIRTH_YEAR = 1900
MIN_MEMBER_AGE_YEARS = 13
EMAIL_PATTERN = "^[^@\\s]+@[^@\\s]+\\.[a-z]{2,}$"
RECORD_HASH_COLUMNS = ("customer_ref", "loyalty_id", "first_name", "last_name", "email_hash", "phone_hash",
                       "birth_year", "gender_cd", "address", "enrollment_date", "loyalty_tier", "marketing_opt_in",
                       "preferred_store_id", "cdc_op")
RAW_PII_COLUMNS = ("email", "phone", "birth_date")


def _salted_sha256(value, salt):
    return F.when(value.isNotNull(), F.sha2(F.concat(F.lit(salt or ""), value), 256))


def _person_name(column):
    return F.regexp_replace(clean_string(column), "\\s+", " ")


def mask_and_standardize_customers(df, salt="", as_of_year=None):
    """Raw CDC records -> stage shape with hashed contact data (raw PII columns dropped).

    ``as_of_year`` bounds plausible birth years (members are at least 13); default: the
    year of ``cdc_ts``.
    """
    email = F.lower(clean_string("email"))
    valid_email = F.when(email.rlike(EMAIL_PATTERN), email)
    digits = F.regexp_replace(F.coalesce(F.col("phone").cast("string"), F.lit("")), "[^0-9]", "")
    digits = F.when((F.length(digits) == 11) & digits.startswith("1"), F.substring(digits, 2, 10)).otherwise(digits)
    phone = F.when(F.length(digits) >= 7, digits)
    cdc_ts = parse_timestamp("cdc_ts")
    birth_year = F.year(parse_date("birth_date"))
    latest_year = F.lit(int(as_of_year)) if as_of_year else F.year(cdc_ts)
    plausible_year = F.when((birth_year >= MIN_BIRTH_YEAR) & (birth_year <= latest_year - MIN_MEMBER_AGE_YEARS),
                            birth_year)
    gender = map_codes("gender_cd", GENDER_MAP)
    standardized = df.select(
        clean_string("customer_ref", upper=True).alias("customer_ref"),
        normalize_loyalty_id("loyalty_id").alias("loyalty_id"),
        _person_name("first_name").alias("first_name"),
        _person_name("last_name").alias("last_name"),
        _salted_sha256(valid_email, salt).alias("email_hash"),
        F.substring_index(valid_email, "@", -1).alias("email_domain"),
        _salted_sha256(phone, salt).alias("phone_hash"),
        plausible_year.cast("int").alias("birth_year"),
        F.when(gender.isin(*GENDER_CODES), gender).otherwise(F.lit("U")).alias("gender_cd"),
        F.struct(
            _person_name("address_line1").alias("line1"),
            _person_name("city").alias("city"),
            clean_string("region_cd", upper=True).alias("region_cd"),
            clean_string("postal_cd", upper=True).alias("postal_cd"),
            F.coalesce(clean_string("country_cd", upper=True), F.lit("US")).alias("country_cd"),
        ).alias("address"),
        parse_date("enrollment_date").alias("enrollment_date"),
        map_codes("loyalty_tier", TIER_MAP).alias("loyalty_tier"),
        F.coalesce(parse_flag("marketing_opt_in"), F.lit(False)).alias("marketing_opt_in"),
        clean_string("preferred_store_id", upper=True).alias("preferred_store_id"),
        map_codes("cdc_op", CDC_OP_MAP).alias("cdc_op"),
        cdc_ts.alias("cdc_ts"),
        F.col("ingest_dt"),
        *([F.col("_file_seq")] if "_file_seq" in df.columns else [])
    )
    return add_record_hash(standardized, list(RECORD_HASH_COLUMNS))


def _op_priority():
    expression = None
    for op, rank in sorted(OP_PRIORITY.items()):
        expression = (F.when(F.col("cdc_op") == op, F.lit(rank)) if expression is None
                      else expression.when(F.col("cdc_op") == op, F.lit(rank)))
    return expression.otherwise(F.lit(0))


def latest_cdc_per_customer(df):
    """Latest change per customer_ref by ``cdc_ts``; a delete wins a tie, then an update."""
    strategy = LatestRecordStrategy(["customer_ref"], [F.col("cdc_ts").desc_nulls_last(), _op_priority().desc()])
    return strategy.apply(df)


def flag_out_of_order(df, seq_col="_file_seq"):
    """``out_of_order``: an earlier record (file order) of the same customer has a newer cdc_ts."""
    preceding = Window.partitionBy("customer_ref").orderBy(seq_col).rowsBetween(Window.unboundedPreceding, -1)
    newest_before = F.max("cdc_ts").over(preceding)
    return df.withColumn("out_of_order", F.coalesce(F.col("cdc_ts") < newest_before, F.lit(False)))


CDC_REJECT_RULES = (
    reject_rule("BAD_CUSTOMER_REF", "customer_ref IS NULL OR NOT customer_ref RLIKE '^CRM[0-9]{8}$'"),
    reject_rule("BAD_CDC_OP", "cdc_op IS NULL OR cdc_op NOT IN (%s)" % ", ".join("'%s'" % o for o in CDC_OPS)),
    reject_rule("MISSING_CDC_TS", "cdc_ts IS NULL"),
    reject_rule("CDC_TS_IN_FUTURE", "to_date(cdc_ts) > date_add(to_date(ingest_dt), 1)"),
    reject_rule("BAD_LOYALTY_ID", "loyalty_id IS NOT NULL AND NOT loyalty_id RLIKE '^L[0-9]{9}$'"),
    reject_rule("BAD_TIER", "cdc_op <> 'D' AND (loyalty_tier IS NULL OR loyalty_tier NOT IN (%s))"
                % ", ".join("'%s'" % t for t in LOYALTY_TIERS)),
    reject_rule("MISSING_NAME", "cdc_op = 'I' AND (first_name IS NULL OR last_name IS NULL)"),
)


class StageCustomerCdcJob(StageJob):
    """Stage the CRM change records into synth_stage.stg_customer_cdc (PII hashed)."""

    job_name = "stage_customer_cdc"
    pipeline = "customer_360"
    input_tables = (Tables.RAW_CUSTOMER_MASTER,)
    output_tables = (Tables.STG_CUSTOMER_CDC,)
    output_paths = ("hdfs:/data/synthmart/reject/customer_master",)
    spark_profile = "medium"

    feed = "customer_master"
    source_table = Tables.RAW_CUSTOMER_MASTER
    target_table = Tables.STG_CUSTOMER_CDC
    target_partition_col = "ingest_dt"
    reject_rules = CDC_REJECT_RULES

    def pii_salt(self):
        alias = self.config.get("staging.customer_cdc.pii_salt_alias")
        if not alias:
            return ""
        from store_analytics.common.secrets import get_password
        return get_password(alias, config=self.config, spark=self.spark)

    def transform(self, df):
        sequenced = df.withColumn("_file_seq", F.monotonically_increasing_id())
        standardized = mask_and_standardize_customers(sequenced, salt=self.pii_salt())
        return flag_out_of_order(standardized)

    def dedup_strategy(self):
        if self.config.get_bool("staging.customer_cdc.collapse_to_latest", False):
            return LatestRecordStrategy(["customer_ref"], [F.col("cdc_ts").desc_nulls_last(), _op_priority().desc()])
        # exact re-sends only; the dimension builder needs every distinct change
        return HashDedupStrategy(hash_cols=["customer_ref", "cdc_op", "cdc_ts", "record_hash"])

    def write_rejects(self, rejected):
        # rejected rows still carry first/last name and address - keep only what the CRM team needs
        keep = ["customer_ref", "loyalty_id", "cdc_op", "cdc_ts", "ingest_dt", "reject_reason"]
        return super(StageCustomerCdcJob, self).write_rejects(rejected.select(*keep))

    def profile_cleansed(self, cleansed, metrics):
        stats = cleansed.agg(
            F.sum(F.when(F.col("out_of_order"), 1).otherwise(0)).alias("out_of_order"),
            F.sum(F.when(F.col("email_hash").isNull() & (F.col("cdc_op") != "D"), 1).otherwise(0))
             .alias("no_email"),
            F.sum(F.when(F.col("birth_year").isNull() & (F.col("cdc_op") != "D"), 1).otherwise(0))
             .alias("no_birth_year"),
        ).collect()[0]
        metrics["out_of_order_records"] = int(stats["out_of_order"] or 0)
        metrics["records_without_valid_email"] = int(stats["no_email"] or 0)
        metrics["records_without_birth_year"] = int(stats["no_birth_year"] or 0)
        return metrics

    def post_validate(self, final_df, metrics):
        ops = dict((row["cdc_op"], int(row["count"])) for row in final_df.groupBy("cdc_op").count().collect())
        for op in CDC_OPS:
            metrics["cdc_ops.%s" % op] = ops.get(op, 0)
        multi = (final_df.groupBy("customer_ref").count().filter(F.col("count") > 1).count())
        metrics["customers_with_multiple_changes"] = multi
        deletes_pct = 100.0 * ops.get("D", 0) / max(1, sum(ops.values()))
        if deletes_pct > float(self.feed_setting("max_delete_pct", 10.0)):
            self.logger.warning("%.2f%% of the CDC records are deletes - confirm with CRM before the dimension "
                                "build soft-deletes them", deletes_pct)
        return metrics


if __name__ == "__main__":  # pragma: no cover
    import sys
    sys.exit(StageCustomerCdcJob.main())
