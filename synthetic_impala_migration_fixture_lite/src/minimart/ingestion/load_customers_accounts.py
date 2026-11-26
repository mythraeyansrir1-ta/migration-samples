"""Stage accounts, customer profiles, contact events, vendor risk scores and loan applications.

Raw external tables are repaired first (MSCK) so newly landed partitions are visible. Loan
applications are read straight from the landing Avro files with the spark-avro package.
"""

from pyspark.sql import functions as F

from minimart.common import tables as tn
from minimart.common.settings import landing_path
from minimart.common.spark_utils import dedupe_latest, get_spark, mask_email_udf, row_hash
from minimart.common.sql_io import insert_overwrite, job_args, run_job

JOB_NAME = "load_customers_accounts"
INPUTS = [tn.RAW_ACCT_MASTER, tn.RAW_CUST_PROFILE, tn.RAW_CONTACT_EVENTS, tn.RAW_VENDOR_RISK,
          "/data/landing/loan_app"]
OUTPUTS = [tn.STG_ACCT_MASTER, tn.STG_CUST_PROFILE, tn.STG_CONTACT_EVENTS, tn.STG_VENDOR_RISK, tn.STG_LOAN_APP]

STATUS_ALIASES = {"A": "OPEN", "ACTIVE": "OPEN", "O": "OPEN", "C": "CLOSED", "CLSD": "CLOSED",
                  "A30": "ARREARS_30", "A60": "ARREARS_60", "A90": "ARREARS_90"}
REPAIR_TABLES = [tn.RAW_ACCT_MASTER, tn.RAW_CUST_PROFILE, tn.RAW_CONTACT_EVENTS, tn.RAW_VENDOR_RISK]


def normalise_status(value):
    if value is None:
        return None
    value = value.strip().upper()
    return STATUS_ALIASES.get(value, value)


normalise_status_udf = F.udf(normalise_status)


def stage_accounts(raw, load_dt):
    cols = ["acct_no", "cust_no", "product_cd", "opened_on", "closed_on", "acct_status",
            "limit_amt", "balance_amt", "ccy"]
    return (raw.filter(F.col("load_dt") == load_dt)
               .withColumn("opened_on", F.to_date("opened_on"))
               .withColumn("closed_on", F.to_date("closed_on"))
               .withColumn("acct_status", normalise_status_udf("acct_status"))
               .withColumn("limit_amt", F.col("limit_amt").cast("decimal(18,2)"))
               .withColumn("balance_amt", F.col("balance_amt").cast("decimal(18,2)"))
               .withColumn("row_hash", row_hash(cols))
               .withColumn("loaded_at", F.current_timestamp()))


def stage_customers(raw, load_dt):
    return (raw.filter(F.col("load_dt") == load_dt)
               .withColumn("email_masked", mask_email_udf("email"))
               .withColumn("created_at", F.to_timestamp("created_at"))
               .withColumn("row_hash", row_hash(["cust_no", "display_name", "email", "tier"]))
               .withColumn("loaded_at", F.current_timestamp())
               .drop("email"))


def stage_contacts(raw, event_dt):
    return (raw.filter(F.col("event_dt") == event_dt)
               .withColumn("event_ts", F.to_timestamp("event_ts"))
               .withColumn("reason", F.upper("reason")))


def stage_vendor_risk(raw):
    latest = raw.withColumn("as_of", F.to_date("as_of"))
    return dedupe_latest(latest, ["cust_no", "batch_no"], "as_of")


def stage_loan_apps(spark, load_dt):
    path = landing_path("loan_app", load_dt)
    df = spark.read.format("com.databricks.spark.avro").load(path)
    return (df.withColumn("req_amt", F.col("req_amt").cast("decimal(18,2)"))
              .withColumn("submitted_at", F.to_timestamp("submitted_at"))
              .withColumn("decided_at", F.to_timestamp("decided_at"))
              .withColumn("load_dt", F.lit(load_dt)))


def run(spark, run_dt, dry_run=False):
    for table in REPAIR_TABLES:
        spark.sql("MSCK REPAIR TABLE %s" % table)
    written = 0
    plan = [
        (stage_accounts(spark.table(tn.RAW_ACCT_MASTER), run_dt), tn.STG_ACCT_MASTER),
        (stage_customers(spark.table(tn.RAW_CUST_PROFILE), run_dt), tn.STG_CUST_PROFILE),
        (stage_contacts(spark.table(tn.RAW_CONTACT_EVENTS), run_dt), tn.STG_CONTACT_EVENTS),
        (stage_vendor_risk(spark.table(tn.RAW_VENDOR_RISK)), tn.STG_VENDOR_RISK),
        (stage_loan_apps(spark, run_dt), tn.STG_LOAN_APP),
    ]
    for df, table in plan:
        out = insert_overwrite(spark, df, table, dry_run)
        written += 0 if dry_run else out.count()
    return written


def main(argv=None):
    args = job_args(argv, __doc__)
    run_job(get_spark(JOB_NAME), JOB_NAME, args.run_dt, run, args.dry_run)


if __name__ == "__main__":
    main()
