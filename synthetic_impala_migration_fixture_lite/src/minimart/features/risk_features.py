"""Customer risk features as of a business date.

Writes four feature tables (transaction windows, account health, contact signals and the
model-ready profile) and a small calibration sample used by the modelling notebooks.
"""

from pyspark.sql import Window
from pyspark.sql import functions as F

from minimart.common import tables as tn
from minimart.common.settings import days_back
from minimart.common.spark_utils import get_spark
from minimart.common.sql_io import insert_overwrite, job_args, run_job

JOB_NAME = "risk_features"
INPUTS = [tn.CORE_F_TXN, tn.CORE_S_ACCOUNT_DAILY, tn.CORE_D_CUSTOMER, tn.CORE_D_ACCOUNT,
          tn.STG_CONTACT_EVENTS, tn.STG_VENDOR_RISK]
OUTPUTS = [tn.FT_TXN_WINDOWS, tn.FT_ACCOUNT_HEALTH, tn.FT_CONTACT_SIGNALS, tn.FT_CUSTOMER_PROFILE,
           "/user/analytics/features/_samples/profile_sample"]

DAY = 86400
SAMPLE_PATH = "/user/analytics/features/_samples/profile_sample"
SAMPLE_FRACTION = 0.02


def clip(value, low, high):
    if value is None:
        return None
    return max(low, min(high, value))


def risk_flag_rules():
    """(flag name, Column condition) pairs evaluated per customer."""
    return [("HIGH_UTIL", F.col("avg_util_30d") > 0.9),
            ("RECENT_DPD", F.col("max_dpd_90d") >= 30),
            ("COMPLAINER", F.col("complaints_90d") >= 2),
            ("VENDOR_WATCH", F.col("vendor_score") < 550)]


def txn_windows(spark, asof):
    txn = (spark.table(tn.CORE_F_TXN).filter(F.col("txn_dt").between(days_back(asof, 30), asof))
           .withColumn("day_no", (F.unix_timestamp("event_ts") / DAY).cast("long")))
    w30 = Window.partitionBy("cust_key").orderBy("day_no").rangeBetween(-29, 0)
    w7 = Window.partitionBy("cust_key").orderBy("day_no").rangeBetween(-6, 0)
    last = Window.partitionBy("cust_key").orderBy(F.col("day_no").desc(), F.col("event_ts").desc())
    rolled = (txn.withColumn("txn_cnt_7d", F.count("*").over(w7))
                 .withColumn("txn_cnt_30d", F.count("*").over(w30))
                 .withColumn("amt_usd_30d", F.sum("amt_usd").over(w30))
                 .withColumn("max_amt_30d", F.max("amt_usd").over(w30))
                 .withColumn("merchants_30d", F.size(F.collect_set("merchant_key").over(w30)))
                 .withColumn("_rn", F.row_number().over(last)))
    return rolled.filter("_rn = 1").withColumn("asof_dt", F.lit(asof))


def account_health(spark, asof):
    snap = (spark.table(tn.CORE_S_ACCOUNT_DAILY).filter(F.col("snap_dt").between(days_back(asof, 90), asof))
            .withColumn("day_idx", F.datediff(F.to_date("snap_dt"), F.to_date(F.lit(asof)))))
    recent = F.when(F.col("day_idx") >= -29, F.col("utilisation"))
    return (snap.groupBy("cust_key")
                .agg(F.avg(recent).alias("avg_util_30d"),
                     (F.covar_samp("day_idx", "utilisation") / F.var_samp("day_idx")).alias("util_trend_90d"),
                     F.max("dpd").alias("max_dpd_90d"))
                .withColumn("asof_dt", F.lit(asof)))


def contact_signals(spark, asof):
    cust = spark.table(tn.CORE_D_CUSTOMER).filter("is_current").select("cust_no", "cust_key")
    ev = (spark.table(tn.STG_CONTACT_EVENTS).filter(F.col("event_dt").between(days_back(asof, 90), asof))
          .join(cust, "cust_no"))
    in30 = F.col("event_dt") >= days_back(asof, 30)
    base = ev.groupBy("cust_key").agg(F.sum(F.when(in30, 1).otherwise(0)).alias("contacts_30d"),
                                      F.sum(F.when(F.col("reason") == "COMPLAINT", 1).otherwise(0)).alias("complaints_90d"),
                                      F.avg(F.when(in30, F.col("sentiment"))).alias("avg_sentiment_30d"))
    labels = (ev.select("cust_key", F.explode("labels").alias("label")).groupBy("cust_key", "label").count()
                .withColumn("_r", F.row_number().over(Window.partitionBy("cust_key").orderBy(F.desc("count"))))
                .filter("_r <= 3").groupBy("cust_key").agg(F.collect_list("label").alias("top_labels")))
    return base.join(labels, "cust_key", "left").withColumn("asof_dt", F.lit(asof))


def customer_profile(spark, asof, health, contacts):
    cust = spark.table(tn.CORE_D_CUSTOMER).filter("is_current").select("cust_no", "cust_key")
    vendor = (spark.table(tn.STG_VENDOR_RISK)
              .withColumn("_r", F.row_number().over(Window.partitionBy("cust_no").orderBy(F.desc("as_of"))))
              .filter("_r = 1").select("cust_no", "vendor_score"))
    tenure = (spark.table(tn.CORE_D_ACCOUNT).groupBy("cust_no")
              .agg(F.floor(F.months_between(F.to_date(F.lit(asof)), F.min("opened_on"))).cast("int")
                   .alias("tenure_mths")))
    df = (cust.join(vendor, "cust_no", "left").join(tenure, "cust_no", "left")
              .join(health.select("avg_util_30d", "max_dpd_90d", "cust_key"), "cust_key", "left")
              .join(contacts.select("complaints_90d", "cust_key"), "cust_key", "left"))
    flags = [F.when(cond, F.lit(name)) for name, cond in risk_flag_rules()]
    return (df.withColumn("risk_flags", F.array_remove(F.array(*flags), None))
              .withColumn("feature_map", F.create_map(
                  F.lit("avg_util_30d"), F.col("avg_util_30d").cast("double"),
                  F.lit("max_dpd_90d"), F.col("max_dpd_90d").cast("double"),
                  F.lit("complaints_90d"), F.col("complaints_90d").cast("double"),
                  F.lit("tenure_mths"), F.col("tenure_mths").cast("double")))
              .withColumn("asof_dt", F.lit(asof)))


def training_sample(profile, fraction=SAMPLE_FRACTION):
    return profile.sample(False, fraction)


def run(spark, run_dt, dry_run=False):
    windows = txn_windows(spark, run_dt)
    health = account_health(spark, run_dt).cache()
    contacts = contact_signals(spark, run_dt).cache()
    profile = customer_profile(spark, run_dt, health, contacts)
    for df, table in [(windows, tn.FT_TXN_WINDOWS), (health, tn.FT_ACCOUNT_HEALTH),
                      (contacts, tn.FT_CONTACT_SIGNALS), (profile, tn.FT_CUSTOMER_PROFILE)]:
        insert_overwrite(spark, df, table, dry_run)
    if not dry_run:
        training_sample(profile).write.mode("overwrite").parquet(SAMPLE_PATH + "/asof_dt=" + run_dt)
    health.unpersist()
    contacts.unpersist()
    return None


def main(argv=None):
    args = job_args(argv, __doc__)
    run_job(get_spark(JOB_NAME), JOB_NAME, args.run_dt, run, args.dry_run)


if __name__ == "__main__":
    main()
