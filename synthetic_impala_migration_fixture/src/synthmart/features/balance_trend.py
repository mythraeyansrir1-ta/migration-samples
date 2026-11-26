"""Balance and utilization trend features from the daily account snapshot."""

from pyspark.sql import functions as F

from synthmart.common import table_names as tn
from synthmart.common.date_utils import lookback
from synthmart.common.hive_utils import insert_overwrite
from synthmart.common.job_base import run_job

JOB_NAME = "feat_balance_trend"
INPUTS = [tn.CORE_SNAP_ACCOUNT_DAILY]
OUTPUTS = [tn.FEAT_BALANCE_TREND]


def slope(xs, ys):
    """Ordinary least-squares slope; None when x has no variance."""
    pairs = [(x, y) for x, y in zip(xs, ys) if x is not None and y is not None]
    if len(pairs) < 2:
        return None
    n = float(len(pairs))
    mx = sum(p[0] for p in pairs) / n
    my = sum(p[1] for p in pairs) / n
    var = sum((p[0] - mx) ** 2 for p in pairs)
    if var == 0:
        return None
    return sum((p[0] - mx) * (p[1] - my) for p in pairs) / var


def customer_daily(snap):
    """Collapse accounts to one row per customer per snapshot_date."""
    return (snap.groupBy("customer_sk", "snapshot_date")
            .agg(F.sum("balance").alias("balance"),
                 F.sum("credit_limit").alias("credit_limit"),
                 F.max("days_past_due").alias("dpd"))
            .withColumn("utilization",
                        F.when(F.col("credit_limit") > 0, F.col("balance") / F.col("credit_limit")))
            .withColumn("day_idx", F.datediff(F.to_date("snapshot_date"), F.lit("1970-01-01"))))


def transform(snap, run_date):
    d30, d90, prior = lookback(run_date, 29), lookback(run_date, 89), lookback(run_date, 30)
    daily = customer_daily(snap.filter(F.col("snapshot_date").between(d90, run_date)))
    in30 = F.col("snapshot_date") >= d30
    out = daily.groupBy("customer_sk").agg(
        F.avg(F.when(in30, F.col("utilization"))).alias("avg_utilization_30d"),
        (F.covar_pop("day_idx", "utilization") / F.var_pop("day_idx")).alias("utilization_slope_90d"),
        F.max("dpd").cast("int").alias("max_dpd_90d"),
        (F.max(F.when(F.col("snapshot_date") == run_date, F.col("balance")))
         - F.max(F.when(F.col("snapshot_date") == prior, F.col("balance")))).cast("decimal(18,2)")
        .alias("balance_change_30d"),
    )
    return out.withColumn("feature_date", F.lit(run_date))


def run(spark, run_date, dry_run=False):
    snap = spark.table(tn.CORE_SNAP_ACCOUNT_DAILY).filter(
        F.col("snapshot_date").between(lookback(run_date, 89), run_date))
    out = transform(snap, run_date)
    insert_overwrite(spark, out, tn.FEAT_BALANCE_TREND, dry_run=dry_run)
    return None


if __name__ == "__main__":
    run_job(JOB_NAME, run, __doc__)
