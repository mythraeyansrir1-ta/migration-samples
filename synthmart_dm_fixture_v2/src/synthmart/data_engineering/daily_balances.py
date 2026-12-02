"""Daily balance load: SYNTH_STAGE.stg_daily_balance -> SYNTH_CORE.core_daily_balances.

Adds the month-to-date average balance per account. Dates are resolved at run
time from the stage business calendar, so the job can be scheduled every day
without arguments; pass --start/--end for a backfill.
"""
import os, copy, time
import argparse
import datetime

from pyspark.sql import DataFrame as DF, SparkSession
from pyspark.sql import Window
import pyspark.sql.functions as F
from pyspark.sql import types as T

from sparkprofile.create_spark_instance import generate_spark_instance
from lakeio.io import invalidate_impala
from synthmart.data_engineering.utils import (
    get_most_recent_business_date,
    date_minus_days,
    period_from_date,
)


# Creating variables
TARGET = "SYNTH_CORE.core_daily_balances"
STAGE_DB = "SYNTH_STAGE"
CARRY_FORWARD_DAYS = 5          # weekends + one holiday
JUMP_THRESHOLD = 10.0           # 10x day over day balance change gets flagged
SHUFFLE_PARTITIONS = "400"

# hard-coded month ends from the first load, keep for reruns
# MONTH_ENDS_2025 = ["2025-01-31", "2025-02-28", "2025-03-31", "2025-04-30",
#                    "2025-05-30", "2025-06-30"]


def month_start(date_str):
    return date_str[:8] + "01"


def business_dates_between(spark, start_dt, end_dt):
    # Grabbing business days from the stage calendar (inclusive range)
    rows = spark.sql(f"""
        SELECT date_format(cal_date, 'yyyy-MM-dd') AS d
        FROM {STAGE_DB}.stg_business_calendar
        WHERE is_business_day = 1
          AND cal_date BETWEEN '{start_dt}' AND '{end_dt}'
        ORDER BY cal_date
    """).take(400)
    return [r["d"] for r in rows]


def read_stage_balances(spark, start_dt, end_dt):
    bal = (
        spark.table(STAGE_DB + ".stg_daily_balance")
        .where((F.col("business_date") >= start_dt) & (F.col("business_date") <= end_dt))
        .select("acct_id", "cust_id", "product_family", "ledger_bal", "avail_bal", "business_date")
    )
    return bal


def carry_forward(spark, bal, business_dates):
    """Fills days where an account had no stage row with its last known balance.

    Args:
        spark (SparkSession): Active session.
        bal (DataFrame): Stage balances for the month so far.
        business_dates (list): Business dates to fill, yyyy-mm-dd.

    Returns:
        DataFrame: One row per account per business date.
    """
    days = spark.createDataFrame([(d,) for d in business_dates], ["business_date"])
    accts = bal.select("acct_id", "cust_id", "product_family").dropDuplicates(["acct_id"])
    grid = accts.crossJoin(F.broadcast(days))

    w = Window.partitionBy("acct_id").orderBy("business_date").rowsBetween(-CARRY_FORWARD_DAYS, 0)
    filled = (
        grid.join(bal.select("acct_id", "business_date", "ledger_bal", "avail_bal"),
                  ["acct_id", "business_date"], "left")
        .withColumn("ledger_bal", F.last("ledger_bal", ignorenulls=True).over(w))
        .withColumn("avail_bal", F.last("avail_bal", ignorenulls=True).over(w))
        .where(F.col("ledger_bal").isNotNull())
    )
    return filled


def add_mtd_average(df):
    # MTD average = running mean over the business days of the month so far
    w = (Window.partitionBy("acct_id", F.substring("business_date", 1, 7))
         .orderBy("business_date")
         .rowsBetween(Window.unboundedPreceding, Window.currentRow))
    out = df.withColumn("avg_bal_mtd", F.avg("ledger_bal").over(w).cast(T.DecimalType(18, 2)))
    out = out.withColumn("day_of_month_cnt", F.count("ledger_bal").over(w))
    return out


def flag_jumps(df):
    # day over day jump check, printed only
    w = Window.partitionBy("acct_id").orderBy("business_date")
    j = (
        df.withColumn("prev_bal", F.lag("ledger_bal").over(w))
        .withColumn("ratio", F.abs(F.col("ledger_bal")) / F.greatest(F.abs(F.col("prev_bal")), F.lit(1)))
        .where(F.col("ratio") > JUMP_THRESHOLD)
    )
    n = j.count()
    print("balance jumps over %sx: %s" % (JUMP_THRESHOLD, n))
    if n:
        j.select("acct_id", "business_date", "prev_bal", "ledger_bal").show(10, False)
    return n


def write_core(spark, df, business_date):
    df.createOrReplaceTempView("v_core_daily_bal")
    # Only the target business date is written, earlier days of the month were written by earlier runs
    sql = (
        "INSERT OVERWRITE TABLE " + TARGET + " PARTITION (business_date = '" + business_date + "') "
        "SELECT cust_id, acct_id, product_family, "
        "CAST(ledger_bal AS DECIMAL(18,2)), CAST(avail_bal AS DECIMAL(18,2)), avg_bal_mtd "
        "FROM v_core_daily_bal WHERE business_date = '" + business_date + "'"
    )
    print(sql)
    spark.sql(sql)


def compare_to_prior_day(spark, business_date):
    prior = date_minus_days(business_date, 1)
    prior_bd = get_most_recent_business_date(spark, prior)
    q = """
        SELECT business_date, count(*) AS acct_cnt, sum(ledger_bal) AS tot_bal
        FROM SYNTH_CORE.core_daily_balances
        WHERE business_date IN ('{0}', '{1}')
        GROUP BY business_date
    """.format(prior_bd, business_date)
    res = spark.sql(q).take(2)
    for r in res:
        print(r["business_date"], r["acct_cnt"], r["tot_bal"])
    if len(res) == 2:
        a, b = sorted(res, key=lambda x: x["business_date"])
        if a["acct_cnt"] and abs(b["acct_cnt"] - a["acct_cnt"]) / float(a["acct_cnt"]) > 0.05:
            print("WARNING: account count moved more than 5% vs", prior_bd)
    return res


def product_family_summary(final, business_date):
    # totals by product family for the ops log, compared to a simple floor
    floors = {"DDA": 1.0e6, "SAV": 5.0e5, "CD": 1.0e5}
    summ = (
        final.where(F.col("business_date") == business_date)
        .groupBy("product_family")
        .agg(F.count("acct_id").alias("acct_cnt"),
             F.sum("ledger_bal").alias("tot_ledger"),
             F.sum("avail_bal").alias("tot_avail"),
             F.avg("avg_bal_mtd").alias("mean_mtd"))
        .orderBy("product_family")
    )
    rows = summ.take(50)
    for r in rows:
        fl = floors.get(r["product_family"])
        flag = ""
        if fl is not None and r["tot_ledger"] is not None and float(r["tot_ledger"]) < fl:
            flag = "  <-- below floor"
        print("%-10s %10s %18s%s" % (r["product_family"], r["acct_cnt"], r["tot_ledger"], flag))
    return rows


def negative_balance_accounts(final, business_date, limit=20):
    # overdrawn accounts are expected on DDA only
    neg = final.where(
        (F.col("business_date") == business_date)
        & (F.col("ledger_bal") < 0)
        & (~F.col("product_family").isin("DDA", "CARD", "LOC"))
    )
    cnt = neg.count()
    if cnt:
        print("non-DDA negative balances:", cnt)
        neg.select("acct_id", "cust_id", "product_family", "ledger_bal").show(limit, False)
    return cnt


# ---- old version computed MTD in SQL directly against the target table ----
# def add_mtd_average_sql(spark, business_date):
#     start = month_start(business_date)
#     return spark.sql(f"""
#         SELECT cust_id, acct_id, product_family, ledger_bal, avail_bal,
#                avg(ledger_bal) OVER (PARTITION BY acct_id) AS avg_bal_mtd, business_date
#         FROM SYNTH_CORE.core_daily_balances
#         WHERE business_date BETWEEN '{start}' AND '{business_date}'
#     """)
# this double counted days after reruns, replaced by carry_forward + add_mtd_average


def run_one_day(spark, business_date):
    start = month_start(business_date)
    bdays = business_dates_between(spark, start, business_date)
    if not bdays:
        print("no business days found between", start, business_date)
        return 0
    print("business days in month so far:", len(bdays))

    bal = read_stage_balances(spark, start, business_date)
    filled = carry_forward(spark, bal, bdays)
    final = add_mtd_average(filled).repartition(200, "acct_id").cache()
    print(final.count())

    flag_jumps(final)
    product_family_summary(final, business_date)
    negative_balance_accounts(final, business_date)
    mtd_window_check(final, business_date)
    write_core(spark, final, business_date)
    stage_vs_core_counts(spark, business_date)
    final.unpersist()
    return len(bdays)


def stage_vs_core_counts(spark, business_date):
    # every stage account should land in core (carry forward can only add rows)
    stg = spark.table(STAGE_DB + ".stg_daily_balance").where(F.col("business_date") == business_date) \
        .select("acct_id").distinct()
    core = spark.table(TARGET).where(F.col("business_date") == business_date).select("acct_id").distinct()
    missing = stg.join(core, "acct_id", "left_anti").count()
    added = core.join(stg, "acct_id", "left_anti").count()
    print("stage accounts missing in core:", missing, "| carried forward into core:", added)
    if missing:
        print("WARNING: %s stage accounts did not make it to core for %s" % (missing, business_date))
    return missing, added


def mtd_window_check(final, business_date):
    """Checks that the MTD average used the right number of days.

    Args:
        final (DataFrame): Output of add_mtd_average.
        business_date (str): yyyy-mm-dd.

    Returns:
        int: Number of accounts with more days than business days so far.
    """
    rows = final.where(F.col("business_date") == business_date) \
        .agg(F.max("day_of_month_cnt").alias("mx"), F.min("day_of_month_cnt").alias("mn")).first()
    print("MTD day counts on", business_date, "min", rows["mn"], "max", rows["mx"])
    too_many = final.where(
        (F.col("business_date") == business_date)
        & (F.col("day_of_month_cnt") > int(business_date[8:10]))
    ).count()
    if too_many:
        print("WARNING: %s accounts with more MTD days than calendar days" % too_many)
    return too_many


def parse_args(argv=None):
    p = argparse.ArgumentParser(description="Load SYNTH_CORE daily balances")
    p.add_argument("--start", default=None, help="first business date to (re)load, yyyy-mm-dd")
    p.add_argument("--end", default=None, help="last business date, defaults to most recent business date")
    p.add_argument("--skip-compare", action="store_true", help="skip the prior day comparison")
    return p.parse_args(argv)


def main(spark, start=None, end=None, skip_compare=False):
    spark.conf.set("spark.sql.shuffle.partitions", SHUFFLE_PARTITIONS)

    end = end or get_most_recent_business_date(spark)
    start = start or end
    print("daily balances from", start, "to", end, "period", period_from_date(end))

    dates = business_dates_between(spark, start, end)
    # dates = ["2025-07-23", "2025-07-24", "2025-07-25"]   # manual rerun
    t0 = time.time()
    for d in dates:
        print("eeeee", d)
        run_one_day(spark, d)
        if not skip_compare:
            compare_to_prior_day(spark, d)
    print("loaded %s days in %.1fs" % (len(dates), time.time() - t0))

    invalidate_impala(TARGET)


if __name__ == "__main__":
    args = parse_args()
    spark = generate_spark_instance(total_memory=200, total_vcpu=16)
    main(spark, args.start, args.end, args.skip_compare)
    spark.stop()
