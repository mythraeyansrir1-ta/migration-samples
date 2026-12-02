import os, sys, time
import argparse
import datetime

from pyspark.sql import DataFrame as DF, SparkSession
import pyspark.sql.functions as F

from sparkprofile.create_spark_instance import generate_spark_instance
from synthmart.data_engineering.utils import (
    write_data_to_db_env,
    execute_stored_proc_env,
    get_most_recent_business_date,
    date_minus_days,
)
from synthmart.iq_pipelines.schema_constants import IQ_DAILY_BALANCES, IQ_DAILY_BAL_COLS, MIN_ROWS, HOME_PATH
from synthmart.iq_pipelines.iq_utils import union_all, duplicate_key_check


# Daily balances extract -> IQ_DailyBalances
#
# IQ shows a 30 business day balance chart per customer and product family, plus
# the month-end points for the last 6 months. The date range is resolved at run
# time; the SQL is built per chunk of dates because one IN list with 36 dates made
# the partition pruning fall over on the old Hive metastore.

# Creating variables
CHART_DAYS = 30
MONTH_END_POINTS = 6
CHUNK = 10

# dates used for the UAT load, keep
# UAT_DATES = ["2025-06-02", "2025-06-03", "2025-06-04", "2025-06-05", "2025-06-06"]


def parse_args(argv=None):
    p = argparse.ArgumentParser(description="Load daily balance chart data to IQ")
    p.add_argument("--as-of", default=None, help="business date yyyy-mm-dd (default latest)")
    p.add_argument("--days", type=int, default=CHART_DAYS, help="business days for the chart")
    p.add_argument("--no-month-ends", action="store_true", help="skip the month-end points")
    return p.parse_args(argv)


def chart_dates(spark: SparkSession, as_of: str, days: int) -> list:
    # walk back over calendar days until we have enough business days
    lower = date_minus_days(as_of, int(days * 1.6) + 7)
    rows = spark.sql(f"""
        SELECT date_format(cal_date, 'yyyy-MM-dd') AS d
        FROM SYNTH_STAGE.stg_business_calendar
        WHERE is_business_day = 1 AND cal_date BETWEEN '{lower}' AND '{as_of}'
        ORDER BY cal_date DESC
    """).take(days)
    return sorted(r["d"] for r in rows)


def month_end_dates(spark: SparkSession, as_of: str, n: int) -> list:
    # last business day of each of the previous n months
    rows = spark.sql("""
        SELECT date_format(max(cal_date), 'yyyy-MM-dd') AS d
        FROM SYNTH_STAGE.stg_business_calendar
        WHERE is_business_day = 1
          AND cal_date < trunc(to_date('%s'), 'MM')
          AND cal_date >= add_months(trunc(to_date('%s'), 'MM'), -%d)
        GROUP BY fiscal_month
    """ % (as_of, as_of, n)).take(n + 1)
    return sorted(r["d"] for r in rows)


def read_chunk(spark: SparkSession, dates: list) -> DF:
    in_list = ",".join("'%s'" % d for d in dates)
    sql = (
        "SELECT cust_id, product_family, business_date, "
        "sum(ledger_bal) AS ledger_bal, sum(avail_bal) AS avail_bal, sum(avg_bal_mtd) AS avg_bal_mtd "
        "FROM SYNTH_CORE.core_daily_balances "
        "WHERE business_date IN (" + in_list + ") "
        "GROUP BY cust_id, product_family, business_date"
    )
    return spark.sql(sql)


def type_report(df: DF) -> None:
    # decimal precision has to fit the SQL Server decimal(18,2) columns
    for name in ["ledger_bal", "avail_bal", "avg_bal_mtd"]:
        field = [f for f in df.schema.fields if f.name == name][0]
        print(name, field.dataType.simpleString())


def coverage_check(df: DF, dates: list) -> None:
    # every requested date should have rows; a hole means the core load was skipped
    got = set(r[0] for r in df.select("business_date").distinct().take(500))
    holes = [d for d in dates if d not in got]
    if holes:
        print("WARNING: no balances for", holes)


def family_daily_totals(df: DF, last_n: int = 5) -> None:
    """Prints total ledger balance per product family for the last few dates.

    Args:
        df (DataFrame): Extract rows.
        last_n (int): Number of most recent dates to show.
    """
    recent = [r[0] for r in df.select("business_date").distinct()
              .orderBy(F.col("business_date").desc()).take(last_n)]
    (df.where(F.col("business_date").isin(recent))
     .groupBy("business_date").pivot("product_family")
     .agg(F.round(F.sum("ledger_bal") / 1e6, 2))
     .orderBy("business_date")
     .show(last_n, False))


def customers_per_date(df: DF) -> None:
    # a big drop in customers on one date means the core load was partial
    cnt = df.groupBy("business_date").agg(F.countDistinct("cust_id").alias("cust_cnt")).orderBy("business_date")
    rows = cnt.take(400)
    prev = None
    for r in rows:
        if prev and r["cust_cnt"] < 0.9 * prev:
            print("WARNING: customer count dropped on", r["business_date"], prev, "->", r["cust_cnt"])
        prev = r["cust_cnt"]


def mtd_sanity(df: DF) -> int:
    # avg_bal_mtd can't be outside the min/max ledger balance of the month for single-account customers
    weird = df.where(F.col("avg_bal_mtd").isNull() & F.col("ledger_bal").isNotNull()).count()
    print("rows with ledger but no MTD average:", weird)
    return weird


def precision_guard(df: DF, max_abs: float = 9.99e15) -> int:
    # decimal(18,2) on the SQL Server side tops out just under 1e16
    over = df.where((F.abs(F.col("ledger_bal")) > max_abs) | (F.abs(F.col("avail_bal")) > max_abs)).count()
    if over:
        print("WARNING: %s rows would overflow decimal(18,2)" % over)
    return over


# ---- before the chunking: one IN list for all dates ----
# def read_all(spark, dates):
#     in_list = ",".join("'%s'" % d for d in dates)
#     return spark.sql("select * from SYNTH_CORE.core_daily_balances where business_date in (" + in_list + ")")


def main(spark: SparkSession, as_of: str = None, days: int = CHART_DAYS, month_ends: bool = True):
    environment = os.getenv("SQL_ENVIRONMENT", "dev")
    iq_table, proc = IQ_DAILY_BALANCES

    as_of = as_of or get_most_recent_business_date(spark)
    dates = chart_dates(spark, as_of, days)
    if month_ends:
        dates = sorted(set(dates) | set(month_end_dates(spark, as_of, MONTH_END_POINTS)))
    print("as_of", as_of, "dates:", len(dates), dates[:3], "...", dates[-3:])

    frames = []
    for i in range(0, len(dates), CHUNK):
        chunk = dates[i:i + CHUNK]
        print("eeeee chunk", chunk[0], "->", chunk[-1])
        frames.append(read_chunk(spark, chunk))

    df = union_all(frames).cache()
    n = df.count()
    print("rows:", n)
    assert n >= MIN_ROWS.get(iq_table, 1), "too few daily balance rows: %s" % n

    type_report(df)
    coverage_check(df, dates)
    customers_per_date(df)
    mtd_sanity(df)
    assert precision_guard(df) == 0, "balances too large for the IQ decimal columns"
    family_daily_totals(df)
    dups = duplicate_key_check(df, iq_table)
    assert dups == 0, "duplicate cust/product/date rows"

    df = df.select(*IQ_DAILY_BAL_COLS)
    t0 = time.time()
    write_data_to_db_env(df, iq_table, environment, HOME_PATH)
    execute_stored_proc_env(proc, environment, HOME_PATH, params=[dates[0], dates[-1]])
    print("daily balances extract loaded in %.1fs" % (time.time() - t0))
    df.unpersist()

    # old single statement version
    # spark.sql("select * from SYNTH_CORE.core_daily_balances where business_date >= '" + dates[0] + "'")


if __name__ == "__main__":
    args = parse_args()
    spark = generate_spark_instance(total_memory=200, total_vcpu=8)
    main(spark, args.as_of, args.days, not args.no_month_ends)
    spark.stop()
