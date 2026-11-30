# One-time cleanup: drop old daily partitions that were loaded with the wrong
# product family mapping (SM-388). Ran once in prod on 2025-04-02, kept for audit.
#
# usage (edge node): spark-submit --master yarn --deploy-mode client delete_partitions.py prod
import sys
import os, time

from pyspark import SparkContext
from pyspark.sql import SQLContext


# Creating variables
ENV = sys.argv[1] if len(sys.argv) > 1 else "dev"
DRY_RUN = os.getenv("DRY_RUN", "1") != "0"

BAD_DATES = [
    "2025-02-03", "2025-02-04", "2025-02-05", "2025-02-06", "2025-02-07",
    "2025-02-10", "2025-02-11", "2025-02-12", "2025-02-13", "2025-02-14",
    "2025-02-18", "2025-02-19", "2025-02-20", "2025-02-21",
]
# second batch, not needed after all
# BAD_DATES += ["2025-02-24", "2025-02-25", "2025-02-26", "2025-02-27", "2025-02-28"]

TXN_MONTHS = ["202502"]


def drop_daily(sqlContext, dates):
    dropped = 0
    for d in dates:
        stmt = f"ALTER TABLE SYNTH_CORE.core_daily_balances DROP IF EXISTS PARTITION (business_date='{d}')"
        print(stmt)
        if not DRY_RUN:
            sqlContext.sql(stmt)
        dropped += 1
    return dropped


def drop_stage(sqlContext, dates):
    # the stage copy has to go too or the core job reloads the bad rows
    for d in dates:
        stmt = "ALTER TABLE SYNTH_STAGE.stg_daily_balance DROP IF EXISTS PARTITION (business_date='%s')" % d
        print(stmt)
        if not DRY_RUN:
            sqlContext.sql(stmt)


def drop_txn_months(sqlContext, months):
    for m in months:
        stmt = "ALTER TABLE SYNTH_STAGE.stg_txn_enriched DROP IF EXISTS PARTITION (txn_month='" + m + "')"
        print(stmt)
        if not DRY_RUN:
            sqlContext.sql(stmt)


def remaining(sqlContext, table):
    parts = sqlContext.sql("SHOW PARTITIONS " + table).take(5000)
    left = [p[0] for p in parts if any(d in p[0] for d in BAD_DATES)]
    print(table, "bad partitions remaining:", len(left))
    return left


def write_drop_log(dates, months, path="logs/delete_partitions_SM388.txt"):
    # audit asked for a plain text record of what was dropped
    folder = os.path.dirname(path)
    if folder and not os.path.isdir(folder):
        os.makedirs(folder)
    with open(path, "a") as fh:
        fh.write("run %s env=%s dry_run=%s\n" % (time.strftime("%Y-%m-%d %H:%M:%S"), ENV, DRY_RUN))
        for d in dates:
            fh.write("  business_date=%s\n" % d)
        for m in months:
            fh.write("  txn_month=%s\n" % m)
    print("drop log ->", path)


if __name__ == "__main__":
    t0 = time.time()
    sc = SparkContext.getOrCreate()
    sqlContext = SQLContext(sc)
    print("env:", ENV, "dry run:", DRY_RUN)

    n = drop_daily(sqlContext, BAD_DATES)
    drop_stage(sqlContext, BAD_DATES)
    drop_txn_months(sqlContext, TXN_MONTHS)
    print("dropped", n, "daily partitions")
    write_drop_log(BAD_DATES, TXN_MONTHS)

    remaining(sqlContext, "SYNTH_CORE.core_daily_balances")
    # remaining(sqlContext, "SYNTH_STAGE.stg_daily_balance")

    print("eeeee done in %.0fs" % (time.time() - t0))
    sc.stop()
