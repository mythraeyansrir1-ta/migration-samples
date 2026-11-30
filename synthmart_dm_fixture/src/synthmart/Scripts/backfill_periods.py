import os, sys, time
import argparse
import traceback

from sparkprofile.create_spark_instance import generate_spark_instance
from synthmart.insights import product_penetration, revenue_attribution, credit_exposure
from synthmart.utils.dates import period_range


#####################################################################
# backfill_periods.py
# Re-runs the period based insight marts for a range of periods.
# usage: python src/synthmart/Scripts/backfill_periods.py --start 202501 --end 202506 [--only mart_credit_exposure]
#####################################################################
# Partitions are pre-created so the Impala side sees empty months too.
MART_DB = "SYNTH_MART"
JOBS = {
    "mart_product_penetration": product_penetration.main,
    "mart_revenue_attribution": revenue_attribution.main,
    "mart_credit_exposure": credit_exposure.main,
}

# backfill done after the holdings fix
# START, END = "202407", "202506"
# second one after the FTP factors changed
# START, END = "202501", "202503"


def add_partition(spark, table, period, dry_run):
    stmt = "ALTER TABLE {db}.{t} ADD IF NOT EXISTS PARTITION (period='{p}')".format(db=MART_DB, t=table, p=period)
    if dry_run:
        print("DRY_RUN:", stmt)
    else:
        spark.sql(stmt)


def validate_range(start, end):
    # yyyymm strings, start <= end, at most 24 months in one go
    for p in (start, end):
        if len(p) != 6 or not p.isdigit():
            raise SystemExit("bad period %r, expected yyyymm" % p)
    if start > end:
        raise SystemExit("start %s is after end %s" % (start, end))
    n = len(period_range(start, end))
    if n > 24:
        raise SystemExit("refusing to backfill %d periods in one run" % n)
    return n


def run(spark, start, end, only=None, keep_going=False):
    dry_run = os.getenv("DRY_RUN", "1") != "0"
    print("backfilling", validate_range(start, end), "periods", start, "->", end, "dry_run", dry_run)
    periods = period_range(start, end)
    failed = []
    for p in periods:
        for table, fn in JOBS.items():
            if only and table not in only:
                continue
            add_partition(spark, table, p, dry_run)
            t0 = time.time()
            try:
                if dry_run:
                    print("DRY_RUN: would run", fn.__module__, p)
                else:
                    fn(spark, period=p)
                print("ok", table, p, "%.0fs" % (time.time() - t0))
            except Exception:
                traceback.print_exc()
                failed.append((table, p))
                if not keep_going:
                    raise
    print("failed:", failed)
    return failed


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--start", required=True)
    ap.add_argument("--end", required=True)
    ap.add_argument("--only", nargs="*")
    ap.add_argument("--keep-going", action="store_true")
    a = ap.parse_args()
    spark = generate_spark_instance(total_memory=80, total_vcpu=4, app_name="backfill_periods")
    run(spark, a.start, a.end, a.only, a.keep_going)
    spark.stop()
