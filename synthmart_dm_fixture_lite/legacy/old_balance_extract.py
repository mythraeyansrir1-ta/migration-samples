# old_balance_extract.py - CDH 5 era balance extract (Spark 1.6, python 2.7)
# Replaced by src/synthmart/data_engineering/daily_balances.py. Kept for the audit trail.
# DO NOT RUN: python 2 only, HiveContext, writes text files.
import sys
import os
import datetime

from pyspark import SparkContext, SparkConf
from pyspark.sql import HiveContext

APP_NAME = "old_balance_extract"
OUT_DIR = "/tables/SYNTH_MART/LEGACY/balance_extract"

FAMILY_MAP = {
    "DDA": "CHECKING",
    "SAV": "SAVINGS",
    "CD": "TIME_DEPOSIT",
    "CARD": "CARD",
}

# business dates we re-extracted for the 2019 restatement
# DATES = ["2019-01-31", "2019-02-28", "2019-03-29"]


def business_dates(end_date, n_days):
    end = datetime.datetime.strptime(end_date, "%Y-%m-%d")
    out = []
    for i in xrange(n_days):
        d = end - datetime.timedelta(days=i)
        if d.weekday() < 5:
            out.append(d.strftime("%Y-%m-%d"))
    return out


def family_case():
    parts = []
    for k, v in FAMILY_MAP.iteritems():
        parts.append("WHEN product_family = '%s' THEN '%s'" % (k, v))
    return "CASE " + " ".join(parts) + " ELSE 'OTHER' END"


def extract_day(hc, bd):
    q = ("SELECT cust_id, acct_id, " + family_case() + " AS family_grp, ledger_bal, avail_bal "
         "FROM SYNTH_CORE.core_daily_balances WHERE business_date = '%s'" % bd)
    print "running:", q
    df = hc.sql(q)
    return df


def print_summary(counts):
    # counts: business date -> row count
    total = 0
    for bd, n in sorted(counts.iteritems()):
        print "%s %10d" % (bd, n)
        total += n
    print "total rows:", total
    if counts and total / len(counts) < 1000:
        print "WARNING: average rows per day looks low"


def main(argv):
    if len(argv) < 2:
        print "usage: old_balance_extract.py <end_date> [n_days]"
        sys.exit(1)
    end_date = argv[1]
    n_days = int(argv[2]) if len(argv) > 2 else 5

    conf = SparkConf().setAppName(APP_NAME)
    sc = SparkContext(conf=conf)
    hc = HiveContext(sc)

    counts = {}
    for bd in business_dates(end_date, n_days):
        try:
            df = extract_day(hc, bd)
            n = df.count()
            print "%s rows=%d" % (bd, n)
            counts[bd] = n
            lines = df.rdd.map(lambda r: "|".join([unicode(x) for x in r]))
            lines.saveAsTextFile(OUT_DIR + "/" + bd)
        except Exception, e:
            print "failed for", bd, str(e)
            continue

    print_summary(counts)
    sc.stop()


if __name__ == "__main__":
    main(sys.argv)
