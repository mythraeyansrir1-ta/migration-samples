# -*- coding: utf-8 -*-
"""
v1 daily store sales aggregation (2019, CDH 5.16 / Spark 1.6, Python 2.7 parcel).

Builds synth_mart.daily_store_sales_v1 from the transaction fact with plain RDD
map/reduceByKey, the way the first version of the mart was produced before
sql/marts/mart_daily_store_sales.hql replaced it in release 2.0 (RDE-518).

Kept for the Finance reconciliation of FY2019/FY2020 period closes, which were signed off
on v1 numbers.  The v1 table has been dropped from the metastore since; do not schedule.

Usage (edge node, python2 parcel):
    spark-submit --master yarn --queue root.synthmart.etl \
        old_sales_aggregator.py 2020-03-14 [--days 7] [--dry-run] [--reconcile]

--reconcile compares the v1 totals with synth_mart.daily_store_sales (the 2.x mart) per
store and day and prints the differences above RECON_TOLERANCE_PCT.  Finance uses the
output to explain v1/v2 variances (returns netting and the fixed CAD rate, mostly).
"""
import sys
import datetime
import json
import getopt

from pyspark import SparkConf, SparkContext
from pyspark.sql import HiveContext, Row

from store_analytics.legacy.deprecated_udfs import (
    register_legacy_udfs, legacy_region, margin_bucket, region_override_table, safe_pct, tender_group)

APP_NAME = "synthmart-v1-daily-store-sales"
NAMENODE = "hdfs://nameservice1"
SOURCE_TXN = "synth_core.fact_sales_txn"
SOURCE_RETURNS = "synth_core.fact_returns"
SOURCE_STORE = "synth_core.dim_store"
CURRENT_MART = "synth_mart.daily_store_sales"
RECON_TOLERANCE_PCT = 0.5
TARGET_TABLE = "synth_mart.daily_store_sales_v1"
TARGET_PATH = NAMENODE + "/user/hive/warehouse/synth_mart.db/daily_store_sales_v1"
MAPPING_FILE = NAMENODE + "/apps/synthmart/python/legacy_mappings.yaml"
LOCAL_MAPPING_FILE = "/opt/synthmart/store_analytics/config/legacy_mappings.yaml"
STATS_DIR = NAMENODE + "/data/synthmart/control/v1_daily_store_sales"

# CAD -> USD conversion was a constant in v1 (updated by hand each quarter, last 2020-01)
CAD_TO_USD = 0.7612

V1_COLUMNS = ["store_id", "store_name", "region_cd", "channel", "txn_count", "unit_count",
              "gross_amt", "discount_amt", "net_amt", "cost_amt", "margin_amt", "margin_pct",
              "margin_band", "return_amt", "net_after_returns_amt", "avg_ticket", "card_txn_pct",
              "net_amt_usd", "load_ts"]


def usage():
    print __doc__
    sys.exit(2)


def parse_args(argv):
    try:
        opts, args = getopt.getopt(argv, "hd:nr", ["help", "days=", "dry-run", "reconcile"])
    except getopt.GetoptError, err:
        print str(err)
        usage()
    if not args:
        usage()
    days = 1
    dry_run = False
    reconcile = False
    for opt, value in opts:
        if opt in ("-h", "--help"):
            usage()
        elif opt in ("-d", "--days"):
            days = int(value)
        elif opt in ("-n", "--dry-run"):
            dry_run = True
        elif opt in ("-r", "--reconcile"):
            reconcile = True
    end_date = datetime.datetime.strptime(args[0], "%Y-%m-%d").date()
    return end_date, days, dry_run, reconcile


def to_float(value):
    if value is None:
        return 0.0
    try:
        return float(value)
    except (TypeError, ValueError):
        return 0.0


def txn_to_pair(row):
    """(sale_dt, store_id, channel) -> metrics tuple for reduceByKey."""
    key = (row.sale_dt, row.store_id, row.channel)
    is_card = 1 if tender_group(row.tender_type) == "CARD" else 0
    sign = -1 if row.is_return_txn else 1
    metrics = (
        0 if row.is_return_txn else 1,          # txn_count (returns are counted separately)
        long(row.unit_count or 0) * sign,
        to_float(row.gross_amt),
        to_float(row.discount_amt),
        to_float(row.net_amt),
        to_float(row.cost_amt),
        to_float(row.margin_amt),
        is_card,
        to_float(row.net_amt_usd),
    )
    return key, metrics


def add_metrics(a, b):
    return tuple(x + y for x, y in zip(a, b))


def return_to_pair(row):
    return (row.return_dt, row.store_id, row.channel), to_float(row.refund_amt)


def build_rows(joined, stores, overrides, load_ts):
    (sale_dt, store_id, channel), (metrics, return_amt) = joined
    txn_count, units, gross, discount, net, cost, margin, card_txns, net_usd = metrics
    store = stores.get(store_id, {})
    region = legacy_region(store_id, store.get("region_cd"), sale_dt, overrides)
    return_amt = return_amt or 0.0
    if store.get("currency_cd") == "CAD" and not net_usd:
        net_usd = net * CAD_TO_USD
    return Row(
        store_id=store_id,
        store_name=store.get("store_name", u"UNKNOWN STORE"),
        region_cd=region,
        channel=channel,
        txn_count=long(txn_count),
        unit_count=long(units),
        gross_amt=round(gross, 2),
        discount_amt=round(discount, 2),
        net_amt=round(net, 2),
        cost_amt=round(cost, 2),
        margin_amt=round(margin, 2),
        margin_pct=safe_pct(margin, net),
        margin_band=margin_bucket(net, cost),
        return_amt=round(return_amt, 2),
        net_after_returns_amt=round(net - return_amt, 2),
        avg_ticket=round(net / txn_count, 2) if txn_count else None,
        card_txn_pct=safe_pct(card_txns, txn_count),
        net_amt_usd=round(net_usd, 2),
        load_ts=load_ts,
        sale_dt=sale_dt,
    )


def load_store_lookup(hc):
    stores = {}
    rows = hc.sql("SELECT store_id, store_name, region_cd, currency_cd FROM %s" % SOURCE_STORE).collect()
    for r in rows:
        stores[r.store_id] = {"store_name": r.store_name, "region_cd": r.region_cd, "currency_cd": r.currency_cd}
    print "loaded %d stores from %s" % (len(stores), SOURCE_STORE)
    return stores


def date_list(end_date, days):
    return [(end_date - datetime.timedelta(days=i)).strftime("%Y-%m-%d") for i in xrange(days - 1, -1, -1)]


def reconcile_with_mart(hc, result_rdd, dates):
    """Print v1 vs 2.x net sales per store/day where they differ by more than the tolerance."""
    date_filter = ", ".join(["'%s'" % d for d in dates])
    current = hc.sql("""
        SELECT sale_dt, store_id, SUM(net_amt) AS net_amt, SUM(return_amt) AS return_amt
        FROM %s
        WHERE sale_dt IN (%s)
        GROUP BY sale_dt, store_id
    """ % (CURRENT_MART, date_filter)).rdd.map(
        lambda r: ((r.sale_dt, r.store_id), (to_float(r.net_amt), to_float(r.return_amt))))
    v1 = result_rdd.map(lambda r: ((r.sale_dt, r.store_id), (r.net_amt, r.return_amt))) \
        .reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1]))
    diffs = []
    for key, (old, new) in v1.fullOuterJoin(current).collect():
        old_net = old[0] if old else 0.0
        new_net = new[0] if new else 0.0
        base = abs(new_net) or abs(old_net) or 1.0
        pct = 100.0 * (old_net - new_net) / base
        if abs(pct) > RECON_TOLERANCE_PCT:
            diffs.append((key[0], key[1], old_net, new_net, pct))
    if not diffs:
        print "reconciliation: v1 and %s agree within %.2f%%" % (CURRENT_MART, RECON_TOLERANCE_PCT)
        return 0
    print "reconciliation: %d store/day differences above %.2f%%" % (len(diffs), RECON_TOLERANCE_PCT)
    print "%-10s %-6s %14s %14s %8s" % ("sale_dt", "store", "v1_net", "mart_net", "diff%")
    for sale_dt, store_id, old_net, new_net, pct in sorted(diffs):
        print "%-10s %-6s %14.2f %14.2f %8.2f" % (sale_dt, store_id, old_net, new_net, pct)
    return len(diffs)


def write_stats(sc, stats, end_date):
    path = "%s/%s/_V1_STATS.json" % (STATS_DIR, end_date.strftime("%Y%m%d"))
    try:
        sc.parallelize([json.dumps(stats)], 1).saveAsTextFile(path)
    except Exception, e:
        # the directory exists on re-runs; stats are informational only
        print >> sys.stderr, "WARN could not write stats to %s: %s" % (path, e)


def main(argv):
    end_date, days, dry_run, reconcile = parse_args(argv)
    dates = date_list(end_date, days)
    print "v1 aggregation for %s .. %s (dry_run=%s)" % (dates[0], dates[-1], dry_run)

    conf = SparkConf().setAppName(APP_NAME)
    conf.set("spark.yarn.queue", "root.synthmart.etl")
    conf.set("spark.sql.shuffle.partitions", "200")
    sc = SparkContext(conf=conf)
    hc = HiveContext(sc)
    hc.setConf("hive.exec.dynamic.partition", "true")
    hc.setConf("hive.exec.dynamic.partition.mode", "nonstrict")

    try:
        register_legacy_udfs(hc, LOCAL_MAPPING_FILE)
    except Exception, e:
        print >> sys.stderr, "WARN legacy UDFs not registered: %s" % e
    overrides = region_override_table(LOCAL_MAPPING_FILE)
    stores = sc.broadcast(load_store_lookup(hc))

    date_filter = ", ".join(["'%s'" % d for d in dates])
    txns = hc.sql("""
        SELECT sale_dt, store_id, channel, tender_type, is_return_txn, unit_count,
               gross_amt, discount_amt, net_amt, cost_amt, margin_amt, net_amt_usd
        FROM %s
        WHERE sale_dt IN (%s)
    """ % (SOURCE_TXN, date_filter))
    returns = hc.sql("""
        SELECT return_dt, store_id, channel, refund_amt
        FROM %s
        WHERE return_dt IN (%s)
    """ % (SOURCE_RETURNS, date_filter))

    bad_rows = sc.accumulator(0)

    def safe_pair(row):
        try:
            return [txn_to_pair(row)]
        except Exception:
            bad_rows.add(1)
            return []

    txn_totals = txns.rdd.flatMap(safe_pair).reduceByKey(add_metrics)
    return_totals = returns.rdd.map(return_to_pair).reduceByKey(lambda a, b: a + b)

    load_ts = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    joined = txn_totals.leftOuterJoin(return_totals)
    store_lookup = stores.value
    result_rdd = joined.map(lambda kv: build_rows(kv, store_lookup, overrides, load_ts))

    result_rdd.cache()
    row_count = result_rdd.count()
    print "aggregated %d store/channel/day rows (%d unparseable transactions skipped)" % (row_count, bad_rows.value)

    by_day = {}
    for sale_dt, cnt in result_rdd.map(lambda r: (r.sale_dt, 1)).reduceByKey(lambda a, b: a + b).collect():
        by_day[sale_dt] = cnt
    for sale_dt, cnt in sorted(by_day.iteritems()):
        print "  %s: %d rows" % (sale_dt, cnt)
    missing = [d for d in dates if d not in by_day]
    if missing:
        print >> sys.stderr, "WARN no sales for %s" % ", ".join(missing)

    if reconcile:
        reconcile_with_mart(hc, result_rdd, dates)

    if dry_run:
        for r in result_rdd.take(10):
            print unicode(r).encode("utf-8")
        sc.stop()
        return 0

    df = hc.createDataFrame(result_rdd)
    df = df.select(*(V1_COLUMNS + ["sale_dt"]))
    df.registerTempTable("v1_daily_store_sales_new")
    hc.sql("""
        CREATE TABLE IF NOT EXISTS %s (
            store_id STRING, store_name STRING, region_cd STRING, channel STRING,
            txn_count BIGINT, unit_count BIGINT, gross_amt DOUBLE, discount_amt DOUBLE,
            net_amt DOUBLE, cost_amt DOUBLE, margin_amt DOUBLE, margin_pct DOUBLE,
            margin_band STRING, return_amt DOUBLE, net_after_returns_amt DOUBLE,
            avg_ticket DOUBLE, card_txn_pct DOUBLE, net_amt_usd DOUBLE, load_ts STRING)
        PARTITIONED BY (sale_dt STRING)
        STORED AS PARQUET
        LOCATION '%s'
    """ % (TARGET_TABLE, TARGET_PATH))
    hc.sql("""
        INSERT OVERWRITE TABLE %s PARTITION (sale_dt)
        SELECT %s, sale_dt FROM v1_daily_store_sales_new
    """ % (TARGET_TABLE, ", ".join(V1_COLUMNS)))
    print "wrote %d rows to %s" % (row_count, TARGET_TABLE)

    stats = {"table": TARGET_TABLE, "dates": dates, "rows": row_count, "rows_by_day": by_day,
             "bad_txn_rows": bad_rows.value, "load_ts": load_ts}
    write_stats(sc, stats, end_date)
    sc.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
