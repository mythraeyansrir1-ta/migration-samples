"""Original transaction loader (Spark 1.6, Python 2.7).

Parses pipe-delimited landing files with RDDs and writes the staging table
through a HiveContext temp table. Superseded by
synthmart.ingestion.ingest_transactions but still used for manual replays.

Usage: spark-submit legacy_txn_loader.py <load_date> <batch_id>
"""
import sys
from datetime import datetime

from pyspark import SparkConf, SparkContext
from pyspark.sql import HiveContext, Row

INPUTS = ["/data/landing/transactions"]
OUTPUTS = ["synth_stage.transactions_stg"]

FIELDS = ["txn_id", "account_id", "merchant_id", "txn_ts", "amount",
          "currency_code", "channel", "txn_type", "status"]
MAX_BAD_ROWS = 50000L


def parse(line):
    parts = line.split("|")
    if len(parts) != len(FIELDS):
        return None
    rec = dict(zip(FIELDS, parts))
    try:
        rec["amount"] = float(rec["amount"])
        ts = datetime.strptime(rec["txn_ts"], "%Y-%m-%d %H:%M:%S")
    except ValueError, e:
        return None
    rec["txn_date"] = ts.strftime("%Y-%m-%d")
    rec["txn_ts"] = ts
    return rec


def to_row(rec, batch_id):
    clean = {}
    for k, v in rec.iteritems():
        if isinstance(v, unicode):
            v = v.encode("utf-8").strip()
        clean[k] = v
    clean["batch_id"] = batch_id
    clean["ingest_ts"] = datetime.now()
    return Row(**clean)


def main(load_date, batch_id):
    conf = SparkConf().setAppName("legacy_txn_loader_%s" % load_date)
    sc = SparkContext(conf=conf)
    hc = HiveContext(sc)
    hc.setConf("hive.exec.dynamic.partition", "true")
    hc.setConf("hive.exec.dynamic.partition.mode", "nonstrict")

    path = "/data/landing/transactions/load_date=%s/batch_id=%s" % (load_date, batch_id)
    raw = sc.textFile(path)
    parsed = raw.map(parse).cache()
    bad = parsed.filter(lambda r: r is None).count()
    print "bad rows for %s/%s: %d" % (load_date, batch_id, bad)
    if bad > MAX_BAD_ROWS:
        print >>sys.stderr, "too many bad rows, aborting"
        sys.exit(2)

    rows = parsed.filter(lambda r: r is not None).map(lambda r: to_row(r, batch_id))
    df = hc.createDataFrame(rows)
    df.registerTempTable("txn_batch")
    hc.sql("""
        INSERT OVERWRITE TABLE synth_stage.transactions_stg PARTITION (txn_date, batch_id)
        SELECT txn_id, account_id, merchant_id, txn_ts, CAST(amount AS DECIMAL(18,2)),
               currency_code, channel, txn_type, status, ingest_ts, txn_date, batch_id
        FROM txn_batch
    """)
    print "loaded %d rows" % df.count()
    sc.stop()


if __name__ == "__main__":
    if len(sys.argv) != 3:
        print "usage: legacy_txn_loader.py <load_date> <batch_id>"
        sys.exit(1)
    main(sys.argv[1], sys.argv[2])
