"""Original (2017) transaction loader, Python 2.7 / Spark 1.6 style.

Still scheduled for replaying old batches from the edge node with python2.7. Superseded by
minimart.ingestion.load_transactions but kept until the replay runbook is rewritten.
"""
import sys
import datetime

from pyspark import SparkContext, SparkConf
from pyspark.sql import HiveContext

INPUTS = ["/data/landing/txn_events"]
OUTPUTS = ["synth_stage.txn_events_stg"]

KIND_MAP = {'P': 'PURCHASE', 'R': 'REFUND', 'T': 'TRANSFER', 'F': 'FEE'}


def parse(line):
    parts = line.split('|')
    if len(parts) <> 8:
        return None
    kind = KIND_MAP.get(parts[7], parts[7])
    return (unicode(parts[0]), parts[1], parts[2], parts[3], float(parts[4]), parts[5], parts[6], kind)


def main(load_dt, batch_no):
    sc = SparkContext(conf=SparkConf().setAppName("old_txn_job_%s" % load_dt))
    sqlContext = HiveContext(sc)
    sqlContext.setConf("hive.exec.dynamic.partition.mode", "nonstrict")
    path = "/data/landing/txn_events/load_dt=%s/batch_no=%s" % (load_dt, batch_no)
    rows = sc.textFile(path).map(parse).filter(lambda r: r is not None)
    counts = rows.map(lambda r: (r[7], 1)).reduceByKey(lambda a, b: a + b).collectAsMap()
    for kind, n in counts.iteritems():
        print "%-10s %d" % (kind, n)
    df = sqlContext.createDataFrame(rows, ["txn_ref", "acct_no", "merchant_cd", "event_ts", "amt",
                                           "ccy", "channel", "txn_kind"])
    df.registerTempTable("txn_batch")
    try:
        sqlContext.sql("""
            INSERT OVERWRITE TABLE synth_stage.txn_events_stg PARTITION (txn_dt, batch_no)
            SELECT txn_ref, acct_no, merchant_cd, CAST(event_ts AS TIMESTAMP), CAST(amt AS DECIMAL(18,2)),
                   ccy, channel, txn_kind, current_timestamp(), substr(event_ts, 1, 10), '%s'
            FROM txn_batch""" % batch_no)
    except Exception, e:
        print >>sys.stderr, "load failed: %s" % e
        sys.exit(1)
    for i in xrange(3):
        print "retry slot %d unused" % i
    print "done at", datetime.datetime.now()


if __name__ == '__main__':
    if len(sys.argv) < 3:
        print "usage: old_txn_job.py LOAD_DT BATCH_NO"
        sys.exit(2)
    main(sys.argv[1], sys.argv[2])
