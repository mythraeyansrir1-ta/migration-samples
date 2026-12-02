# hive_context_loader.py - loads the reference CSVs into Hive (Spark 1.6 / python 2.7)
# superseded by data_engineering/stage_loads.py; python 2 only.
import sys
import csv

from pyspark import SparkContext
from pyspark.sql import HiveContext, Row

REF_FILES = {
    "branch": ("data/samples/raw_branch_ref.csv", "SYNTH_RAW.raw_branch_ref"),
    "product": ("data/samples/raw_product_ref.csv", "SYNTH_RAW.raw_product_ref"),
}


def read_csv(path):
    rows = []
    fh = open(path, "rb")
    try:
        reader = csv.DictReader(fh)
        for r in reader:
            clean = {}
            for k, v in r.iteritems():
                clean[k.strip().lower()] = v.strip()
            rows.append(clean)
    finally:
        fh.close()
    return rows


def load(hc, sc, name):
    path, table = REF_FILES[name]
    rows = read_csv(path)
    if not rows:
        print "no rows in", path
        return 0
    rdd = sc.parallelize([Row(**r) for r in rows])
    df = hc.createDataFrame(rdd)
    df.registerTempTable("tmp_" + name)
    hc.sql("INSERT OVERWRITE TABLE %s SELECT * FROM tmp_%s" % (table, name))
    print "loaded %d rows into %s" % (len(rows), table)
    return len(rows)


def main():
    sc = SparkContext(appName="hive_context_loader")
    hc = HiveContext(sc)
    hc.setConf("hive.exec.dynamic.partition.mode", "nonstrict")
    names = sys.argv[1:] or REF_FILES.keys()
    total = 0
    for name in names:
        if not REF_FILES.has_key(name):
            print "unknown ref file", name
            continue
        try:
            total += load(hc, sc, name)
        except Exception, e:
            print "load failed for %s: %s" % (name, e)
    print "total rows", total
    sc.stop()


if __name__ == "__main__":
    main()
