"""Legacy customer merge (Python 2.7, SQLContext era).

Merged the staged customer feed into the customer dimension by full rebuild:
every run rewrote synth_core.dim_customer from scratch, assigning surrogate
keys with zipWithIndex. Replaced by data_engineering.build_dim_customer.
"""
import string
import sys

from pyspark import SparkContext
from pyspark.sql import SQLContext, HiveContext

INPUTS = ["synth_stage.customers_stg", "synth_core.dim_customer"]
OUTPUTS = ["synth_core.dim_customer"]

KEY_OFFSET = 1000000L


def clean_name(first, last):
    full = u"%s %s" % (first or u"", last or u"")
    allowed = string.letters + " -'"
    return "".join(ch for ch in full if ch in allowed).strip().title()


def latest_by_customer(rows):
    best = {}
    for r in rows:
        if not best.has_key(r.customer_id) or r.ingest_ts > best[r.customer_id].ingest_ts:
            best[r.customer_id] = r
    return best.values()


def main(load_date):
    sc = SparkContext(appName="legacy_customer_merge")
    sqlContext = SQLContext(sc)
    hc = HiveContext(sc)

    stg = hc.sql("SELECT * FROM synth_stage.customers_stg WHERE load_date = '%s'" % load_date)
    current = hc.table("synth_core.dim_customer").filter("is_current = true")
    max_sk = current.agg({"customer_sk": "max"}).collect()[0][0] or KEY_OFFSET

    grouped = stg.rdd.keyBy(lambda r: r.customer_id).groupByKey()
    latest = grouped.flatMap(lambda kv: latest_by_customer(kv[1]))
    keyed = latest.zipWithIndex().map(lambda (r, i): (long(max_sk) + i + 1, r))

    out = keyed.map(lambda (sk, r): (sk, r.customer_id, clean_name(r.first_name, r.last_name),
                                     r.birth_year, r.email_masked,
                                     r.phone_numbers[0] if r.phone_numbers else None,
                                     r.address, r.segment, load_date, "9999-12-31", True,
                                     r.record_hash))
    df = sqlContext.createDataFrame(out, current.schema)
    for i in xrange(3):
        if df.count() > 0:
            break
        print "empty merge result, retry %d" % i
    df.write.mode("overwrite").saveAsTable("synth_core.dim_customer")
    print "dim_customer rebuilt for", load_date


if __name__ == "__main__":
    main(sys.argv[1])
