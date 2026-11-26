"""Load pipe-delimited transaction batches from the landing zone into synth_stage.txn_events_stg.

Batches land as /data/landing/txn_events/load_dt=YYYY-MM-DD/batch_no=bNN/*.psv. The files contain
ragged rows that the CSV reader rejects, so they are parsed as an RDD with sc.textFile.
"""

from decimal import Decimal, InvalidOperation

from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType, StringType, StructField, StructType, TimestampType

from minimart.common import tables as tn
from minimart.common.settings import landing_path
from minimart.common.spark_utils import get_spark, parse_delimited
from minimart.common.sql_io import insert_overwrite, job_args, run_job

JOB_NAME = "load_transactions"
INPUTS = ["/data/landing/txn_events"]
OUTPUTS = [tn.STG_TXN_EVENTS]

FIELDS = ["txn_ref", "acct_no", "merchant_cd", "event_ts", "amt", "ccy", "channel", "txn_kind"]
KNOWN_KINDS = {"PURCHASE", "REFUND", "TRANSFER", "FEE", "INTEREST", "REVERSAL"}
SCHEMA = StructType([StructField(f, StringType()) for f in FIELDS[:4]] +
                    [StructField("amt", DecimalType(18, 2))] +
                    [StructField(f, StringType()) for f in FIELDS[5:]])


def to_record(parts):
    """Validate one parsed row; return a tuple ready for SCHEMA or None."""
    if parts is None or not parts[0] or not parts[1]:
        return None
    try:
        amount = Decimal(parts[4]).quantize(Decimal("0.01"))
    except (InvalidOperation, TypeError):
        return None
    kind = (parts[7] or "").upper()
    if kind not in KNOWN_KINDS:
        return None
    return (parts[0], parts[1], parts[2] or None, parts[3], amount, (parts[5] or "USD").upper(),
            (parts[6] or "UNKNOWN").upper(), kind)


def batch_dirs(spark, load_dt):
    """List batch_no=* directories through the Hadoop FileSystem API (py4j)."""
    jvm = spark._jvm
    fs = jvm.org.apache.hadoop.fs.FileSystem.get(spark._jsc.hadoopConfiguration())
    base = jvm.org.apache.hadoop.fs.Path(landing_path("txn_events", load_dt))
    if not fs.exists(base):
        return []
    return [s.getPath().toString() for s in fs.listStatus(base) if s.isDirectory()]


def parse_batch(sc, path):
    lines = sc.textFile(path).filter(lambda l: not l.startswith("txn_ref|"))
    return lines.map(lambda l: to_record(parse_delimited(l, "|", len(FIELDS))))


def run(spark, run_dt, dry_run=False):
    sc = spark.sparkContext
    frames = []
    for path in batch_dirs(spark, run_dt):
        rdd = parse_batch(sc, path).cache()
        good = rdd.filter(lambda r: r is not None)
        rejected = rdd.filter(lambda r: r is None).count()
        batch_no = path.rstrip("/").split("batch_no=")[-1]
        print("batch %s rejected %d rows" % (batch_no, rejected))
        frames.append(spark.createDataFrame(good, SCHEMA).withColumn("batch_no", F.lit(batch_no)))
        rdd.unpersist()
    if not frames:
        return 0
    df = frames[0]
    for extra in frames[1:]:
        df = df.unionAll(extra)
    staged = (df.withColumn("event_ts", F.to_timestamp("event_ts"))
                .withColumn("txn_dt", F.date_format("event_ts", "yyyy-MM-dd"))
                .withColumn("loaded_at", F.current_timestamp())
                .dropDuplicates(["txn_ref"]))
    insert_overwrite(spark, staged, tn.STG_TXN_EVENTS, dry_run)
    return staged.count()


def main(argv=None):
    args = job_args(argv, __doc__)
    run_job(get_spark(JOB_NAME), JOB_NAME, args.run_dt, run, args.dry_run)


if __name__ == "__main__":
    main()
