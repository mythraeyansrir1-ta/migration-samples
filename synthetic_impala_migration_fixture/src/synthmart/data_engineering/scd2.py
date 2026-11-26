"""Generic type-2 slowly changing dimension merge.

The existing dimension (all versions) is compared with today's incoming
snapshot on ``record_hash``:

    NEW        key only in incoming   -> insert version
    CHANGED    hash differs           -> close current version, insert new one
    UNCHANGED  hash equal             -> keep
    MISSING    key only in dimension  -> keep (no deletes from source extracts)
"""

from pyspark.sql import Window
from pyspark.sql import functions as F

from synthmart.common.paths import checkpoint_path

HIGH_DATE = "9999-12-31"


def change_type(current_hash, incoming_hash):
    if current_hash is None and incoming_hash is None:
        raise ValueError("both hashes missing")
    if current_hash is None:
        return "NEW"
    if incoming_hash is None:
        return "MISSING"
    return "UNCHANGED" if current_hash == incoming_hash else "CHANGED"


def _status(key_col, hash_col):
    return (F.when(F.col("c." + key_col).isNull(), "NEW")
             .when(F.col("i." + key_col).isNull(), "MISSING")
             .when(F.col("c." + hash_col) == F.col("i." + hash_col), "UNCHANGED")
             .otherwise("CHANGED"))


def apply_scd2(existing, incoming, key_col, sk_col, run_date, hash_col="record_hash"):
    """Return the full new dimension (history + current) with ``existing``'s columns."""
    cols = existing.columns
    run_day = F.to_date(F.lit(run_date))
    current = existing.filter(F.col("is_current")).alias("c")
    history = existing.filter(~F.col("is_current"))
    joined = current.join(incoming.alias("i"), F.col("c." + key_col) == F.col("i." + key_col), "full_outer")
    joined = joined.withColumn("_status", _status(key_col, hash_col)).cache()

    kept = joined.filter(F.col("_status").isin("UNCHANGED", "MISSING")).select("c.*")
    closed = (joined.filter(F.col("_status") == "CHANGED").select("c.*")
              .withColumn("effective_to", F.date_sub(run_day, 1))
              .withColumn("is_current", F.lit(False)))

    max_sk = existing.agg(F.max(sk_col)).collect()[0][0] or 0
    new_versions = (joined.filter(F.col("_status").isin("NEW", "CHANGED")).select("i.*")
                    .withColumn(sk_col, (F.row_number().over(Window.orderBy(key_col)) + F.lit(max_sk)).cast("bigint"))
                    .withColumn("effective_from", run_day)
                    .withColumn("effective_to", F.to_date(F.lit(HIGH_DATE)))
                    .withColumn("is_current", F.lit(True)))
    return (history.select(cols)
            .unionByName(kept.select(cols))
            .unionByName(closed.select(cols))
            .unionByName(new_versions.select(cols)))


def materialize(spark, df, job_name):
    """Break lineage before overwriting a table the plan also reads from.

    Spark refuses INSERT OVERWRITE into a table that is read in the same plan,
    so the result is written to a checkpoint folder on HDFS and read back.
    """
    path = checkpoint_path(job_name)
    df.write.mode("overwrite").parquet(path)
    return spark.read.parquet(path)
