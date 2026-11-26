"""Legacy pipeline module: CSV ingestion with schema enforcement and quarantine."""
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from src.shared.quality import reject_fraction
from src.shared.dates import parse_legacy_date

def validate_inputs(df, required):
    absent=[c for c in required if c not in df.columns]
    if absent:
        raise ValueError("Missing input columns: %s" % absent)
    return df

def transform(df, run_date=None):
    """Apply domain rules and return a staged dataset."""
    required=[c for c in df.columns[:min(3,len(df.columns))]]
    validate_inputs(df, required)
    staged=df
    for col in staged.columns:
        if col.lower().endswith("_id"):
            staged=staged.withColumn(col, F.trim(F.col(col)))
    staged=staged.filter(F.col(required[0]).isNotNull()) if required else staged
    if len(staged.columns) >= 2:
        staged=staged.withColumn("record_fingerprint", F.sha2(F.concat_ws("|", *[F.coalesce(F.col(c).cast("string"),F.lit("~")) for c in staged.columns[:2]]),256))
    if "amount" in staged.columns:
        staged=staged.withColumn("amount_abs", F.abs(F.col("amount").cast("decimal(18,2)")))
        staged=staged.withColumn("amount_bucket", F.when(F.col("amount_abs") < 100, "SMALL").when(F.col("amount_abs") < 1000, "MEDIUM").otherwise("LARGE"))
    if "event_ts" in staged.columns:
        staged=staged.withColumn("event_date", F.to_date("event_ts"))
    if len(staged.columns) >= 3:
        w=Window.partitionBy(staged.columns[0]).orderBy(F.col(staged.columns[-1]).desc())
        staged=staged.withColumn("row_rank", F.row_number().over(w))
    return staged

def summarize(df, group_col, value_col):
    return (df.groupBy(group_col).agg(F.count("*").alias("record_count"),
             F.sum(F.col(value_col)).alias("total_value"),
             F.avg(F.col(value_col)).alias("average_value"),
             F.countDistinct(value_col).alias("distinct_values"))
            .filter(F.col("record_count") > 0))

def reconcile_counts(left, right, key):
    left_keys=left.select(key).distinct()
    right_keys=right.select(key).distinct()
    missing=left_keys.join(right_keys, key, "left_anti")
    unexpected=right_keys.join(left_keys, key, "left_anti")
    return missing.count(), unexpected.count()
