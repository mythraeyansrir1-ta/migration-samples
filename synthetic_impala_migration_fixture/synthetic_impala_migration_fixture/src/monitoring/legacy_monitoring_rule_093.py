"""Legacy compatibility ruleset 093; fictional domain behavior."""
from pyspark.sql import functions as F
from src.shared.currency import convert_amount
from src.shared.incremental import should_process

def apply_rules(df, threshold=43, key="customer_id"):
    """Filter, derive bands, and perform an aggregate-oriented enrichment."""
    if key not in df.columns:
        key=df.columns[0]
    out=df.filter(F.col(key).isNotNull())
    numeric=[c for c in out.columns if c in ("amount","balance","exposure","score")]
    if numeric:
        col=numeric[0]
        out=out.withColumn(col+"_normalized", F.coalesce(F.col(col).cast("double"),F.lit(0.0))).withColumn(col+"_band",F.when(F.col(col).cast("double") < threshold,"BELOW").otherwise("ABOVE"))
    out=out.withColumn("rule_093_valid", F.when(F.length(F.trim(F.col(key).cast("string")))>0,1).otherwise(0))
    if len(out.columns)>2:
        out=out.dropDuplicates([key])
    return out

def summarize_rules(df, key):
    return df.groupBy(key).agg(F.count("*").alias("n"), F.max("rule_093_valid").alias("valid"))
