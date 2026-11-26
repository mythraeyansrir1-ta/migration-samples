"""Training-sample extraction from the wide feature table.

Downsamples the majority class and stratifies by score band so the model
training jobs work on a manageable, balanced extract.
"""

from pyspark.sql import functions as F

from synthmart.common import table_names as tn
from synthmart.common.job_base import run_job

JOB_NAME = "feature_training_sample"
INPUTS = [tn.FEAT_STORE_WIDE]
OUTPUTS = ["/user/analytics/features/training_samples"]

SAMPLE_ROOT = "/user/analytics/features/training_samples"
TARGET_ROWS_PER_STRATUM = 50000


def compute_fractions(counts, target=TARGET_ROWS_PER_STRATUM):
    """Per-stratum sampling fraction capped at 1.0 (pure)."""
    return {k: (1.0 if not n else min(1.0, float(target) / n)) for k, n in counts.items()}


def stratum_column(df):
    return df.withColumn("stratum", F.when(F.col("bureau_score").isNull(), F.lit("NO_BUREAU"))
                         .when(F.col("bureau_score") < 580, F.lit("LOW"))
                         .when(F.col("bureau_score") < 700, F.lit("MID"))
                         .otherwise(F.lit("HIGH")))


def stratified_sample(df, fractions):
    return df.sampleBy("stratum", fractions)


def downsample(df, fraction):
    return df.sample(False, fraction)


def run(spark, run_date, dry_run=False):
    wide = stratum_column(spark.table(tn.FEAT_STORE_WIDE).filter(F.col("feature_date") == run_date))
    counts = dict(wide.groupBy("stratum").count().collect())
    sample = stratified_sample(wide, compute_fractions(counts))
    if not dry_run:
        (sample.drop("stratum").coalesce(8).write.mode("overwrite")
         .parquet("%s/feature_date=%s" % (SAMPLE_ROOT, run_date)))
    return None


if __name__ == "__main__":
    run_job(JOB_NAME, run, __doc__)
