"""Stage credit applications from Avro landing files.

The landing folder is read with the external spark-avro package
(``com.databricks.spark.avro``) shipped via --packages on the CDH6 cluster.
If that package is not on the classpath the Hive raw table is used instead.
"""

from pyspark.sql import functions as F

from synthmart.common import table_names as tn
from synthmart.common.dataframe_utils import add_ingest_columns, dedupe_latest
from synthmart.common.hive_utils import insert_overwrite
from synthmart.common.job_base import run_job
from synthmart.common.logging_utils import get_logger
from synthmart.common.paths import landing_path

JOB_NAME = "ingest_applications"
INPUTS = ["/data/landing/applications", tn.RAW_APPLICATIONS]
OUTPUTS = [tn.STG_APPLICATIONS]

AVRO_FORMAT = "com.databricks.spark.avro"
LOG = get_logger(__name__)


def read_applications(spark, run_date, use_table=False):
    if not use_table:
        try:
            return spark.read.format(AVRO_FORMAT).load(landing_path("applications", run_date))
        except Exception as err:  # AnalysisException when the package is missing
            LOG.warning("avro reader unavailable (%s); falling back to %s", err, tn.RAW_APPLICATIONS)
    return spark.table(tn.RAW_APPLICATIONS).where(F.col("load_date") == run_date).drop("load_date")


def normalize_attributes(df):
    """Upper-case map keys so downstream features can rely on a fixed vocabulary."""
    return df.withColumn("attributes", F.expr("map_from_entries(transform(map_keys(attributes), "
                                              "k -> struct(upper(k), attributes[k])))"))


def transform(raw_df, run_date):
    df = (raw_df
          .withColumn("requested_amount", F.col("requested_amount").cast("decimal(18,2)"))
          .withColumn("submitted_ts", F.to_timestamp("submitted_ts"))
          .withColumn("decision_ts", F.to_timestamp("decision_ts"))
          .withColumn("decision", F.upper(F.coalesce(F.col("decision"), F.lit("REFERRED"))))
          .withColumn("channel", F.upper("channel"))
          .withColumn("load_date", F.lit(run_date)))
    df = normalize_attributes(df)
    return add_ingest_columns(dedupe_latest(df, ["application_id"], "decision_ts"))


def run(spark, run_date, dry_run=False):
    staged = transform(read_applications(spark, run_date), run_date)
    insert_overwrite(spark, staged, tn.STG_APPLICATIONS, dry_run=dry_run)
    return None if dry_run else staged.count()


if __name__ == "__main__":
    run_job(JOB_NAME, run, __doc__)
