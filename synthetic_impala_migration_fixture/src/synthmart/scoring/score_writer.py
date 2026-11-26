"""Shape and write batch scores into synth_features.model_scores."""

from pyspark.sql import functions as F

from synthmart.common import table_names as tn
from synthmart.common.catalog_columns import column_names
from synthmart.common.hive_utils import insert_overwrite
from synthmart.scoring.score_bands import band_column


def out_of_range(scores):
    """Scores that are not probabilities (pure)."""
    return [s for s in scores if s is None or s < 0.0 or s > 1.0]


def prepare_scores(df, model_name, model_version, score_date, score_col="score"):
    out = (df.withColumn("score", F.col(score_col).cast("double"))
             .withColumn("score_band", band_column("score"))
             .withColumn("model_version", F.lit(model_version))
             .withColumn("scored_ts", F.current_timestamp())
             .withColumn("score_date", F.lit(score_date))
             .withColumn("model_name", F.lit(model_name)))
    if "assignment_group" not in out.columns:
        out = out.withColumn("assignment_group", F.lit("CHAMPION"))
    return out.select(*column_names(tn.FEAT_MODEL_SCORES))


def write_scores(spark, df, dry_run=False):
    return insert_overwrite(spark, df, tn.FEAT_MODEL_SCORES, dry_run=dry_run)
