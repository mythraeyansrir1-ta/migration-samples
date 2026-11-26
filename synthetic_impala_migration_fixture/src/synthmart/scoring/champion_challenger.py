"""Champion / challenger traffic split for batch scores."""

import random

from pyspark.sql import functions as F

CHAMPION = "CHAMPION"
CHALLENGER = "CHALLENGER"
DEFAULT_CHALLENGER_SHARE = 0.1


def assign_group(challenger_share=DEFAULT_CHALLENGER_SHARE):
    return CHALLENGER if random.random() < challenger_share else CHAMPION


def assign_groups(df, challenger_share=DEFAULT_CHALLENGER_SHARE, column="assignment_group"):
    return df.withColumn(column, F.when(F.rand() < challenger_share, F.lit(CHALLENGER))
                         .otherwise(F.lit(CHAMPION)))


def pick_score(champion_score, challenger_score, group):
    return challenger_score if group == CHALLENGER and challenger_score is not None else champion_score


def group_summary(df, column="assignment_group"):
    return (df.groupBy(column)
            .agg(F.count("*").alias("customers"), F.avg("score").alias("mean_score"))
            .orderBy(column))
