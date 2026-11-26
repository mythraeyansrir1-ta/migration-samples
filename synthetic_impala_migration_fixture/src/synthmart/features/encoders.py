"""Categorical encoders for model pipelines (Spark 2.4 ML API).

OneHotEncoderEstimator was renamed OneHotEncoder in Spark 3.0.
"""

from pyspark.ml.feature import OneHotEncoderEstimator, StringIndexer

CATEGORICAL_COLUMNS = ["top_channel", "score_band", "last_application_channel"]


def index_column(name):
    return "%s_idx" % name


def vector_column(name):
    return "%s_ohe" % name


def encoded_column_names(columns=CATEGORICAL_COLUMNS):
    return [vector_column(c) for c in columns]


def build_encoding_stages(columns=CATEGORICAL_COLUMNS):
    indexers = [StringIndexer(inputCol=c, outputCol=index_column(c), handleInvalid="keep") for c in columns]
    encoder = OneHotEncoderEstimator(inputCols=[index_column(c) for c in columns],
                                     outputCols=encoded_column_names(columns),
                                     handleInvalid="keep", dropLast=True)
    return indexers + [encoder]
