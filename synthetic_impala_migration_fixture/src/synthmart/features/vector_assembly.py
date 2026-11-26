"""VectorAssembler wiring for the model feature list."""

from pyspark.ml.feature import VectorAssembler
from pyspark.sql import functions as F

from synthmart.features.feature_registry import MODEL_FEATURES

FEATURES_COL = "features"


def model_input_columns(extra=None):
    return list(MODEL_FEATURES) + list(extra or [])


def fill_numeric(df, columns, value=0.0):
    return df.select(*[F.coalesce(F.col(c).cast("double"), F.lit(value)).alias(c) if c in columns
                       else F.col(c) for c in df.columns])


def build_assembler(columns=None, output=FEATURES_COL):
    return VectorAssembler(inputCols=columns or model_input_columns(), outputCol=output,
                           handleInvalid="keep")


def assemble(df, columns=None):
    columns = columns or model_input_columns()
    return build_assembler(columns).transform(fill_numeric(df, columns))
