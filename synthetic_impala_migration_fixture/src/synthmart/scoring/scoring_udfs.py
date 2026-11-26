"""Vectorised (pandas) UDFs for score post-processing, Spark 2.4 style.

PandasUDFType was deprecated in Spark 3.0 in favour of Python type hints.
"""

import numpy as np
import pandas as pd
from pyspark.sql.functions import PandasUDFType, pandas_udf
from pyspark.sql.types import DoubleType, LongType, StringType, StructField, StructType

# DataType objects rather than DDL strings: DDL parsing needs a live SparkContext at import.
NORMALIZED_SCHEMA = StructType([
    StructField("customer_sk", LongType()),
    StructField("segment", StringType()),
    StructField("score", DoubleType()),
    StructField("score_pct", DoubleType()),
])


def logistic_series(z):
    return 1.0 / (1.0 + np.exp(-np.clip(z, -50, 50)))


def percentile_within_group(pdf):
    out = pdf.copy()
    out["score_pct"] = out["score"].rank(pct=True, method="average")
    return out[["customer_sk", "segment", "score", "score_pct"]]


@pandas_udf(DoubleType(), PandasUDFType.SCALAR)
def logistic_udf(z):
    return pd.Series(logistic_series(z.values))


@pandas_udf(NORMALIZED_SCHEMA, PandasUDFType.GROUPED_MAP)
def percentile_by_segment(pdf):
    return percentile_within_group(pdf)


def add_segment_percentiles(df):
    return df.groupby("segment").apply(percentile_by_segment)
