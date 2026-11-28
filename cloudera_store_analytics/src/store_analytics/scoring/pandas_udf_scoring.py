"""
Executor-side scoring helpers.

The models are plain Python objects (``TreeEnsembleModel``, ``LinearScoringModel``) that are
broadcast once and evaluated row by row inside UDFs:

* :func:`make_margin_udf` - scalar pandas UDF (Arrow) returning the raw model output; this is
  the hot path (40M customers x 450 trees for churn) and Arrow batches cut the
  serialization cost roughly in half compared with a row UDF on CDH 6.3.
* :func:`make_drivers_udf` - row UDF returning ``ARRAY<STRUCT<feature, contribution>>``;
  Spark 2.4 scalar pandas UDFs cannot return nested types.
* :func:`make_class_probability_udf` - row UDF returning ``MAP<STRING, DOUBLE>`` per class.
* :func:`score_with_rdd` - ``mapPartitions`` fallback when ``scoring.use_arrow`` is false
  (executors of the old ``root.synthmart.reporting`` nodes lack pyarrow 0.15).

:func:`score_pandas` is the same computation on a pandas frame; the notebooks and the unit
tests use it to reproduce job scores without Spark.
"""
import logging
import math

LOG = logging.getLogger(__name__)

DEFAULT_ARROW_BATCH = 10000


def _clean(value):
    """pandas/NumPy scalars -> float or None (NaN means missing for the models)."""
    if value is None:
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return None if math.isnan(number) else number


def session_of(df, spark=None):
    """SparkSession of a DataFrame (``df.sql_ctx.sparkSession`` on Spark 2.4)."""
    if spark is not None:
        return spark
    session = getattr(df, "sparkSession", None)
    if session is not None:
        return session
    return df.sql_ctx.sparkSession


def rows_from_pandas(pdf, feature_cols):
    """Feature matrix as a list of lists, NaN/None -> None."""
    columns = [pdf[c].tolist() for c in feature_cols]
    return [[_clean(v) for v in row] for row in zip(*columns)] if columns else []


def score_pandas(pdf, model, feature_cols, calibration=None, n_drivers=0):
    """Score a pandas frame; returns a copy with ``margin``, ``score`` (and ``top_drivers``)."""
    import pandas as pd
    from store_analytics.scoring.score_postprocess import calibrate, top_drivers
    out = pdf.copy()
    rows = rows_from_pandas(pdf, feature_cols)
    margins = [model.predict_margin(row) for row in rows]
    out["margin"] = pd.Series(margins, index=pdf.index, dtype="float64")
    out["score"] = [calibrate(m, calibration) for m in margins]
    if n_drivers:
        names = list(model.features)
        drivers = []
        for row in rows:
            _, contrib = model.contributions(row)
            drivers.append(top_drivers(names, contrib, n=n_drivers))
        out["top_drivers"] = drivers
    return out


def arrow_enabled(config):
    if config is None:
        return True
    return config.get_bool("scoring.use_arrow", True)


def configure_arrow(spark, config=None):
    """Arrow settings for pandas UDFs (batch size from ``scoring.arrow_batch_size``)."""
    batch = DEFAULT_ARROW_BATCH
    if config is not None:
        batch = config.get_int("scoring.arrow_batch_size", DEFAULT_ARROW_BATCH)
    spark.conf.set("spark.sql.execution.arrow.maxRecordsPerBatch", str(batch))
    return batch


def make_margin_udf(broadcast_model, n_features):
    """Scalar pandas UDF ``margin(f1, ..., fn) -> DOUBLE`` over a broadcast model.

    Called as ``udf(*[F.col(c) for c in features])``; the columns arrive as one pandas
    Series each, in model feature order.
    """
    from pyspark.sql.functions import pandas_udf, PandasUDFType
    from pyspark.sql.types import DoubleType

    def margin(*series):
        import pandas as pd
        if len(series) != n_features:
            raise ValueError("expected %d feature columns, got %d" % (n_features, len(series)))
        model = broadcast_model.value
        columns = [s.tolist() for s in series]
        values = [model.predict_margin([_clean(v) for v in row]) for row in zip(*columns)]
        return pd.Series(values, dtype="float64")

    return pandas_udf(margin, DoubleType(), PandasUDFType.SCALAR)


def make_margin_row_udf(broadcast_model):
    """Row UDF twin of :func:`make_margin_udf` (no Arrow)."""
    from pyspark.sql.functions import udf
    from pyspark.sql.types import DoubleType

    def margin(*values):
        return float(broadcast_model.value.predict_margin([_clean(v) for v in values]))

    return udf(margin, DoubleType())


def driver_type():
    from pyspark.sql.types import ArrayType, DoubleType, StringType, StructField, StructType
    return ArrayType(StructType([StructField("feature", StringType(), True),
                                 StructField("contribution", DoubleType(), True)]))


def make_drivers_udf(broadcast_model, n_drivers):
    """Row UDF ``drivers(f1, ..., fn) -> ARRAY<STRUCT<feature, contribution>>``."""
    from pyspark.sql.functions import udf
    from store_analytics.scoring.score_postprocess import top_drivers

    def drivers(*values):
        model = broadcast_model.value
        _, contrib = model.contributions([_clean(v) for v in values])
        return [(name, value) for name, value in top_drivers(model.features, contrib, n=n_drivers)]

    return udf(drivers, driver_type())


def make_class_probability_udf(broadcast_model):
    """Row UDF ``probs(f1, ..., fn) -> MAP<class, probability>`` for coefficient models."""
    from pyspark.sql.functions import udf
    from pyspark.sql.types import DoubleType, MapType, StringType

    def probabilities(*values):
        model = broadcast_model.value
        result = model.predict_proba([_clean(v) for v in values])
        return dict((str(k), float(v)) for k, v in result.items())

    return udf(probabilities, MapType(StringType(), DoubleType()))


def score_with_rdd(df, model, feature_cols, key_cols, spark=None):
    """``mapPartitions`` scoring: returns ``key_cols + [margin]`` as a DataFrame."""
    from pyspark.sql.types import DoubleType, StructField, StructType
    spark = session_of(df, spark)
    broadcast = spark.sparkContext.broadcast(model)
    keys = list(key_cols)
    features = list(feature_cols)

    def score_partition(rows):
        local_model = broadcast.value
        for row in rows:
            values = [_clean(row[c]) for c in features]
            yield tuple(row[k] for k in keys) + (float(local_model.predict_margin(values)),)

    key_fields = [df.schema[k] for k in keys]
    schema = StructType(key_fields + [StructField("margin", DoubleType(), True)])
    scored = df.select(*(keys + features)).rdd.mapPartitions(score_partition)
    return spark.createDataFrame(scored, schema)


def add_margin_column(df, model, feature_cols, config=None, spark=None, out_col="margin"):
    """Add ``out_col`` with the raw model output using Arrow when enabled, else a row UDF."""
    from pyspark.sql import functions as F
    spark = session_of(df, spark)
    broadcast = spark.sparkContext.broadcast(model)
    columns = [F.col(c) for c in feature_cols]
    if arrow_enabled(config):
        configure_arrow(spark, config)
        scorer = make_margin_udf(broadcast, len(feature_cols))
    else:
        LOG.info("scoring.use_arrow is off; using a row UDF for %d features", len(feature_cols))
        scorer = make_margin_row_udf(broadcast)
    return df.withColumn(out_col, scorer(*columns)), broadcast


def add_drivers_column(df, model, feature_cols, n_drivers, spark=None, broadcast=None, out_col="top_drivers"):
    from pyspark.sql import functions as F
    spark = session_of(df, spark)
    broadcast = broadcast or spark.sparkContext.broadcast(model)
    if not n_drivers:
        return df.withColumn(out_col, F.lit(None).cast(driver_type()))
    return df.withColumn(out_col, make_drivers_udf(broadcast, n_drivers)(*[F.col(c) for c in feature_cols]))


def batches(iterable, size):
    """Yield lists of at most ``size`` items (driver-side chunking for samples)."""
    if size <= 0:
        raise ValueError("batch size must be positive")
    chunk = []
    for item in iterable:
        chunk.append(item)
        if len(chunk) == size:
            yield chunk
            chunk = []
    if chunk:
        yield chunk
