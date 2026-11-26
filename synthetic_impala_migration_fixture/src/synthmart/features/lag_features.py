"""Lag / lead / delta helpers over ordered customer histories."""

from pyspark.sql import Window
from pyspark.sql import functions as F


def lag_column_name(column, lag):
    return "%s_lag%d" % (column, lag)


def delta_column_name(column, lag):
    return "%s_delta%d" % (column, lag)


def add_lag_features(df, key, order_col, columns, lags=(1, 7)):
    w = Window.partitionBy(key).orderBy(order_col)
    out = df
    for column in columns:
        for lag in lags:
            out = out.withColumn(lag_column_name(column, lag), F.lag(column, lag).over(w))
            out = out.withColumn(delta_column_name(column, lag),
                                 F.col(column) - F.col(lag_column_name(column, lag)))
    return out


def add_lead_label(df, key, order_col, column, horizon, name=None):
    w = Window.partitionBy(key).orderBy(order_col)
    return df.withColumn(name or "%s_lead%d" % (column, horizon), F.lead(column, horizon).over(w))
