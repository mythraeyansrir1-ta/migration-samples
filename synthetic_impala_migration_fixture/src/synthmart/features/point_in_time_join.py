"""Point-in-time joins: attach the latest feature snapshot at or before an event.

Used to build training sets without leaking future feature values.
"""

import bisect

from pyspark.sql import Window
from pyspark.sql import functions as F


def pick_feature_date(event_date, available_dates, max_staleness_days=None):
    """Pure helper mirroring the Spark logic for a single event (ISO strings)."""
    dates = sorted(available_dates)
    idx = bisect.bisect_right(dates, event_date)
    if idx == 0:
        return None
    chosen = dates[idx - 1]
    if max_staleness_days is not None:
        from synthmart.common.date_utils import parse_date
        if (parse_date(event_date) - parse_date(chosen)).days > max_staleness_days:
            return None
    return chosen


def point_in_time_join(events, features, key="customer_sk", event_date_col="event_date",
                       feature_date_col="feature_date", max_staleness_days=None):
    f = features.withColumnRenamed(key, "_pit_key")
    cond = (events[key] == f["_pit_key"]) & (f[feature_date_col] <= events[event_date_col])
    if max_staleness_days is not None:
        cond = cond & (F.datediff(F.to_date(events[event_date_col]),
                                  F.to_date(f[feature_date_col])) <= max_staleness_days)
    joined = events.join(f, cond, "left")
    w = Window.partitionBy(*[events[c] for c in events.columns]).orderBy(F.col(feature_date_col).desc_nulls_last())
    return (joined.withColumn("_pit_rn", F.row_number().over(w))
            .filter("_pit_rn = 1").drop("_pit_rn", "_pit_key"))
