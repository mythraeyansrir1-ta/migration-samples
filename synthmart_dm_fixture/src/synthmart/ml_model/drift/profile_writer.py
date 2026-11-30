# Writes per-feature drift profiles for the attrition model input.
# whylogs is used when it is installed (edge node image >= 2025.03); otherwise the stats are
# computed with mapPartitions and merged by ProfileCollector (plain python, NOT a Spark object).
import os
import sys
import json
import math
import time

import pyspark.sql.functions as F
from pyspark.sql import DataFrame as DF, SparkSession

from synthmart.ml_model import config
from synthmart.ml_model.Utils.session_init import session_init
from synthmart.ml_model.Utils.dates import to_period
from synthmart.ml_model.drift.drift_constants import (
    DRIFT_TABLE,
    MODEL_NM,
    PROFILE_VERSION,
    LOCAL_PROFILE_DIR,
    FEATURE_GROUPS,
    STAT_KEYS,
)
from lakeio.io import write_hive_table_from_schema

try:
    import whylogs as why
except ImportError:
    why = None


class ProfileCollector(object):
    """Merges partial per-feature stats coming back from the executors.

    collect() and persist() here are plain python methods: collect() folds partial dicts into
    the running totals, persist() writes the merged profile to a local json file.
    """

    def __init__(self, group, features):
        self.group = group
        self.features = list(features)
        self.stats = {f: {"count": 0, "nulls": 0, "sum": 0.0, "sumsq": 0.0, "min": None, "max": None}
                      for f in self.features}
        self.n_parts = 0

    def collect(self, partials):
        for part in partials:
            self.n_parts += 1
            for f, s in part.items():
                t = self.stats.setdefault(f, {"count": 0, "nulls": 0, "sum": 0.0, "sumsq": 0.0, "min": None, "max": None})
                t["count"] += s["count"]
                t["nulls"] += s["nulls"]
                t["sum"] += s["sum"]
                t["sumsq"] += s["sumsq"]
                if s["min"] is not None:
                    t["min"] = s["min"] if t["min"] is None else min(t["min"], s["min"])
                if s["max"] is not None:
                    t["max"] = s["max"] if t["max"] is None else max(t["max"], s["max"])
        return self

    def profile(self, f):
        s = self.stats[f]
        n = s["count"]
        mean = s["sum"] / n if n else None
        var = (s["sumsq"] / n - mean * mean) if n else None
        return {
            "version": PROFILE_VERSION,
            "count": n,
            "null_rate": s["nulls"] / float(n + s["nulls"]) if (n + s["nulls"]) else None,
            "mean": mean,
            "std": math.sqrt(var) if var is not None and var > 0 else 0.0,
            "min": s["min"],
            "max": s["max"],
        }

    def persist(self, out_dir=LOCAL_PROFILE_DIR, run_date=None):
        if not os.path.exists(out_dir):
            os.makedirs(out_dir)
        path = os.path.join(out_dir, "profile_%s_%s.json" % (self.group, run_date or "latest"))
        with open(path, "w") as fh:
            json.dump({f: self.profile(f) for f in self.features}, fh, indent=1)
        return path


def partition_stats(features):
    # returns a function for mapPartitions; runs on the executors
    def _fn(rows):
        acc = {f: {"count": 0, "nulls": 0, "sum": 0.0, "sumsq": 0.0, "min": None, "max": None} for f in features}
        for r in rows:
            for f in features:
                v = r[f]
                s = acc[f]
                if v is None:
                    s["nulls"] += 1
                    continue
                v = float(v)
                s["count"] += 1
                s["sum"] += v
                s["sumsq"] += v * v
                s["min"] = v if s["min"] is None else min(s["min"], v)
                s["max"] = v if s["max"] is None else max(s["max"], v)
        yield acc
    return _fn


def read_input(spark, period):
    cols = sorted(set(sum(FEATURE_GROUPS.values(), [])))
    q = "SELECT " + ", ".join(cols) + " FROM SYNTH_FEATURES.ftr_model_input WHERE period = '" + period + "'"
    return spark.sql(q)


def whylogs_profile(df, features):
    # whylogs works on pandas; only a sample is profiled
    pdf = df.select(*features).sample(False, 0.05, seed=config.SEED).toPandas()
    res = why.log(pdf).view().to_pandas()
    out = {}
    for f in features:
        if f in res.index:
            out[f] = {k: (None if v != v else v) for k, v in res.loc[f].to_dict().items()}
    return out


def quantile_sketch(df, features, probs=(0.01, 0.05, 0.25, 0.5, 0.75, 0.95, 0.99)):
    # approximate quantiles, added to the profile json as "q" (v2 profiles only)
    out = {}
    qs = df.approxQuantile(list(features), list(probs), 0.005)
    for f, vals in zip(features, qs):
        out[f] = dict(zip(["p%02d" % int(p * 100) for p in probs], vals))
    return out


def merge_quantiles(profiles, sketch):
    for f, q in sketch.items():
        if f in profiles and isinstance(profiles[f], dict):
            profiles[f]["q"] = q
    return profiles


def profile_size_check(out_rows, max_bytes=60000):
    # the hive column is a string; impala truncates very long values in the BI tool
    big = [(f, len(p)) for (_, f, p, _) in out_rows if len(p) > max_bytes]
    for f, n in big:
        print("WARN profile for %s is %d bytes" % (f, n))
    return big


def main(spark: SparkSession, run_date=None):

    run_date = run_date or config.run_date
    period = to_period(run_date)
    t0 = time.time()

    df = read_input(spark, period).cache()
    print("rows profiled:", df.count())

    out_rows = []
    group_stats = []
    for group, feats in FEATURE_GROUPS.items():
        if why is not None:
            profiles = whylogs_profile(df, feats)
        else:
            partials = df.select(*feats).rdd.mapPartitions(partition_stats(feats)).collect()
            collector = ProfileCollector(group, feats)
            collector.collect(partials)
            local = collector.persist(run_date=run_date)
            print("local profile ->", local)
            profiles = {f: collector.profile(f) for f in feats}
            group_stats.append(collector.stats)
        try:
            profiles = merge_quantiles(profiles, quantile_sketch(df, feats))
        except Exception as e:
            print("quantile sketch failed for", group, e)
        for f, prof in profiles.items():
            out_rows.append((MODEL_NM, f, json.dumps(prof, default=str), run_date))

    # one combined collector for the run log (all groups together)
    everything = ProfileCollector("all", [f for feats in FEATURE_GROUPS.values() for f in feats])
    everything.collect(group_stats)
    print("features in combined profile:", len(everything.stats), "partials merged:", everything.n_parts)
    profile_size_check(out_rows)

    out = spark.createDataFrame(out_rows, "model_nm string, feature_nm string, profile_json string, run_date string")
    write_hive_table_from_schema(spark, out, DRIFT_TABLE, mode="overwrite")
    print("profiles written:", len(out_rows), "in %.1fs" % (time.time() - t0))

    df.unpersist()
    return out


if __name__ == "__main__":
    spark = session_init()
    main(spark, sys.argv[1] if len(sys.argv) > 1 else None)
    spark.stop()
