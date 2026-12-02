import random

import pyspark.sql.functions as F
from pyspark.sql import Window

from synthmart.channel_model_consumer import config
from synthmart.channel_model_consumer.constants import CHANNEL_TO_IDX, UNK
from synthmart.channel_model_consumer.utils import cache_and_count, next_period
from synthmart.channel_model_consumer.build_features import model_frame


def label_frame(spark, periods):
    # features at period t + the observed preferred channel at t+1
    ftr = spark.table(config.ftr_table)
    base = None
    for p in periods[:-1]:
        cur = model_frame(spark, p).drop("pref_channel")
        lab = (
            ftr.where(F.col("period") == next_period(p))
            .select("cust_id", F.col("pref_channel").alias("next_pref"))
            .where(F.col("next_pref") != UNK)
        )
        part = cur.join(lab, "cust_id").withColumn("feat_period", F.lit(p))
        base = part if base is None else base.unionByName(part)
    return base


def add_label_index(df, col="next_pref"):
    m = F.create_map(*[x for k, v in CHANNEL_TO_IDX.items() for x in (F.lit(k), F.lit(v))])
    return df.withColumn(config.label_idx_col, m[F.col(col)]).where(F.col(config.label_idx_col).isNotNull())


def class_counts(df, col="next_pref"):
    # small result, map over the rdd like the original notebook did
    pairs = df.groupBy(col).count().rdd.map(lambda r: (r[0], r[1])).take(20)
    return dict(pairs)


def balance_classes(df, col="next_pref", max_rows=None, min_rows=None, seed=None):
    """Downsample big classes to max_rows; tiny classes are kept whole (and reported)."""
    max_rows = max_rows or config.max_rows_per_class
    min_rows = min_rows or config.min_rows_per_class
    seed = seed or config.seed
    counts = class_counts(df, col)
    print("class counts", counts)
    fractions = {}
    for k, n in counts.items():
        fractions[k] = 1.0 if n <= max_rows else max_rows / float(n)
        if n < min_rows:
            print("WARNING class %s only has %s rows" % (k, n))
    return df.sampleBy(col, fractions, seed=seed)


def split_by_customer(df, test_fraction=None, seed=None):
    # split on a hash of cust_id so the same customer never lands in both sides
    test_fraction = test_fraction or config.test_fraction
    seed = seed or config.seed
    bucket = F.abs(F.hash(F.concat(F.col("cust_id"), F.lit(str(seed))))) % 1000
    with_b = df.withColumn("_b", bucket)
    test = with_b.where(F.col("_b") < int(test_fraction * 1000)).drop("_b")
    train = with_b.where(F.col("_b") >= int(test_fraction * 1000)).drop("_b")
    return train, test


def latest_per_customer(df):
    # when a customer has several feature periods keep a random one, avoids over-weighting long tenure
    w = Window.partitionBy("cust_id").orderBy(F.rand(config.seed))
    return df.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")


def prepare(spark, periods=None, one_per_customer=False):
    periods = periods or config.train_periods
    df = label_frame(spark, periods)
    df = add_label_index(df)
    if one_per_customer:
        df = latest_per_customer(df)
    df = balance_classes(df)
    keep = ["cust_id", "feat_period", "next_pref", config.label_idx_col] + \
        [c for c in config.feature_cols if c in df.columns]
    df = df.select(*keep).fillna(0)
    df, n = cache_and_count(df, "training sample")
    train, test = split_by_customer(df)
    print("sample rows", n, "periods", periods)
    return train, test


def period_mix(df):
    # rows per feature period after balancing, a missing period means the label month was empty
    mix = {r["feat_period"]: r["count"] for r in df.groupBy("feat_period").count().take(36)}
    for p in sorted(mix):
        print("period", p, mix[p])
    return mix


def drop_constant(df, cols):
    # features with a single value in the sample carry nothing (CALL counts were all zero in 202503)
    keep = []
    for c in cols:
        if df.agg(F.countDistinct(c)).first()[0] > 1:
            keep.append(c)
        else:
            print("constant feature dropped from the sample:", c)
    return keep


def shuffle_cols(cols, seed=None):
    # used once for a permutation importance check, left here
    cols = list(cols)
    random.Random(seed or config.seed).shuffle(cols)
    return cols
