import os, sys
import datetime

from pyspark.sql import DataFrame as DF, SparkSession
import pyspark.sql.functions as F
from pyspark.ml.fpm import FPGrowth

from synthmart.data_engineering.utils import timed


# Product affinity from co-holding baskets (FP-growth on product families).
# consequent confidence is the base propensity used by recommend.py

# Creating variables
MIN_SUPPORT = 0.01
MIN_CONFIDENCE = 0.05
MAX_ANTECEDENT_LEN = 1      # only single-family rules, the RMs can't explain the rest
DEFAULT_PRIOR = {
    # used when FP-growth finds nothing for a family (new products)
    "DDA": 0.30, "SAV": 0.22, "CD": 0.08, "LOAN": 0.06, "MORT": 0.04, "CARD": 0.15,
}

# MIN_SUPPORT = 0.005   # too many rules, run took 40 min


def baskets(spark: SparkSession, period: str) -> DF:
    # one row per customer with the set of families held
    df = spark.sql(f"""
        SELECT cust_id, collect_set(product_family) AS items
        FROM SYNTH_CORE.core_product_holdings
        WHERE period = '{period}' AND holding_flag = 1
        GROUP BY cust_id
    """)
    return df


@timed
def fit_rules(basket_df: DF, min_support: float = MIN_SUPPORT, min_confidence: float = MIN_CONFIDENCE) -> DF:
    fp = FPGrowth(itemsCol="items", minSupport=min_support, minConfidence=min_confidence)
    model = fp.fit(basket_df)
    rules = model.associationRules
    rules = rules.where(F.size("antecedent") <= MAX_ANTECEDENT_LEN)
    rules = (rules.withColumn("antecedent_family", F.col("antecedent")[0])
             .withColumn("consequent_family", F.col("consequent")[0])
             .select("antecedent_family", "consequent_family", "confidence", "lift"))
    return rules


def prior_frame(spark: SparkSession) -> DF:
    return spark.createDataFrame(list(DEFAULT_PRIOR.items()), ["consequent_family", "prior"])


def affinity_table(spark: SparkSession, period: str) -> DF:
    """Affinity per (held family, candidate family) with a prior fallback.

    Args:
        spark (SparkSession): Active session.
        period (str): yyyymm of the holdings snapshot.

    Returns:
        DataFrame: antecedent_family, consequent_family, confidence, lift
    """
    b = baskets(spark, period).cache()
    print("baskets:", b.count())
    rules = fit_rules(b)
    pri = prior_frame(spark)
    out = (rules.join(pri, "consequent_family", "left")
           .withColumn("confidence", F.greatest(F.col("confidence"), F.coalesce(F.col("prior"), F.lit(0.0))))
           .drop("prior"))
    b.unpersist()
    return out


def customer_affinity(holdings: DF, affinity: DF) -> DF:
    # max confidence over all the families the customer already holds
    return (holdings.select("cust_id", F.col("product_family").alias("antecedent_family"))
            .join(affinity, "antecedent_family", "inner")
            .groupBy("cust_id", F.col("consequent_family").alias("product_family"))
            .agg(F.max("confidence").alias("affinity"), F.max("lift").alias("lift")))


def affinity_matrix(affinity: DF) -> DF:
    """Pivots the rules to a held-family x candidate-family confidence matrix.

    Args:
        affinity (DataFrame): output of affinity_table.

    Returns:
        DataFrame: one row per antecedent family, one column per candidate family.
    """
    fams = sorted(DEFAULT_PRIOR)
    return (affinity.groupBy("antecedent_family")
            .pivot("consequent_family", fams)
            .agg(F.round(F.max("confidence"), 3)))


def rule_stats(rules: DF) -> None:
    # how many rules survived and how strong they are
    (rules.agg(F.count("*").alias("rules"),
               F.round(F.avg("confidence"), 3).alias("avg_conf"),
               F.round(F.max("lift"), 2).alias("max_lift"))
     .show(1, False))


def missing_consequents(affinity: DF) -> list:
    # families that never appear as a consequent only get the prior
    found = set(r[0] for r in affinity.select("consequent_family").distinct().take(20))
    missing = [f for f in DEFAULT_PRIOR if f not in found]
    if missing:
        print("families with prior only:", missing)
    return missing


def top_rules(affinity: DF, n: int = 15) -> None:
    affinity.orderBy(F.col("lift").desc()).show(n, False)


# def old_affinity(spark, period):
#     # conditional probability by hand, replaced by FP-growth
#     h = spark.table("SYNTH_CORE.core_product_holdings").where(f"period = '{period}'")
#     pairs = h.alias("a").join(h.alias("b"), "cust_id").where("a.product_family != b.product_family")
#     return pairs.groupBy("a.product_family", "b.product_family").count()
