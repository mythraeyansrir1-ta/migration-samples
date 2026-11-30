import os, sys, time
import datetime

from pyspark.sql import DataFrame as DF, SparkSession
import pyspark.sql.functions as F
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DateType

from synthmart.data_engineering.utils import get_sql_server_properties, SQL_SERVER_DRIVER


# Eligibility rules for next best solution.
# Product / compliance rules that knock a candidate product out before ranking.
# The business can also suppress a product for a customer in the IQ app; those
# overrides come back from SQL Server (dbo.NBS_EligibilityOverride).

# Creating variables
MIN_AGE = 18
MAX_AGE_MORT = 75
MIN_TENURE_LOAN = 6           # months
MIN_BUREAU = {"LOAN": 640, "CARD": 600, "MORT": 680}
MAX_UTIL = {"CARD": 0.90, "LOAN": 0.95}
MAX_DPD = 30
BLOCKED_SEGMENTS = {
    "MORT": ["STUDENT", "MINOR"],
    "CARD": ["MINOR"],
    "LOAN": ["MINOR"],
}
OVERRIDE_TABLE = "dbo.NBS_EligibilityOverride"

OVERRIDE_SCHEMA = StructType([
    StructField("cust_id", StringType(), False),
    StructField("product_family", StringType(), True),
    StructField("suppress_flag", IntegerType(), True),
    StructField("expiry_dt", DateType(), True),
])

# rules switched off after the 2024 review, keep them here in case they come back
# MIN_BAL_CD = 1000
# EXCLUDE_REGIONS = {"CD": ["R09"]}


def credit_profile(spark: SparkSession, period: str) -> DF:
    df = spark.sql(f"""
        SELECT cust_id,
               coalesce(bureau_score, 0) AS bureau_score,
               coalesce(utilization_pct, 0) AS utilization_pct,
               coalesce(dpd_max, 0) AS dpd_max
        FROM SYNTH_FEATURES.ftr_credit_monthly
        WHERE period = '{period}'
    """)
    return df


def read_overrides(spark: SparkSession, environment: str, home_path: str) -> DF:
    """Reads active RM overrides from SQL Server.

    Args:
        spark (SparkSession): Active session.
        environment (str): 'dev' or 'prod'.
        home_path (str): Home directory for the credential cache.

    Returns:
        DataFrame: cust_id, product_family, suppress_flag, expiry_dt
    """
    if os.getenv("DRY_RUN", "1") != "0":
        print("DRY_RUN: no SQL Server read, empty overrides")
        return spark.createDataFrame([], OVERRIDE_SCHEMA)
    url, props = get_sql_server_properties(environment, home_path)
    q = "(SELECT cust_id, product_family, suppress_flag, expiry_dt FROM " + OVERRIDE_TABLE + \
        " WHERE expiry_dt >= CAST(GETDATE() AS date)) o"
    df = (spark.read.format("jdbc")
          .option("url", url)
          .option("driver", SQL_SERVER_DRIVER)
          .option("dbtable", q)
          .option("user", props["user"])
          .option("password", props["password"])
          .load())
    return df


def age_rule(df: DF) -> DF:
    # everyone must be an adult, mortgages have an upper age
    return df.withColumn(
        "elig_age",
        (F.col("age_yrs") >= MIN_AGE)
        & ~((F.col("product_family") == "MORT") & (F.col("age_yrs") > MAX_AGE_MORT)),
    )


def tenure_rule(df: DF) -> DF:
    return df.withColumn(
        "elig_tenure",
        F.when(F.col("product_family").isin("LOAN", "MORT"), F.col("tenure_months") >= MIN_TENURE_LOAN)
        .otherwise(F.lit(True)),
    )


def segment_rule(df: DF) -> DF:
    cond = F.lit(True)
    for fam, segs in BLOCKED_SEGMENTS.items():
        cond = cond & ~((F.col("product_family") == fam) & F.col("segment_cd").isin(segs))
    return df.withColumn("elig_segment", cond)


def credit_rule(df: DF) -> DF:
    cond = F.col("dpd_max") <= MAX_DPD
    for fam, mn in MIN_BUREAU.items():
        cond = cond & ~((F.col("product_family") == fam) & (F.col("bureau_score") < mn))
    for fam, mx in MAX_UTIL.items():
        cond = cond & ~((F.col("product_family") == fam) & (F.col("utilization_pct") > mx))
    # customers without bureau data are fine for deposit products
    cond = F.when(F.col("product_family").isin("DDA", "SAV", "CD"), F.lit(True)).otherwise(cond)
    return df.withColumn("elig_credit", cond)


RULES = [age_rule, tenure_rule, segment_rule, credit_rule]


def apply_rules(cand: DF, credit: DF, overrides: DF) -> DF:
    """Applies all rules to the candidate (cust_id, product_family) rows.

    Args:
        cand (DataFrame): candidates with age_yrs, tenure_months, segment_cd.
        credit (DataFrame): output of credit_profile.
        overrides (DataFrame): output of read_overrides.

    Returns:
        DataFrame: candidates that pass every rule, with a reason list of failed rules dropped.
    """
    df = cand.join(credit, "cust_id", "left").fillna(0, ["bureau_score", "utilization_pct", "dpd_max"])
    flags = []
    for rule in RULES:
        df = rule(df)
        new = [c for c in df.columns if c.startswith("elig_") and c not in flags]
        flags.extend(new)
    print("eligibility flags:", flags)

    df = df.withColumn("eligible", F.lit(True))
    for f in flags:
        df = df.withColumn("eligible", F.col("eligible") & F.coalesce(F.col(f), F.lit(False)))

    sup = (overrides.where(F.col("suppress_flag") == 1)
           .select("cust_id", "product_family").withColumn("suppressed", F.lit(1)))
    df = (df.join(sup, ["cust_id", "product_family"], "left")
          .where(F.col("eligible") & F.col("suppressed").isNull())
          .drop("suppressed", "eligible", *flags))
    return df


RULE_FLAGS = {
    "age_rule": "elig_age",
    "tenure_rule": "elig_tenure",
    "segment_rule": "elig_segment",
    "credit_rule": "elig_credit",
}


def rule_failure_counts(cand: DF, credit: DF) -> dict:
    """Counts how many candidate rows each rule rejects (rules evaluated independently).

    Args:
        cand (DataFrame): candidates as passed to apply_rules.
        credit (DataFrame): output of credit_profile.

    Returns:
        dict: rule name -> rejected row count
    """
    df = cand.join(credit, "cust_id", "left").fillna(0, ["bureau_score", "utilization_pct", "dpd_max"])
    out = {}
    for rule in RULES:
        flag = RULE_FLAGS[rule.__name__]
        out[rule.__name__] = rule(df).where(~F.coalesce(F.col(flag), F.lit(False))).count()
    print("rejections by rule:", out)
    return out


def knockout_summary(before: DF, after: DF) -> None:
    # how many candidates each product lost to the rules
    b = before.groupBy("product_family").agg(F.count("*").alias("before"))
    a = after.groupBy("product_family").agg(F.count("*").alias("after"))
    (b.join(a, "product_family", "left").fillna(0)
     .withColumn("knocked_out", F.col("before") - F.col("after"))
     .orderBy("product_family").show(20, False))
