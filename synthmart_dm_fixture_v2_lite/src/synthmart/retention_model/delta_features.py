import os, time
import datetime

import pyspark.sql.functions as F
from pyspark.sql.types import *

# stems whose months are numbered 1..6 (rev_1 = oldest); everything else is numbered 0..5 (0 = oldest)
ONE_BASED_STEMS = ["no_of_products_", "rev_", "nii_", "fee_", "rev_per_tramt_"]


def create_delta_features(data, date):
    """Half-year averages and deltas on top of the joined feature set.

    6 month columns numbered 0..5 (names ending in "0" but not "_0" / "10", e.g. ods_tramt0 .. ods_tramt5):
        C0 = mean of months 3, 4, 5 (recent half), C1 = mean of months 0, 1, 2
        <stem>C0_avg, C1_avg, M0_M1_diff, C0_C1_diff, C0_C1_perc
    6 month columns numbered 1..6 (ONE_BASED_STEMS: no_of_products_, rev_, nii_, fee_, rev_per_tramt_):
        C0 = mean of 4, 5, 6, C1 = mean of 1, 2, 3
        <stem>C0_avg, C1_avg, C0_C1_diff, C0_C1_perc

    Args:
        data (DataFrame): joined feature set (scoring_columns)
        date (str): window date yyyy-mm-dd (only logged; the month numbering is relative)

    Returns:
        DataFrame: data with the 85 delta columns added
    """
    start_time = time.time()

    # ------------------------------------------------------------------------------------------------------
    # 0..5 month columns
    # ------------------------------------------------------------------------------------------------------
    columns_list6 = [c[:-1] for c in data.columns if c.endswith("0") and not c.endswith("_0") and not c.endswith("10")]
    print(columns_list6)

    new_cols = []
    for stem in columns_list6:
        m = [F.coalesce(F.col(stem + str(i)).cast(DoubleType()), F.lit(0.0)) for i in range(6)]
        c0 = (m[3] + m[4] + m[5]) / 3
        c1 = (m[0] + m[1] + m[2]) / 3
        new_cols += [c0.alias(stem + "C0_avg"),
                     c1.alias(stem + "C1_avg"),
                     (m[5] - m[4]).alias(stem + "M0_M1_diff"),
                     (c0 - c1).alias(stem + "C0_C1_diff"),
                     F.when(c1 != 0, (c0 - c1) / F.abs(c1) * 100).otherwise(F.lit(0.0)).alias(stem + "C0_C1_perc")]

    # ------------------------------------------------------------------------------------------------------
    # 1..6 month columns
    # ------------------------------------------------------------------------------------------------------
    for stem in ONE_BASED_STEMS:
        m = [F.coalesce(F.col(stem + str(i)).cast(DoubleType()), F.lit(0.0)) for i in range(1, 7)]
        c0 = (m[3] + m[4] + m[5]) / 3
        c1 = (m[0] + m[1] + m[2]) / 3
        new_cols += [c0.alias(stem + "C0_avg"),
                     c1.alias(stem + "C1_avg"),
                     (c0 - c1).alias(stem + "C0_C1_diff"),
                     F.when(c1 != 0, (c0 - c1) / F.abs(c1) * 100).otherwise(F.lit(0.0)).alias(stem + "C0_C1_perc")]

    # one select instead of 85 withColumn calls (the withColumn chain took 20 minutes of driver time to plan)
    data = data.select("*", *new_cols)

    print("delta features for " + str(date) + ": " + str(len(new_cols)) + " columns in "
          + str(round(time.time() - start_time, 1)) + "s")
    return data


# old version: withColumn per delta column (plan analysis grew quadratically with the column count)
# def create_delta_features(data, date):
#     columns_list6 = [c[:-1] for c in data.columns if c.endswith("0") and not c.endswith("10")]
#     for stem in columns_list6:
#         data = data.withColumn(stem + "C0_avg", sum([F.col(stem + str(i)) for i in range(3, 6)]) / 3)
#         data = data.withColumn(stem + "C1_avg", sum([F.col(stem + str(i)) for i in range(0, 3)]) / 3)
#         data = data.withColumn(stem + "C0_C1_diff", F.col(stem + "C0_avg") - F.col(stem + "C1_avg"))
#     return data


def delta_column_names(columns):
    """Names create_delta_features adds for the given input columns (no Spark needed; used by the tests)."""
    names = []
    columns_list6 = [c[:-1] for c in columns if c.endswith("0") and not c.endswith("_0") and not c.endswith("10")]
    for stem in columns_list6:
        names += [stem + s for s in ["C0_avg", "C1_avg", "M0_M1_diff", "C0_C1_diff", "C0_C1_perc"]]
    for stem in ONE_BASED_STEMS:
        names += [stem + s for s in ["C0_avg", "C1_avg", "C0_C1_diff", "C0_C1_perc"]]
    return names


if __name__ == "__main__":
    from pyspark.sql import SparkSession
    spark = SparkSession.builder.master("local[1]").getOrCreate()
    cols = ["cust_key"] + ["ods_tramt" + str(i) for i in range(6)] \
        + [s + str(i) for s in ONE_BASED_STEMS for i in range(1, 7)]
    row = ["1"] + [float(i) for i in range(1, len(cols))]
    df = spark.createDataFrame([row], cols)
    out = create_delta_features(df, "2025-07-31")
    out.select([c for c in out.columns if "C0" in c]).show(truncate=False)
