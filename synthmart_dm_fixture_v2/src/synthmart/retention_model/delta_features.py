import os, time
import datetime
from itertools import cycle

import pyspark.sql.functions as F
from pyspark.sql.types import *


def create_delta_features(data, date):
    """Quarterly / half-year averages and deltas on top of the joined feature set.

    12 month columns (names ending in "12", e.g. DD_ls_dpm_balavg_1 .. DD_ls_dpm_balavg_12):
        four 3-month groups taken from the month list rotated to the cohort, Q3 = first group ... Q0 = last group
        <stem>Q3_avg, Q2_avg, Q1_avg, Q0_avg, M0_M1_diff, Q0_Q1_diff, Q0_Q2_diff, Q0_Q3_diff,
        Q0_Q1_perc, Q0_Q2_perc, Q0_Q3_perc
    6 month columns (names ending in "0" but not "_0" / "10", e.g. ods_tramt0 .. ods_tramt5):
        C0 = mean of months 3, 4, 5 (recent half), C1 = mean of months 0, 1, 2
        <stem>C0_avg, C1_avg, M0_M1_diff, C0_C1_diff, C0_C1_perc
    plus hard-coded blocks for no_of_products_1..6 and rev_1..6.

    Args:
        data (DataFrame): joined feature set (scoring_columns or training_columns)
        date (str): window date yyyy-mm-dd

    Returns:
        DataFrame: data with the delta columns added
    """
    start_time = time.time()

    month_list = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12]
    cohort = int(str(date)[5:7])
    C = cohort - 2

    # rotate the month list so it starts at the cohort
    res = month_list[C:] + month_list[:C]
    print(res)

    cyc = cycle(res)
    cohort_array = []
    for q in range(4):
        group = []
        for m in range(3):
            group.append(next(cyc))
        cohort_array.append(group)
    print(cohort_array)

    # ------------------------------------------------------------------------------------------------------
    # 12 month columns -> quarters
    # ------------------------------------------------------------------------------------------------------
    columns_list12 = [c[:-2] for c in data.columns if c.endswith("12")]
    print(columns_list12)

    for stem in columns_list12:

        q3_cols = [stem + str(m) for m in cohort_array[0]]
        q2_cols = [stem + str(m) for m in cohort_array[1]]
        q1_cols = [stem + str(m) for m in cohort_array[2]]
        q0_cols = [stem + str(m) for m in cohort_array[3]]

        data = data.withColumn(stem + "Q3_avg", (F.col(q3_cols[0]) + F.col(q3_cols[1]) + F.col(q3_cols[2])) / 3)
        data = data.withColumn(stem + "Q2_avg", (F.col(q2_cols[0]) + F.col(q2_cols[1]) + F.col(q2_cols[2])) / 3)
        data = data.withColumn(stem + "Q1_avg", (F.col(q1_cols[0]) + F.col(q1_cols[1]) + F.col(q1_cols[2])) / 3)
        data = data.withColumn(stem + "Q0_avg", (F.col(q0_cols[0]) + F.col(q0_cols[1]) + F.col(q0_cols[2])) / 3)

        # last month minus the month before (last two columns of the last group)
        data = data.withColumn(stem + "M0_M1_diff", F.col(q0_cols[2]) - F.col(q0_cols[1]))

        data = data.withColumn(stem + "Q0_Q1_diff", F.col(stem + "Q0_avg") - F.col(stem + "Q1_avg"))
        data = data.withColumn(stem + "Q0_Q2_diff", F.col(stem + "Q0_avg") - F.col(stem + "Q2_avg"))
        data = data.withColumn(stem + "Q0_Q3_diff", F.col(stem + "Q0_avg") - F.col(stem + "Q3_avg"))

        # division by zero gives null
        data = data.withColumn(stem + "Q0_Q1_perc", F.col(stem + "Q0_Q1_diff") / F.col(stem + "Q1_avg"))
        data = data.withColumn(stem + "Q0_Q2_perc", F.col(stem + "Q0_Q2_diff") / F.col(stem + "Q2_avg"))
        data = data.withColumn(stem + "Q0_Q3_perc", F.col(stem + "Q0_Q3_diff") / F.col(stem + "Q3_avg"))

    print("12 month deltas: " + str(len(columns_list12)) + " stems " + str(time.time() - start_time))

    # ------------------------------------------------------------------------------------------------------
    # 6 month columns (transactions) -> halves
    # ------------------------------------------------------------------------------------------------------
    columns_list6 = [c[:-1] for c in data.columns
                     if c.endswith("0") and not c.endswith("_0") and not c.endswith("10")]
    print(columns_list6)

    for stem in columns_list6:

        cols = [stem + str(i) for i in range(6)]

        data = data.withColumn(stem + "C0_avg", (F.col(cols[3]) + F.col(cols[4]) + F.col(cols[5])) / 3)
        data = data.withColumn(stem + "C1_avg", (F.col(cols[0]) + F.col(cols[1]) + F.col(cols[2])) / 3)
        data = data.withColumn(stem + "M0_M1_diff", F.col(cols[5]) - F.col(cols[4]))
        data = data.withColumn(stem + "C0_C1_diff", F.col(stem + "C0_avg") - F.col(stem + "C1_avg"))
        data = data.withColumn(stem + "C0_C1_perc", F.col(stem + "C0_C1_diff") / F.col(stem + "C1_avg"))

    print("6 month deltas: " + str(len(columns_list6)) + " stems " + str(time.time() - start_time))

    # ------------------------------------------------------------------------------------------------------
    # number of products (no_of_products_1 = oldest boundary)
    # ------------------------------------------------------------------------------------------------------
    data = data.withColumn("no_of_products_C0_avg",
                           (F.col("no_of_products_4") + F.col("no_of_products_5") + F.col("no_of_products_6")) / 3)
    data = data.withColumn("no_of_products_C1_avg",
                           (F.col("no_of_products_1") + F.col("no_of_products_2") + F.col("no_of_products_3")) / 3)
    data = data.withColumn("no_of_products_M0_M1_diff", F.col("no_of_products_6") - F.col("no_of_products_5"))
    data = data.withColumn("no_of_products_C0_C1_diff",
                           F.col("no_of_products_C0_avg") - F.col("no_of_products_C1_avg"))
    data = data.withColumn("no_of_products_C0_C1_perc",
                           F.col("no_of_products_C0_C1_diff") / F.col("no_of_products_C1_avg"))

    # ------------------------------------------------------------------------------------------------------
    # revenue (rev_1 = oldest month, rev_6 = most recent complete month)
    # ------------------------------------------------------------------------------------------------------
    data = data.withColumn("rev_C0_avg", (F.col("rev_4") + F.col("rev_5") + F.col("rev_6")) / 3)
    data = data.withColumn("rev_C1_avg", (F.col("rev_1") + F.col("rev_2") + F.col("rev_3")) / 3)
    data = data.withColumn("rev_C0_C1_diff", F.col("rev_C0_avg") - F.col("rev_C1_avg"))
    data = data.withColumn("rev_C0_C1_perc", F.col("rev_C0_C1_diff") / F.col("rev_C1_avg"))

    # data = data.drop(*[c for c in data.columns if c.endswith("avg")])

    # 13 stems x 11 + 38 stems x 5 + 5 + 4 = 342 columns added on the scoring set
    added = len(columns_list12) * 11 + len(columns_list6) * 5 + 5 + 4
    print("delta columns added: " + str(added) + " total columns: " + str(len(data.columns)))

    print("delta features done " + str(time.time() - start_time))

    return data


# older version: calendar quarters instead of the cohort rotation (quarters did not line up with the
# snapshot month, Q0 was sometimes a partial quarter)
# def create_delta_features(data, date):
#     quarters = {"Q1": [1, 2, 3], "Q2": [4, 5, 6], "Q3": [7, 8, 9], "Q4": [10, 11, 12]}
#     columns_list12 = [c[:-2] for c in data.columns if c.endswith("12")]
#     for stem in columns_list12:
#         for q, months in quarters.items():
#             data = data.withColumn(stem + q + "_avg",
#                                    sum([F.col(stem + str(m)) for m in months]) / 3)
#         data = data.withColumn(stem + "Q4_Q3_diff", F.col(stem + "Q4_avg") - F.col(stem + "Q3_avg"))
#         data = data.withColumn(stem + "Q4_Q1_diff", F.col(stem + "Q4_avg") - F.col(stem + "Q1_avg"))
#     columns_list6 = [c[:-1] for c in data.columns if c.endswith("0") and not c.endswith("10")]
#     for stem in columns_list6:
#         data = data.withColumn(stem + "C0_avg", sum([F.col(stem + str(i)) for i in range(3, 6)]) / 3)
#         data = data.withColumn(stem + "C1_avg", sum([F.col(stem + str(i)) for i in range(0, 3)]) / 3)
#     return data


def delta_column_names(columns, date):
    """Names create_delta_features adds for the given input columns (no Spark needed; used by the schema yml
    generator and the tests)."""
    names = []
    columns_list12 = [c[:-2] for c in columns if c.endswith("12")]
    for stem in columns_list12:
        names += [stem + s for s in ["Q3_avg", "Q2_avg", "Q1_avg", "Q0_avg", "M0_M1_diff", "Q0_Q1_diff",
                                     "Q0_Q2_diff", "Q0_Q3_diff", "Q0_Q1_perc", "Q0_Q2_perc", "Q0_Q3_perc"]]
    columns_list6 = [c[:-1] for c in columns if c.endswith("0") and not c.endswith("_0") and not c.endswith("10")]
    for stem in columns_list6:
        names += [stem + s for s in ["C0_avg", "C1_avg", "M0_M1_diff", "C0_C1_diff", "C0_C1_perc"]]
    names += ["no_of_products_C0_avg", "no_of_products_C1_avg", "no_of_products_M0_M1_diff",
              "no_of_products_C0_C1_diff", "no_of_products_C0_C1_perc"]
    names += ["rev_C0_avg", "rev_C1_avg", "rev_C0_C1_diff", "rev_C0_C1_perc"]
    return names


if __name__ == "__main__":
    from pyspark.sql import SparkSession
    spark = SparkSession.builder.master("local[1]").getOrCreate()
    cols = ["cust_key"] + ["DD_ls_dpm_balavg_" + str(i) for i in range(1, 13)] + ["ods_tramt" + str(i) for i in range(6)] \
        + ["no_of_products_" + str(i) for i in range(1, 7)] + ["rev_" + str(i) for i in range(1, 7)]
    row = ["1"] + [float(i) for i in range(1, len(cols))]
    df = spark.createDataFrame([row], cols)
    out = create_delta_features(df, "2023-05-31")
    out.select([c for c in out.columns if "Q" in c or "C0" in c]).show(truncate=False)
