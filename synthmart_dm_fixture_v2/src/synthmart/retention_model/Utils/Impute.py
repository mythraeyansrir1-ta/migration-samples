import pyspark.sql.functions as F


def impute(df):
    """
    Imputes nulls by data type: string -> unknown, int -> 0, decimal or double -> -999
    """
    string_cols = [c for c, t in df.dtypes if t == "string"]
    num_cols = [c for c, t in df.dtypes if t.startswith("decimal") or t == "double"]
    int_cols = [c for c, t in df.dtypes if "int" in t]

    df_str = df.select(string_cols).na.fill("unknown")
    df_num = df.select(num_cols).na.fill(0)
    df_int = df.select(int_cols).na.fill(0)

    df_str = df_str.withColumn("id", F.monotonically_increasing_id())
    df_num = df_num.withColumn("id", F.monotonically_increasing_id())
    df_int = df_int.withColumn("id", F.monotonically_increasing_id())

    df = df_str.join(df_num, "id", "outer")
    df = df.join(df_int, "id", "outer").drop("id")

    return df


# older version, one select per type with fillna on the whole frame
# def impute(df):
#     df = df.fillna("unknown")
#     df = df.fillna(-999)
#     return df
