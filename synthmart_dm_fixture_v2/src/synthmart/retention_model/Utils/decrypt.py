# ID decryption through the Hive UDF default.decrypt.
# The jar is registered by synthmart.data_engineering.utils.register_decrypt_udf
# ("create temporary function ... using jar 'hdfs://<ns>/user/hive/udfs/*.jar'"); the permanent default.decrypt
# lives in the metastore so a plain selectExpr works from any session.


def decrypt(df, cols):
    """Decrypts the given id columns in place (same column names, same column order).

    Args:
        df (DataFrame): frame holding encrypted ids
        cols (list): columns to decrypt, e.g. ["unq_id_in_src_sys"]

    Returns:
        DataFrame
    """
    exprs = []
    for c in df.columns:
        if c in cols:
            exprs.append("default.decrypt(" + c + ") as " + c)
        else:
            exprs.append("`" + c + "`")

    # print(exprs)
    df = df.selectExpr(*exprs)

    return df


# def decrypt(df, cols):
#     for c in cols:
#         df = df.withColumn(c, F.expr("default.decrypt(" + c + ")"))
#     return df
