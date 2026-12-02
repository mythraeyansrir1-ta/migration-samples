import pyspark.sql.functions as F


def to_lowercase_cols(df):
    # Oracle returns upper case column names
    for c in df.columns:
        df = df.withColumnRenamed(c, c.lower())
    return df


def changecase(df):
    """Lowercases every column name.

    Args:
        df (DataFrame)

    Returns:
        DataFrame with lowercase column names
    """
    df = df.select([F.col(c).alias(c.lower()) for c in df.columns])
    return df


# def changecase(df):
#     return [c.lower() for c in df.columns]
