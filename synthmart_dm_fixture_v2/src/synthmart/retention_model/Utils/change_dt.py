# used by preprocess.digital_activity: the dig_lst_dt_* columns arrive as timestamps


def changedt(df, dtype):
    """to_date() every column of type dtype (e.g. "timestamp"), other columns untouched."""

    exprs = []
    for name, typ in df.dtypes:
        if typ == dtype:
            exprs.append("to_date(" + name + ") as " + name)
        else:
            exprs.append(name)

    df = df.selectExpr(*exprs)
    return df
