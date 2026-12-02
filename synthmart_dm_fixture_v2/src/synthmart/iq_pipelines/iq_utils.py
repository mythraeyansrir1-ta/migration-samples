import os
import functools
import time

from pyspark.sql import DataFrame as DF
import pyspark.sql.functions as F

from synthmart.iq_pipelines.schema_constants import (
    AUD_ROW_COUNTS,
    IQ_KEYS,
    MAX_NULL_RATE,
    ROW_COUNT_TOLERANCE,
)


def rename_rm(df: DF) -> DF:
    # the app calls the relationship manager CBM
    if "a_user_id" in df.columns:
        return df.withColumnRenamed("a_user_id", "CBM")
    return df


def null_rate_check(df: DF, cols: list, tbl_nm: str, max_rate: float = MAX_NULL_RATE) -> dict:
    total = df.count()
    assert total > 0, f"{tbl_nm} is empty"
    row = df.agg(*[F.avg(F.col(c).isNull().cast("double")).alias(c) for c in cols]).first()
    rates = {c: row[c] for c in cols}
    bad = {c: r for c, r in rates.items() if r is not None and r > max_rate}
    print(tbl_nm, "null rates:", rates)
    assert not bad, f"{tbl_nm} null rate above {max_rate}: {bad}"
    return rates


def schema_check(df: DF, expected_cols: list, tbl_nm: str) -> None:
    # every SQL Server column must be present (extra columns get dropped by select_iq_cols)
    missing = []
    for c in expected_cols:
        if c not in df.columns:
            missing.append(c)
    assert not missing, f"{tbl_nm} missing columns {missing}"


def select_iq_cols(df: DF, expected_cols: list) -> DF:
    return df.select(*expected_cols)


def duplicate_key_check(df: DF, iq_table: str) -> int:
    keys = IQ_KEYS.get(iq_table)
    if not keys:
        return 0
    dups = df.groupBy(*keys).count().where(F.col("count") > 1).count()
    if dups:
        print("WARNING", iq_table, "duplicate keys:", dups)
    return dups


def row_count_vs_audit(spark, df: DF, table_nm: str, business_date: str,
                       tolerance: float = ROW_COUNT_TOLERANCE) -> bool:
    """Compares the extract row count with the count recorded in the audit table.

    Args:
        spark (SparkSession): Active session.
        df (DataFrame): Extract about to be loaded.
        table_nm (str): Name recorded in the audit table.
        business_date (str): yyyy-mm-dd.
        tolerance (float): Allowed relative difference.

    Returns:
        bool: True when within tolerance or no audit row exists.
    """
    aud = (spark.table(AUD_ROW_COUNTS)
           .where((F.col("table_nm") == table_nm) & (F.col("business_date") == business_date))
           .orderBy(F.col("check_ts").desc()).first())
    if aud is None:
        print("no audit count for", table_nm, business_date)
        return True
    n = df.count()
    diff = abs(n - aud["row_cnt"]) / float(max(aud["row_cnt"], 1))
    print(table_nm, "extract", n, "audit", aud["row_cnt"], "diff %.3f" % diff)
    return diff <= tolerance


def decimal_overflow_check(df: DF, precisions: dict, tbl_nm: str) -> dict:
    """Counts values that would not fit the SQL Server decimal columns.

    Args:
        df (DataFrame): Extract about to be loaded.
        precisions (dict): column -> (precision, scale), e.g. schema_constants.IQ_DECIMALS.
        tbl_nm (str): Name used in the log.

    Returns:
        dict: column -> number of overflowing rows (only columns present in df).
    """
    out = {}
    present = set(df.columns)
    for col_nm, (p, s) in precisions.items():
        if col_nm not in present:
            continue
        limit = 10 ** (p - s)
        out[col_nm] = df.where(F.abs(F.col(col_nm)) >= limit).count()
    bad = {k: v for k, v in out.items() if v}
    if bad:
        print("WARNING", tbl_nm, "decimal overflow:", bad)
    return out


def log_load(iq_table: str, rows: int, seconds: float, log_dir: str = "logs/iq_loads") -> str:
    # one line per load, the ops team greps these when IQ looks stale
    if not os.path.isdir(log_dir):
        os.makedirs(log_dir)
    path = os.path.join(log_dir, "%s.log" % time.strftime("%Y%m%d"))
    with open(path, "a") as fh:
        fh.write("%s\t%s\t%s\t%.1f\n" % (time.strftime("%H:%M:%S"), iq_table, rows, seconds))
    return path


def union_all(frames: list) -> DF:
    # same columns, different order between periods
    return functools.reduce(lambda a, b: a.unionByName(b), frames)


def stopwatch(label: str, t0: float) -> float:
    t1 = time.time()
    print("%s: %.1fs" % (label, t1 - t0))
    return t1
