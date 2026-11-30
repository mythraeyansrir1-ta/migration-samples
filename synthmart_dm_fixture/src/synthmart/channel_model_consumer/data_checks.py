import pyspark.sql.functions as F

from synthmart.channel_model_consumer import config
from synthmart.channel_model_consumer.constants import CHANNELS, UNK


def check_not_empty(df, name):
    # Grabbing one row to check if any values exist
    assert df.take(1), name + " has no rows"


def check_required(df, cols):
    missing = []
    for c in cols:
        if c not in df.columns:
            missing.append(c)
    if missing:
        raise ValueError("missing columns: %s" % missing)


def check_no_negatives(df, cols):
    bad = {}
    for c in cols:
        if dict(df.dtypes).get(c, "string") == "string":
            continue
        n = df.where(F.col(c) < 0).count()
        if n:
            bad[c] = n
    if bad:
        print("WARNING negative counts", bad)
    return bad


def check_labels(df, col="pref_channel", max_unk_share=0.35):
    dist = df.groupBy(col).count()
    rows = {r[col]: r["count"] for r in dist.take(20)}
    total = float(sum(rows.values()) or 1)
    unknown = [k for k in rows if k not in CHANNELS + [UNK]]
    if unknown:
        raise ValueError("unexpected channel labels %s" % unknown)
    unk_share = rows.get(UNK, 0) / total
    print("label mix", {k: round(v / total, 3) for k, v in rows.items()})
    if unk_share > max_unk_share:
        print("WARNING UNK share %.2f above %.2f" % (unk_share, max_unk_share))
    return rows


def check_period_rows(spark, period, tolerance=0.2):
    # row count vs previous period already in the table
    cnt = spark.sql(f"""
        SELECT period, count(*) AS n FROM {config.ftr_table}
        WHERE period IN ('{period}', cast(cast('{period}' AS BIGINT) - 1 AS STRING))
        GROUP BY period
    """).take(5)
    by_p = {r["period"]: r["n"] for r in cnt}
    print("rows by period", by_p)
    if len(by_p) == 2:
        cur, prev = by_p.get(period, 0), [v for k, v in by_p.items() if k != period][0]
        if prev and abs(cur - prev) / float(prev) > tolerance:
            print("WARNING row count moved more than %d%%" % int(tolerance * 100))
    return by_p


def run_checks(df, spark=None, period=None):
    check_not_empty(df, config.ftr_table)
    check_required(df, ["cust_id", "pref_channel"])
    check_no_negatives(df, [c for c in config.feature_cols if c in df.columns])
    check_labels(df)
    if spark is not None and period:
        check_period_rows(spark, period)
