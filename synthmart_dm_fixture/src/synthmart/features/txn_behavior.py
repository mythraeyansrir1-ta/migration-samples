import os, time
import math

from pyspark.sql import DataFrame as DF, SparkSession
import pyspark.sql.functions as F
from pyspark.sql.types import FloatType

from sparkprofile.create_spark_instance import generate_spark_instance
from lakeio.io import write_hive_table_from_schema
from synthmart.features.feature_utils import build_parquet_path, prior_periods, to_int_counts
from synthmart.features import feature_config as cfg
from synthmart.data_engineering.utils import period_from_date, date_minus_days


TABLE = "SYNTH_FEATURES.ftr_txn_behavior"
STAGE_TBL = "SYNTH_STAGE.stg_txn_enriched"
RAW_CARD = cfg.STAGE_DB.replace("STAGE", "RAW") + ".raw_card_txn"
CORE_ACCT = cfg.CORE_DB + ".core_account_dim"

# txn types that are not customer initiated, excluded from behavior
SYSTEM_TXN_TYPES = ["FEE", "SVC", "INT", "ADJ", "REV"]


def period_start(period):
    return period[:4] + "-" + period[4:] + "-01"


def txn_base(spark: SparkSession, period: str) -> DF:
    months = prior_periods(period, cfg.TXN_LOOKBACK_MONTHS)
    sys_types = ",".join("'" + t + "'" for t in SYSTEM_TXN_TYPES)
    q = """
        SELECT cust_id, txn_id, txn_amt, txn_type_cd, channel_cd, txn_month
        FROM SYNTH_STAGE.stg_txn_enriched
        WHERE txn_month IN ({months})
          AND txn_type_cd NOT IN ({sys_types})
          AND abs(txn_amt) < {cap}
    """.format(months=",".join("'%s'" % m for m in months), sys_types=sys_types, cap=cfg.MAX_TXN_AMT_CAP)
    return spark.sql(q)


def amount_stats(base: DF) -> DF:
    return (
        base.groupBy("cust_id")
        .agg(
            F.avg(F.abs("txn_amt")).alias("avg_txn_amt"),
            F.count("txn_id").alias("txn_cnt_3m"),
            F.max(F.abs("txn_amt")).alias("max_txn_amt"),
            F.countDistinct("txn_month").alias("active_months"),
        )
    )


def merchant_diversity(spark: SparkSession, period: str) -> DF:
    # Shannon entropy of merchant categories across card and deposit transactions, normalized 0..1
    lower = date_minus_days(period_start(period), 90)
    cats = spark.sql(f"""
        SELECT a.cust_id, x.merchant_cat
        FROM (
            SELECT acct_id, mcc_cd AS merchant_cat FROM SYNTH_RAW.raw_card_txn
            WHERE load_date >= '{lower}'
            UNION ALL
            SELECT acct_id, merchant_cat FROM SYNTH_RAW.raw_deposit_txn
            WHERE load_date >= '{lower}' AND merchant_cat IS NOT NULL
        ) x
        JOIN SYNTH_CORE.core_account_dim a ON x.acct_id = a.acct_id
    """)
    cnt = cats.groupBy("cust_id", "merchant_cat").agg(F.count("*").alias("n"))
    tot = cnt.groupBy("cust_id").agg(F.sum("n").alias("tot"), F.count("*").alias("k"))
    ent = (
        cnt.join(tot, "cust_id")
        .withColumn("p", F.col("n") / F.col("tot"))
        .groupBy("cust_id", "k")
        .agg(F.sum(-F.col("p") * F.log(F.col("p"))).alias("h"))
        .withColumn(
            "merchant_div_idx",
            F.when(F.col("k") <= 1, F.lit(0.0)).otherwise(F.col("h") / F.log(F.col("k"))).cast(FloatType()),
        )
    )
    return ent.select("cust_id", "merchant_div_idx")


def entropy_py(counts):
    # pure python check used in the unit notebook
    total = float(sum(counts))
    if total == 0 or len(counts) < 2:
        return 0.0
    h = -sum((c / total) * math.log(c / total) for c in counts if c)
    return h / math.log(len(counts))


def channel_mix(base: DF) -> DF:
    # LATERAL VIEW style: one row per (cust, channel) share, not written, debug only
    return (
        base.groupBy("cust_id")
        .agg(F.collect_list("channel_cd").alias("chs"))
        .select("cust_id", F.explode("chs").alias("channel_cd"))
        .groupBy("cust_id", "channel_cd")
        .count()
    )


def recency_frequency(spark: SparkSession, period: str) -> DF:
    # days since last txn and active days in the month, kept out of the table for now
    nxt_y, nxt_m = (int(period[:4]) + 1, 1) if period[4:] == "12" else (int(period[:4]), int(period[4:]) + 1)
    nxt = "%04d-%02d-01" % (nxt_y, nxt_m)
    return spark.sql(f"""
        SELECT cust_id,
               datediff('{nxt}', max(to_date(txn_ts))) AS days_since_txn,
               count(DISTINCT to_date(txn_ts)) AS active_days,
               count(DISTINCT channel_cd) AS channels_used
        FROM {STAGE_TBL}
        WHERE txn_month = '{period}'
        GROUP BY cust_id
    """)


def weekday_profile(base: DF) -> DF:
    # weekend share of transactions, small business customers trade on weekends a lot more
    return (
        base.withColumn("dow", F.dayofweek(F.col("txn_ts")) if "txn_ts" in base.columns else F.lit(None))
        .groupBy("cust_id")
        .agg(
            F.count("*").alias("n"),
            F.sum(F.when(F.col("dow").isin(1, 7), 1).otherwise(0)).alias("weekend_n"),
        )
        .withColumn("weekend_share", F.col("weekend_n") / F.col("n"))
    )


def amount_buckets(base: DF) -> DF:
    # histogram of txn sizes, for the validation pack only
    b = (
        F.when(F.abs("txn_amt") < 10, "LT10")
        .when(F.abs("txn_amt") < 100, "LT100")
        .when(F.abs("txn_amt") < 1000, "LT1K")
        .when(F.abs("txn_amt") < 10000, "LT10K")
        .otherwise("10K_PLUS")
    )
    return base.groupBy(b.alias("amt_bucket")).count().orderBy("amt_bucket")


def sanity(final: DF) -> None:
    n = final.count()
    zero = final.where(F.col("txn_cnt_3m") == 0).count()
    hi = final.where(F.col("merchant_div_idx") > 1.0001).count()
    print("txn behavior rows", n, "zero txn", zero, "div idx > 1:", hi)
    assert hi == 0, "merchant_div_idx must be within 0..1"


# old merchant diversity = count of distinct categories, replaced by entropy
# div = cats.groupBy("cust_id").agg(F.countDistinct("merchant_cat").alias("merchant_div_idx"))


def main(spark: SparkSession, run_date: str = None, period: str = None):
    run_date = run_date or cfg.run_date
    period = period or period_from_date(run_date)
    t0 = time.time()

    base = txn_base(spark, period)
    base.cache()
    stats = amount_stats(base)
    div = merchant_diversity(spark, period)

    final = (
        stats.join(div, "cust_id", "left")
        .withColumn("max_txn_amt", F.col("max_txn_amt").cast("decimal(18,2)"))
        .withColumn("merchant_div_idx", F.coalesce(F.col("merchant_div_idx"), F.lit(0.0)))
        .withColumn("period", F.lit(period))
    )
    final = to_int_counts(final, ["txn_cnt_3m"])
    final = final.select("cust_id", "avg_txn_amt", "txn_cnt_3m", "max_txn_amt", "merchant_div_idx", "period")
    if cfg.DEBUG:
        channel_mix(base).show(10)
        final.describe("avg_txn_amt", "txn_cnt_3m", "merchant_div_idx").show()
        amount_buckets(base).show()
        recency_frequency(spark, period).describe().show()
    sanity(final)

    write_hive_table_from_schema(spark, final, TABLE, mode="overwrite")

    path = build_parquet_path(cfg.data_mart_name, cfg.AREA_TXN, run_date, period)
    # Coalesce to reduce small files on HDFS write
    final.coalesce(10).write.mode("overwrite").partitionBy("period").parquet(path)
    base.unpersist()
    print("txn behavior done", path, round(time.time() - t0, 1))
    return path


def compare_entropy(spark: SparkSession, period: str, sample_n: int = 20) -> None:
    # spot check: spark entropy vs python entropy on a few customers
    lower = date_minus_days(period_start(period), 90)
    rows = spark.sql(f"""
        SELECT a.cust_id, c.mcc_cd, count(*) AS n
        FROM {RAW_CARD} c JOIN {CORE_ACCT} a ON c.acct_id = a.acct_id
        WHERE c.load_date >= '{lower}'
        GROUP BY a.cust_id, c.mcc_cd
    """).take(sample_n * 10)
    by_cust = {}
    for r in rows:
        by_cust.setdefault(r["cust_id"], []).append(r["n"])
    for cid, counts in list(by_cust.items())[:sample_n]:
        print(cid, len(counts), round(entropy_py(counts), 4))


if __name__ == "__main__":
    spark = generate_spark_instance(total_memory=60, total_vcpu=4, app_name="ftr_txn_behavior")
    main(spark)
    spark.stop()
