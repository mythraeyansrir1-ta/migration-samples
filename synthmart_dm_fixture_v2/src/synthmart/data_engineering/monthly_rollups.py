import os, sys, time
from functools import reduce

from pyspark.sql import DataFrame as DF, SparkSession
from pyspark.sql import Window
import pyspark.sql.functions as F
from pyspark.sql.types import ShortType

from sparkprofile.create_spark_instance import generate_spark_instance
from lakeio.io import write_hive_table_from_schema, invalidate_impala
from lakeio.get_schema import get_schema
from synthmart.data_engineering.utils import month_end_list, period_from_date, timed
from synthmart.data_engineering.utils import *


# Creating variables
DEFAULT_PERIOD = "202507"
N_PERIODS = 1                       # set to 13 for a full rebuild
CORE = "SYNTH_CORE"

# annual NII rates by product family (finance sends these once a year)
NII_RATES = {"DDA": 0.021, "SAV": 0.012, "CD": 0.008, "LOAN": 0.034, "MORT": 0.017, "CARD": 0.11}
FEE_TXN_TYPES = ["FEE", "SVC", "OD", "WIRE_FEE"]
DEBIT_TYPES = ["DR", "WD", "POS", "ATM", "ACH_DR"]
CREDIT_TYPES = ["CR", "DEP", "ACH_CR", "XFER_IN"]

ROLLUPS = ["monthly_balances", "txn_monthly", "product_holdings", "revenue_monthly", "channel_usage_monthly"]

# periods that were rebuilt after the Q1 restatement
# RESTATED = ["202501", "202502", "202503"]


def period_bounds(period):
    y, m = int(period[:4]), int(period[4:])
    start = "%04d-%02d-01" % (y, m)
    ny, nm = (y + 1, 1) if m == 12 else (y, m + 1)
    nxt = "%04d-%02d-01" % (ny, nm)
    return start, nxt


class MonthlyRollups(object):

    def __init__(self, spark, period):

        self.spark = spark

        self.period = period

        self.start, self.next_start = period_bounds(period)

        self.frames = {}


    def build_monthly_balances(self):

        # month end balance = last business day row of the month
        df = self.spark.sql(f"""
            WITH daily AS (
                SELECT cust_id, product_family, business_date,
                       sum(ledger_bal) AS bal
                FROM SYNTH_CORE.core_daily_balances
                WHERE business_date >= '{self.start}' AND business_date < '{self.next_start}'
                GROUP BY cust_id, product_family, business_date
            ),
            ranked AS (
                SELECT d.*,
                       row_number() OVER (PARTITION BY cust_id, product_family ORDER BY business_date DESC) AS rn
                FROM daily d
            )
            SELECT cust_id, product_family,
                   to_date(max(business_date)) AS month_end_dt,
                   CAST(avg(bal) AS DECIMAL(18,2)) AS avg_bal,
                   CAST(max(CASE WHEN rn = 1 THEN bal END) AS DECIMAL(18,2)) AS end_bal,
                   CAST(max(bal) AS DECIMAL(18,2)) AS max_bal,
                   CAST(min(bal) AS DECIMAL(18,2)) AS min_bal,
                   '{self.period}' AS period
            FROM ranked
            GROUP BY cust_id, product_family
        """)

        return df


    def build_txn_monthly(self):

        txn = self.spark.table("SYNTH_STAGE.stg_txn_enriched").where(F.col("txn_month") == self.period)

        out = (
            txn.groupBy("cust_id", "channel_cd")
            .agg(
                F.count("txn_id").alias("txn_cnt"),
                F.sum("txn_amt").cast("decimal(18,2)").alias("txn_amt"),
                F.sum(F.when(F.col("txn_type_cd").isin(DEBIT_TYPES), 1).otherwise(0)).alias("debit_cnt"),
                F.sum(F.when(F.col("txn_type_cd").isin(CREDIT_TYPES), 1).otherwise(0)).alias("credit_cnt"),
            )
            .where(F.col("cust_id").isNotNull())
            .withColumn("period", F.lit(self.period))
        )

        return out


    def build_product_holdings(self):

        hold = self.spark.sql(
            "SELECT h.cust_id, h.product_family, sum(h.acct_cnt) AS acct_cnt, "
            "min(h.first_open_dt) AS first_open_dt "
            "FROM SYNTH_STAGE.stg_product_holdings h "
            "WHERE h.snapshot_month = '" + self.period + "' "
            "GROUP BY h.cust_id, h.product_family"
        )

        out = (
            hold.withColumn("acct_cnt", F.col("acct_cnt").cast(ShortType()))
            .withColumn("holding_flag", F.when(F.col("acct_cnt") > 0, 1).otherwise(0).cast("tinyint"))
            .withColumn("tenure_months",
                        F.floor(F.months_between(F.to_date(F.lit(self.next_start)), F.col("first_open_dt"))))
            .drop("first_open_dt")
            .withColumn("period", F.lit(self.period))
        )

        return out


    def build_revenue_monthly(self):

        bal = self.frames.get("monthly_balances")
        if bal is None:
            bal = self.spark.table(CORE + ".core_monthly_balances").where(F.col("period") == self.period)

        rate_case = "CASE " + " ".join(
            ["WHEN product_family = '%s' THEN %s" % (k, v) for k, v in NII_RATES.items()]) + " ELSE 0.0 END"

        nii = (
            bal.withColumn("rate", F.expr(rate_case))
            .withColumn("nii_amt", F.round(F.col("avg_bal") * F.col("rate") / 12, 2))
            .select("cust_id", "product_family", "nii_amt")
        )

        fee_list = ",".join("'" + x + "'" for x in FEE_TXN_TYPES)
        fees = self.spark.sql(f"""
            SELECT t.cust_id, coalesce(a.product_family, 'OTHER') AS product_family,
                   sum(abs(t.txn_amt)) AS fee_amt
            FROM SYNTH_STAGE.stg_txn_enriched t
            LEFT JOIN {CORE}.core_account_dim a ON t.acct_id = a.acct_id
            WHERE t.txn_month = '{self.period}'
              AND t.txn_type_cd IN ({fee_list})
            GROUP BY t.cust_id, coalesce(a.product_family, 'OTHER')
        """)

        rev = (
            nii.join(fees, ["cust_id", "product_family"], "full_outer")
            .fillna(0, ["nii_amt", "fee_amt"])
            .withColumn("total_rev", F.col("nii_amt") + F.col("fee_amt"))
            .withColumn("period", F.lit(self.period))
        )

        return rev


    def build_channel_usage_monthly(self):

        ev = (
            self.spark.table("SYNTH_STAGE.stg_channel_events")
            .where((F.col("event_date") >= self.start) & (F.col("event_date") < self.next_start))
            .groupBy("cust_id", "channel_cd")
            .agg(F.countDistinct("event_id").alias("session_cnt"), F.max("event_ts").alias("last_event_ts"))
        )
        txn = self.frames.get("txn_monthly")
        if txn is None:
            txn = self.build_txn_monthly()

        out = (
            ev.join(txn.select("cust_id", "channel_cd", "txn_cnt"), ["cust_id", "channel_cd"], "full_outer")
            .fillna(0, ["session_cnt", "txn_cnt"])
            .withColumn("period", F.lit(self.period))
        )

        return out


    def run(self):

        for name in ROLLUPS:
            t0 = time.time()
            df = getattr(self, "build_" + name)()
            self.frames[name] = df.cache()
            print(name, self.frames[name].count(), "rows in %.1fs" % (time.time() - t0))

        return self.frames


    def unpersist(self):

        for df in self.frames.values():
            df.unpersist()


def check_against_catalog(frames, period):
    # compare built columns with the catalog schema before writing
    problems = []
    for name, df in frames.items():
        expected = [f.name for f in get_schema(CORE + ".core_" + name).fields]
        extra = [c for c in df.columns if c not in expected]
        missing = [c for c in expected if c not in df.columns]
        if extra or missing:
            problems.append((name, extra, missing))
        print(name, "cols:", len(df.schema.fields))
    print("period", period, "schema problems:", problems)
    return problems


def write_rollups(spark, frames, period):
    # balances and txn monthly go through INSERT OVERWRITE so a rerun replaces only that period
    frames["monthly_balances"].createOrReplaceTempView("v_monthly_bal")
    spark.sql(f"""
        INSERT OVERWRITE TABLE SYNTH_CORE.core_monthly_balances PARTITION (period = '{period}')
        SELECT cust_id, product_family, month_end_dt, avg_bal, end_bal, max_bal, min_bal
        FROM v_monthly_bal
    """)

    (frames["txn_monthly"]
     .select("cust_id", "channel_cd", "txn_cnt", "txn_amt", "debit_cnt", "credit_cnt", "period")
     .write.mode("overwrite").insertInto(CORE + ".core_txn_monthly"))

    write_hive_table_from_schema(spark, frames["product_holdings"], CORE + ".core_product_holdings", mode="overwrite")
    write_hive_table_from_schema(spark, frames["revenue_monthly"], CORE + ".core_revenue_monthly", mode="overwrite")
    write_hive_table_from_schema(spark, frames["channel_usage_monthly"], CORE + ".core_channel_usage_monthly",
                                 mode="overwrite")


def balance_tie_out(spark, frames, period, tolerance=0.005):
    """Compares month end balances with the last daily balance load of the month.

    Args:
        spark (SparkSession): Active session.
        frames (dict): Rollup frames for the period.
        period (str): yyyymm.
        tolerance (float): Allowed relative difference.

    Returns:
        bool: True when the totals agree within tolerance.
    """
    mb = frames["monthly_balances"].agg(F.sum("end_bal").alias("t"), F.max("month_end_dt").alias("d")).first()
    if mb["d"] is None:
        print("no month end date for", period)
        return False
    daily = (
        spark.table(CORE + ".core_daily_balances")
        .where(F.col("business_date") == mb["d"].strftime("%Y-%m-%d"))
        .agg(F.sum("ledger_bal").alias("t"))
        .first()
    )
    a, b = float(mb["t"] or 0), float(daily["t"] or 0)
    rel = abs(a - b) / max(abs(b), 1.0)
    print("period", period, "month end", a, "daily", b, "rel diff %.5f" % rel)
    return rel <= tolerance


def channel_mix(frames, period):
    # share of transactions by channel, the digital team asks for it every month
    tm = frames["txn_monthly"]
    tot = tm.agg(F.sum("txn_cnt").alias("t")).first()["t"] or 1
    mix = (
        tm.groupBy("channel_cd").agg(F.sum("txn_cnt").alias("txn_cnt"))
        .withColumn("share", F.round(F.col("txn_cnt") / F.lit(tot), 4))
        .orderBy(F.col("txn_cnt").desc())
    )
    print("channel mix for", period)
    mix.show(20, False)
    return mix


def holdings_per_customer(frames):
    # average product families held, by holding flag (sanity only)
    ph = frames["product_holdings"]
    ph.groupBy("cust_id").agg(F.sum("holding_flag").alias("fam_cnt")) \
        .agg(F.avg("fam_cnt").alias("avg_families"), F.max("fam_cnt").alias("max_families")).show()


def revenue_trend(spark, periods):
    # Stack the per-period revenue totals into one frame for a quick trend print
    frames = []
    for p in periods:
        frames.append(
            spark.table(CORE + ".core_revenue_monthly").where(F.col("period") == p)
            .agg(F.sum("total_rev").alias("total_rev"), F.countDistinct("cust_id").alias("cust_cnt"))
            .withColumn("period", F.lit(p))
        )
    if not frames:
        return None
    trend = reduce(DF.unionByName, frames).orderBy("period")
    trend.show(len(periods), False)
    return trend


@timed
def main(spark, period=None, n_periods=N_PERIODS):
    period = period or os.getenv("SYNTH_PERIOD", DEFAULT_PERIOD)
    periods = month_end_list(period, n_periods)
    print("rolling up periods:", periods)

    for p in periods:
        r = MonthlyRollups(spark, p)
        frames = r.run()
        check_against_catalog(frames, p)
        if not balance_tie_out(spark, frames, p):
            print("WARNING: month end balances do not tie to the daily load for", p)
        channel_mix(frames, p)
        holdings_per_customer(frames)
        write_rollups(spark, frames, p)
        r.unpersist()
        print("eeeee done", p)

    revenue_trend(spark, month_end_list(period, 6))

    for name in ROLLUPS:
        invalidate_impala(CORE + ".core_" + name)


if __name__ == "__main__":
    spark = generate_spark_instance(total_memory=160, total_vcpu=12)
    p = sys.argv[1] if len(sys.argv) > 1 else None
    n = int(sys.argv[2]) if len(sys.argv) > 2 else N_PERIODS
    main(spark, p, n)
    spark.stop()
