import os, copy, time
import sys
import json
import datetime

from pyspark.sql import DataFrame as DF, SparkSession
from pyspark.sql import SQLContext
from pyspark.sql import Window
import pyspark.sql.functions as F
from pyspark.sql.types import ShortType, ByteType, StringType, DecimalType

from sparkprofile.create_spark_instance import generate_spark_instance
from lakeio.io import write_hive_table_from_schema, write_table_from_schema, invalidate_impala
from lakeio.get_schema import get_schema
from synthmart.features.feature_utils import *
from synthmart.features.feature_utils import build_parquet_path, fill_nulls
from synthmart.features import feature_config as cfg
from synthmart.data_engineering.utils import (
    period_from_date,
    month_end_list,
    date_minus_days,
    timed,
)


# Creating variables
data_mart_name = cfg.data_mart_name
CORE = cfg.CORE_DB
FEAT = cfg.FEATURE_DB
TARGET = "SYNTH_FEATURES.ftr_customer_360"

C360_COLS = ["cust_id", "segment_cd", "age_yrs", "tenure_months", "product_cnt", "total_bal",
             "total_rev_12m", "digital_flag", "region_cd", "period"]

# stage methods run in this order, each returns one DataFrame keyed by cust_id
STAGES = [
    "stage_customer_base",
    "stage_household",
    "stage_branch_region",
    "stage_product_holdings",
    "stage_deposit",
    "stage_credit",
    "stage_revenue",
    "stage_digital",
    "stage_txn",
    "stage_channel_usage",
    "stage_daily_balance_check",
    "stage_tenure_buckets",
]

# the dates we rebuilt for the 2025 refresh
dates = ["2025-07-27"]
# dates = ["2025-04-27", "2025-05-25", "2025-06-29", "2025-07-27"]
# dates = ["2024-10-27", "2024-11-24", "2024-12-29", "2025-01-26", "2025-02-23", "2025-03-30"]
# dates = ["2024-06-30", "2024-07-28", "2024-08-25", "2024-09-29"]

# region codes the branch feed sometimes sends in lower case or with old names
REGION_FIX = {"ne": "NE", "se": "SE", "mw": "MW", "w": "WE", "west": "WE", "central": "MW"}

DIGITAL_LOGIN_DAYS_MIN = 1       # at least one login day in the month = digital customer
AGE_MIN, AGE_MAX = 18, 105
MAX_PRODUCT_CNT = 40


def path_for(area, run_date, period):
    # same pattern the upstream builders use
    return "/tables/" + str(data_mart_name) + "/" + area + "/FD_" + area + "_" + str(run_date) + "/" + str(period) + ".parquet"


class Customer360(object):

    def __init__(self, spark, run_date, period=None, debug=False):

        self.spark = spark

        self.run_date = run_date

        self.period = period or period_from_date(run_date)

        self.debug = debug

        self.frames = {}

        self.counts = {}

        self.sql_ctx = SQLContext(spark.sparkContext)


    def _log(self, *args):

        if self.debug:
            print("[c360 %s]" % self.period, *args)


    def stage_customer_base(self, dt):

        # active customers only, one row per cust_id
        df = self.spark.sql(f"""
            SELECT cust_id, full_nm, segment_cd, branch_id, region_cd,
                   age_yrs, tenure_months, household_id, is_active
            FROM {CORE}.core_customer_dim
            WHERE is_active = 1
              AND cust_id IS NOT NULL
        """)

        df = df.withColumn("segment_cd", F.when(F.col("segment_cd").isin(cfg.C360_SEGMENTS), F.col("segment_cd"))
                           .otherwise(F.lit("UNK")))

        df = df.withColumn("age_yrs", F.when((F.col("age_yrs") < AGE_MIN) | (F.col("age_yrs") > AGE_MAX), F.lit(None))
                           .otherwise(F.col("age_yrs")))

        self._log("customer base built for", dt)

        return df.drop("full_nm", "is_active")


    def stage_household(self, dt):

        hh = self.spark.sql(f"""
            SELECT h.cust_id, h.household_id AS hh_id, h.hh_role_cd, h.hh_size,
                   CASE WHEN h.hh_role_cd = 'PRIMARY' THEN 1 ELSE 0 END AS is_hh_primary
            FROM {CORE}.core_household h
        """)

        # a customer can appear in two households after a merge, keep the bigger one
        w = Window.partitionBy("cust_id").orderBy(F.desc("hh_size"), F.asc("hh_id"))

        hh = hh.withColumn("rn", F.row_number().over(w)).where("rn = 1").drop("rn")

        return hh.select("cust_id", "hh_role_cd", "hh_size", "is_hh_primary")


    def stage_branch_region(self, dt):

        br = self.spark.table(CORE + ".core_branch_dim").select(
            "branch_id", F.col("region_cd").alias("br_region_cd"), "market_cd")

        mapping = F.create_map(*[x for k, v in REGION_FIX.items() for x in (F.lit(k), F.lit(v))])

        br = br.withColumn("br_region_cd", F.coalesce(mapping[F.lower(F.col("br_region_cd"))],
                                                      F.upper(F.col("br_region_cd"))))

        base = self.frames.get("stage_customer_base")

        if base is None:
            base = self.stage_customer_base(dt)

        # branch dim is tiny
        out = base.select("cust_id", "branch_id").join(F.broadcast(br), "branch_id", "left").drop("branch_id")

        return out


    def stage_product_holdings(self, dt):

        ph = self.spark.sql(
            "SELECT cust_id, "
            "sum(acct_cnt) AS acct_cnt, "
            "count(DISTINCT CASE WHEN holding_flag = 1 THEN product_family END) AS product_cnt, "
            "max(tenure_months) AS max_product_tenure "
            "FROM " + CORE + ".core_product_holdings "
            "WHERE period = '" + self.period + "' "
            "GROUP BY cust_id"
        )

        ph = ph.withColumn("product_cnt", F.least(F.col("product_cnt"), F.lit(MAX_PRODUCT_CNT)).cast(ShortType()))

        return ph


    def stage_deposit(self, dt):

        path = path_for(cfg.AREA_DEPOSIT, dt, self.period)

        print("reading", path)

        dep = self.spark.read.parquet(path)

        dep = dep.withColumn(
            "dep_bal",
            F.coalesce(F.col("dda_avg_bal"), F.lit(0)) + F.coalesce(F.col("sav_avg_bal"), F.lit(0))
            + F.coalesce(F.col("cd_avg_bal"), F.lit(0)),
        )

        return dep.select("cust_id", "dep_bal", "dda_avg_bal", "sav_avg_bal", "cd_avg_bal", "bal_trend_3m")


    def stage_credit(self, dt):

        path = build_parquet_path(data_mart_name, cfg.AREA_CREDIT, dt, self.period)

        cr = self.spark.read.parquet(path)

        cr = cr.withColumn("credit_bal", F.coalesce(F.col("loan_bal"), F.lit(0)) + F.coalesce(F.col("card_bal"), F.lit(0)))

        return cr.select("cust_id", "credit_bal", "bureau_score", "utilization_pct", "dpd_max")


    def stage_revenue(self, dt):

        path = build_parquet_path(data_mart_name, cfg.AREA_REVENUE, dt, self.period)

        rev = self.spark.read.parquet(path)

        return rev.select("cust_id", "total_rev_12m", "rev_rank")


    def stage_digital(self, dt):

        dg = self.spark.sql(f"""
            SELECT cust_id, login_days, mobile_share, engagement_band,
                   CASE WHEN login_days >= {DIGITAL_LOGIN_DAYS_MIN} THEN 1 ELSE 0 END AS digital_flag
            FROM {FEAT}.ftr_digital_engagement
            WHERE period = '{self.period}'
        """)

        return dg


    def stage_txn(self, dt):

        path = build_parquet_path(data_mart_name, cfg.AREA_TXN, dt, self.period)

        try:
            tx = self.spark.read.parquet(path)
        except Exception as e:
            # TXN area was added later, fall back to the hive table for older dates
            print("TXN parquet missing, using hive table", e)
            tx = self.spark.table(FEAT + ".ftr_txn_behavior").where(F.col("period") == self.period)

        return tx.select("cust_id", "txn_cnt_3m", "avg_txn_amt", "merchant_div_idx")


    def stage_channel_usage(self, dt):

        cu = self.spark.sql(f"""
            WITH u AS (
                SELECT cust_id, channel_cd, session_cnt, txn_cnt, last_event_ts,
                       row_number() OVER (PARTITION BY cust_id ORDER BY session_cnt DESC, txn_cnt DESC) AS rn
                FROM {CORE}.core_channel_usage_monthly
                WHERE period = '{self.period}'
            )
            SELECT cust_id,
                   max(CASE WHEN rn = 1 THEN channel_cd END) AS top_channel,
                   sum(session_cnt) AS total_sessions,
                   count(DISTINCT channel_cd) AS channel_cnt,
                   max(last_event_ts) AS last_event_ts
            FROM u
            GROUP BY cust_id
        """)

        return cu


    def stage_daily_balance_check(self, dt):

        # month end ledger balance straight from the daily table, used to sanity check the deposit parquet
        bd = dt

        bal = self.spark.sql(f"""
            SELECT cust_id, sum(ledger_bal) AS ledger_bal_me
            FROM {CORE}.core_daily_balances
            WHERE business_date = '{bd}'
            GROUP BY cust_id
        """)

        return bal


    def stage_tenure_buckets(self, dt):

        base = self.frames.get("stage_customer_base")

        if base is None:
            base = self.stage_customer_base(dt)

        tb = base.select(
            "cust_id",
            F.when(F.col("tenure_months") < 12, "LT1Y")
            .when(F.col("tenure_months") < 36, "1_3Y")
            .when(F.col("tenure_months") < 120, "3_10Y")
            .otherwise("10Y_PLUS").alias("tenure_bucket"),
        )

        return tb


    def stage_rm_coverage(self, dt):

        # not in STAGES yet: RM coverage flags for the commercial book, the channel models read it from stage
        rm = self.spark.sql(f"""
            SELECT cust_id,
                   max(is_primary) AS has_primary_rm,
                   count(DISTINCT a_user_id) AS rm_cnt,
                   concat_ws(',', collect_set(rm_role_cd)) AS rm_roles
            FROM {cfg.STAGE_DB}.stg_rm_portfolio
            WHERE snapshot_month = '{self.period}'
            GROUP BY cust_id
        """)

        return rm


    def stage_product_mix(self, dt):

        # one flag column per product family
        fams = ["DDA", "SAV", "CD", "LOAN", "MORT", "CARD"]

        ph = self.spark.table(CORE + ".core_product_holdings").where(F.col("period") == self.period)

        mix = ph.groupBy("cust_id").pivot("product_family", fams).agg(F.max("holding_flag"))

        for f in fams:
            mix = mix.withColumnRenamed(f, "has_" + f.lower())

        return mix.fillna(0)


    def stage_balance_trend_6m(self, dt):

        months = month_end_list(self.period, 6)

        in_list = ",".join("'%s'" % m for m in months)

        hist = self.spark.sql(
            "SELECT cust_id, period, sum(end_bal) AS end_bal "
            "FROM " + CORE + ".core_monthly_balances "
            "WHERE period IN (" + in_list + ") "
            "GROUP BY cust_id, period"
        )

        w = Window.partitionBy("cust_id").orderBy("period")

        hist = hist.withColumn("first_bal", F.first("end_bal").over(w.rowsBetween(Window.unboundedPreceding, 0)))

        cur = hist.where(F.col("period") == self.period)

        cur = cur.withColumn("bal_chg_6m", F.when(F.col("first_bal") > 0,
                                                  (F.col("end_bal") - F.col("first_bal")) / F.col("first_bal")))

        return cur.select("cust_id", "bal_chg_6m")


    def run_stages(self, dt, stages=None):

        stages = stages or STAGES

        for m in stages:

            t0 = time.time()

            df = getattr(self, m)(dt)

            df = df.cache()

            n = df.count()

            self.counts[m] = n

            print(m, n, "rows", "%.1fs" % (time.time() - t0))

            if self.debug:
                df.printSchema()

            dupes = n - df.select("cust_id").distinct().count()

            if dupes:
                print("WARNING", m, "has", dupes, "duplicate cust_id rows")

            # any column name collision will blow up the join below
            for c in df.columns:
                if c != "cust_id" and any(c in f.columns for f in self.frames.values()):
                    print("column collision", m, c)

            self.frames[m] = df

        return self.frames


    def join_all(self):

        base = self.frames["stage_customer_base"]

        out = base

        for m in STAGES[1:]:

            right = self.frames.get(m)

            if right is None:
                print("skipping", m)
                continue

            keep = [c for c in right.columns if c == "cust_id" or c not in out.columns]

            out = out.join(right.select(*keep), "cust_id", "left")

        print("eeeee")

        return out


    def unpersist_all(self):

        for m, df in self.frames.items():
            df.unpersist()

        self.frames = {}


def derive_c360(wide: DF, period: str) -> DF:
    # total balance = deposits + credit, region falls back to branch region
    out = (
        wide.withColumn("total_bal",
                        (F.coalesce(F.col("dep_bal"), F.lit(0)) + F.coalesce(F.col("credit_bal"), F.lit(0)))
                        .cast(DecimalType(18, 2)))
        .withColumn("region_cd", F.coalesce(F.col("region_cd"), F.col("br_region_cd"), F.lit("UNK")))
        .withColumn("digital_flag", F.coalesce(F.col("digital_flag"), F.lit(0)).cast(ByteType()))
        .withColumn("product_cnt", F.coalesce(F.col("product_cnt"), F.lit(0)))
        .withColumn("total_rev_12m", F.coalesce(F.col("total_rev_12m"), F.lit(0)).cast("decimal(18,2)"))
        .withColumn("period", F.lit(period))
    )
    return out


def balance_reconcile(wide: DF, tol: float = 0.05) -> DF:
    # deposit parquet average balance vs month end ledger balance, flags big gaps only
    return (
        wide.where(F.col("ledger_bal_me").isNotNull() & F.col("dep_bal").isNotNull())
        .withColumn("gap_pct", F.abs(F.col("dep_bal") - F.col("ledger_bal_me")) /
                    F.greatest(F.abs(F.col("ledger_bal_me")), F.lit(1.0)))
        .where(F.col("gap_pct") > tol)
        .select("cust_id", "dep_bal", "ledger_bal_me", "gap_pct")
    )


def null_report(df: DF, cols) -> dict:
    # one pass null count for every column
    exprs = [F.sum(F.when(F.col(c).isNull(), 1).otherwise(0)).alias(c) for c in cols if c in df.columns]
    row = df.agg(*exprs).collect()[0]
    res = row.asDict()
    for c, v in res.items():
        if v:
            print("nulls", c, v)
    return res


def segment_profile(spark: SparkSession, c360: DF) -> None:
    c360.createOrReplaceTempView("v_c360")
    spark.sql("""
        SELECT segment_cd, region_cd,
               count(*) AS cust_cnt,
               avg(total_bal) AS avg_bal,
               avg(total_rev_12m) AS avg_rev,
               avg(product_cnt) AS avg_products,
               avg(digital_flag) AS digital_rate
        FROM v_c360
        GROUP BY segment_cd, region_cd
        ORDER BY cust_cnt DESC
    """).show(50, False)


def compare_with_previous(spark: SparkSession, c360: DF, period: str) -> None:
    prev_period = month_end_list(period, 2)[1]
    prev = spark.sql(f"""
        SELECT segment_cd, count(*) AS prev_cnt, sum(total_bal) AS prev_bal
        FROM {TARGET}
        WHERE period = '{prev_period}'
        GROUP BY segment_cd
    """)
    cur = c360.groupBy("segment_cd").agg(F.count("*").alias("cur_cnt"), F.sum("total_bal").alias("cur_bal"))
    cmp_df = cur.join(prev, "segment_cd", "full_outer")
    rows = cmp_df.collect()
    for r in rows:
        pc = r["prev_cnt"] or 0
        cc = r["cur_cnt"] or 0
        chg = (cc - pc) / float(pc) if pc else None
        print("segment", r["segment_cd"], "prev", pc, "cur", cc, "chg", chg)


def ratio_features(wide: DF) -> DF:
    """Second-stage ratios, only used by the model input job through the debug extract.

    Args:
        wide (DataFrame): The joined wide frame from Customer360.join_all.

    Returns:
        DataFrame: wide plus ratio columns.
    """
    safe = lambda num, den: F.when(F.col(den) > 0, F.col(num) / F.col(den)).otherwise(F.lit(None))
    out = (
        wide.withColumn("rev_per_bal", safe("total_rev_12m", "total_bal"))
        .withColumn("bal_per_product", safe("total_bal", "product_cnt"))
        .withColumn("credit_share", safe("credit_bal", "total_bal"))
        .withColumn("dep_share", safe("dep_bal", "total_bal"))
        .withColumn("sessions_per_login_day", safe("total_sessions", "login_days"))
    )
    return out


def lifecycle_stage(wide: DF) -> DF:
    # rough lifecycle used in the marketing deck, CASE order matters
    return wide.withColumn(
        "lifecycle",
        F.expr("""
            CASE WHEN tenure_months < 6 THEN 'ONBOARDING'
                 WHEN tenure_months < 24 AND product_cnt <= 1 THEN 'EARLY_SINGLE'
                 WHEN tenure_months < 24 THEN 'EARLY_MULTI'
                 WHEN bal_trend_3m < -0.25 THEN 'DECLINING'
                 WHEN product_cnt >= 4 THEN 'DEEP'
                 ELSE 'ESTABLISHED' END
        """),
    )


def household_rollup(c360: DF, hh: DF) -> DF:
    # household level totals, debug only
    return (
        c360.join(hh.select("cust_id", "hh_size", "is_hh_primary"), "cust_id", "left")
        .join(c360.select("cust_id").withColumnRenamed("cust_id", "cid"), F.col("cust_id") == F.col("cid"), "left")
        .groupBy("segment_cd", "hh_size")
        .agg(F.count("*").alias("cust_cnt"), F.sum("total_bal").alias("hh_bal"), F.avg("product_cnt").alias("avg_prod"))
    )


def mean_drift(curr: DF, prev: DF, cols) -> dict:
    # very rough drift check: relative change in the mean of each numeric column
    res = {}
    for c in cols:
        if c not in curr.columns or c not in prev.columns:
            continue
        a = curr.agg(F.avg(c)).first()[0]
        b = prev.agg(F.avg(c)).first()[0]
        if a is None or b in (None, 0):
            continue
        res[c] = round((a - b) / abs(b), 4)
    for c, v in sorted(res.items(), key=lambda kv: -abs(kv[1])):
        flag = "  <-- check" if abs(v) > 0.2 else ""
        print("mean drift %-20s %8.4f%s" % (c, v, flag))
    return res


def previous_parquet(spark: SparkSession, run_date: str, period: str):
    # the C360 parquet from the previous run date (dates list is newest last)
    prev_period = month_end_list(period, 2)[1]
    prev_date = date_minus_days(run_date, 28)
    # hdfs://synthns/tables/SYNTH_MART/C360 was the old fully qualified location, nameservice is implied now
    path = build_parquet_path(data_mart_name, cfg.AREA_C360, prev_date, prev_period)
    try:
        return spark.read.parquet(path)
    except Exception:
        print("no previous C360 parquet at", path)
        return None


def parquet_exists(path: str) -> bool:
    # hdfs dfs -test would be better but the edge node blocks subprocess in some queues
    cmd = "hdfs dfs -test -d " + path
    if os.getenv("DRY_RUN", "1") != "0":
        print("DRY_RUN:", cmd)
        return True
    return os.system(cmd) == 0


def export_profile(c360: DF, out_dir: str = "output") -> str:
    # small json profile kept next to the job logs
    if not os.path.exists(out_dir):
        os.makedirs(out_dir)
    stats = c360.describe("total_bal", "total_rev_12m", "product_cnt", "tenure_months")
    prof = {}
    for r in stats.collect():
        prof[r["summary"]] = {k: v for k, v in r.asDict().items() if k != "summary"}
    path = os.path.join(out_dir, "c360_profile.json")
    with open(path, "w") as fh:
        json.dump(prof, fh, indent=2, default=str)
    return path


# old single-shot join from the notebook, replaced by the staged builder
# def old_join(spark, period):
#     c = spark.table("SYNTH_CORE.core_customer_dim")
#     ph = spark.table("SYNTH_CORE.core_product_holdings").where("period = '" + period + "'")
#     ph = ph.groupBy("cust_id").agg(F.countDistinct("product_family").alias("product_cnt"))
#     bal = spark.table("SYNTH_CORE.core_monthly_balances").where("period = '" + period + "'")
#     bal = bal.groupBy("cust_id").agg(F.sum("avg_bal").alias("total_bal"))
#     rev = spark.table("SYNTH_CORE.core_revenue_monthly")
#     rev = rev.groupBy("cust_id").agg(F.sum("total_rev").alias("total_rev_12m"))
#     out = c.join(ph, "cust_id", "left").join(bal, "cust_id", "left").join(rev, "cust_id", "left")
#     out = out.withColumn("digital_flag", F.lit(0))
#     return out


def schema_check(final: DF) -> None:
    expected = get_schema(TARGET)
    got = dict(final.dtypes)
    for f in expected.fields:
        if f.name not in got:
            print("missing", f.name)
        elif f.dataType.simpleString() != got[f.name]:
            print("type differs", f.name, f.dataType.simpleString(), got[f.name])


class C360Validator(object):

    def __init__(self, df, period):

        self.df = df

        self.period = period

        self.errors = []

        self.warnings = []


    def check_keys(self):

        n = self.df.count()

        d = self.df.select("cust_id").distinct().count()

        if n != d:
            self.errors.append("duplicate cust_id: %s rows vs %s distinct" % (n, d))

        if self.df.where(F.col("cust_id").isNull()).count():
            self.errors.append("null cust_id")

        return self


    def check_ranges(self):

        bad_age = self.df.where((F.col("age_yrs") < AGE_MIN) | (F.col("age_yrs") > AGE_MAX)).count()

        if bad_age:
            self.warnings.append("age out of range: %s" % bad_age)

        bad_prod = self.df.where(F.col("product_cnt") > MAX_PRODUCT_CNT).count()

        if bad_prod:
            self.errors.append("product_cnt above cap: %s" % bad_prod)

        neg_ten = self.df.where(F.col("tenure_months") < 0).count()

        if neg_ten:
            self.warnings.append("negative tenure: %s" % neg_ten)

        return self


    def check_flags(self):

        vals = [r[0] for r in self.df.select("digital_flag").distinct().collect()]

        for v in vals:
            if v not in (0, 1):
                self.errors.append("digital_flag value %s" % v)

        return self


    def check_segments(self):

        segs = self.df.groupBy("segment_cd").count()

        unknown = segs.where(~F.col("segment_cd").isin(cfg.C360_SEGMENTS)).count()

        if unknown:
            self.warnings.append("unexpected segments: %s" % unknown)

        return self


    def report(self, fail=True):

        for w in self.warnings:
            print("WARN:", w)

        for e in self.errors:
            print("ERROR:", e)

        if fail and self.errors:
            raise ValueError("C360 validation failed for %s: %s" % (self.period, self.errors))

        return len(self.errors) == 0


def history_frame(spark: SparkSession, run_dates=None) -> DF:
    # stack the C360 parquet for every date we have, for the trend charts
    run_dates = run_dates or dates
    hist = None
    for dt in run_dates:
        p = period_from_date(dt)
        path = build_parquet_path(data_mart_name, cfg.AREA_C360, dt, p)
        try:
            df = spark.read.parquet(path)
        except Exception as e:
            print("skip", path, e)
            continue
        df = df.select(*[c for c in C360_COLS if c in df.columns])
        hist = df if hist is None else hist.unionByName(df)
    if hist is not None:
        hist = hist.cache()
        print("history rows", hist.count())
    return hist


def legacy_extract(builder: Customer360, c360: DF) -> DF:
    # the old BI extract still goes through the SQLContext the notebook used
    c360.registerTempTable("c360_legacy")
    return builder.sql_ctx.sql("""
        SELECT cust_id, segment_cd, region_cd, total_bal, total_rev_12m
        FROM c360_legacy
        WHERE total_bal > 0
    """)


def write_c360(spark: SparkSession, final: DF, run_date: str, period: str) -> str:
    out = final.select(*C360_COLS)
    write_hive_table_from_schema(spark, out, TARGET, mode="overwrite")
    path = build_parquet_path(data_mart_name, cfg.AREA_C360, run_date, period)
    # write_table_from_schema handles the period partition and the schema conform
    write_table_from_schema(out, path, TARGET, mode="overwrite")
    invalidate_impala(TARGET)
    print("wrote", path)
    return path


@timed
def build_for_date(spark: SparkSession, dt: str, debug: bool = False) -> str:
    period = period_from_date(dt)
    print("#" * 60)
    print("customer 360 for", dt, period)
    builder = Customer360(spark, dt, period, debug=debug)
    builder.run_stages(dt)
    wide = builder.join_all()
    wide = derive_c360(wide, period)
    wide = wide.persist()
    print(wide.count())

    gaps = balance_reconcile(wide)
    print("balance gaps over 5%:", gaps.count())

    final = fill_nulls(wide.select(*C360_COLS), skip=("cust_id", "period", "age_yrs", "tenure_months"))
    null_report(final, C360_COLS)
    C360Validator(final, period).check_keys().check_ranges().check_flags().check_segments().report()
    schema_check(final)
    if os.getenv("C360_LEGACY_EXTRACT", "0") == "1":
        legacy_extract(builder, final).show(5)
    segment_profile(spark, final)
    compare_with_previous(spark, final, period)

    if debug:
        # extra stages and ratios, printed only
        extra = builder.run_stages(dt, ["stage_rm_coverage", "stage_product_mix", "stage_balance_trend_6m"])
        print("extra stages:", list(extra))
        rat = lifecycle_stage(ratio_features(wide))
        rat.groupBy("lifecycle").count().show()
        household_rollup(final, builder.frames["stage_household"]).show(20)
        prev = previous_parquet(spark, dt, period)
        if prev is not None:
            mean_drift(final, prev, ["total_bal", "total_rev_12m", "product_cnt", "digital_flag"])
        print(export_profile(final))

    path = write_c360(spark, final, dt, period)
    wide.unpersist()
    builder.unpersist_all()
    return path


def rebuild_missing(spark: SparkSession, run_dates=None) -> list:
    # rebuild only the dates whose upstream parquet areas all exist
    run_dates = run_dates or dates
    built = []
    for dt in run_dates:
        p = period_from_date(dt)
        needed = [build_parquet_path(data_mart_name, a, dt, p) for a in (cfg.AREA_CREDIT, cfg.AREA_DEPOSIT, cfg.AREA_REVENUE)]
        missing = [x for x in needed if not parquet_exists(x)]
        if missing:
            print("skipping", dt, "missing", missing)
            continue
        built.append(build_for_date(spark, dt))
    return built


def main(spark: SparkSession, run_dates=None, debug: bool = False):
    run_dates = run_dates or dates
    out = []
    for dt in run_dates:
        out.append(build_for_date(spark, dt, debug))
    print(json.dumps(out, indent=1))
    return out


def segment_slices(c360: DF) -> dict:
    # per segment counts and balance totals, used in the run summary email
    out = {}
    for seg in cfg.C360_SEGMENTS:
        sub = c360.where(F.col("segment_cd") == seg)
        agg = sub.agg(F.count("*").alias("n"), F.sum("total_bal").alias("bal"), F.avg("digital_flag").alias("dig")).first()
        out[seg] = {"n": agg["n"], "bal": float(agg["bal"] or 0), "digital_rate": float(agg["dig"] or 0)}
    return out


def run_summary(paths, slices=None) -> str:
    # plain text summary, the scheduler mails stdout to the team
    lines = ["customer 360 run " + datetime.datetime.now().strftime("%Y-%m-%d %H:%M")]
    for p in paths:
        lines.append("  wrote " + p)
    for seg, v in (slices or {}).items():
        lines.append("  %-5s n=%-10s bal=%-16.2f digital=%.3f" % (seg, v["n"], v["bal"], v["digital_rate"]))
    txt = "\n".join(lines)
    print(txt)
    return txt


def _args(argv):
    import argparse
    p = argparse.ArgumentParser(description="Build SYNTH_FEATURES.ftr_customer_360 and the C360 parquet area")
    p.add_argument("dates", nargs="*", help="run dates yyyy-mm-dd (default: the dates list in this module)")
    p.add_argument("--debug", action="store_true", help="run the extra stages and print profiles")
    p.add_argument("--only-missing", action="store_true", help="skip dates whose upstream parquet is missing")
    return p.parse_args(argv)


if __name__ == "__main__":
    args = _args(sys.argv[1:])
    spark = generate_spark_instance(total_memory=200, total_vcpu=8, app_name="ftr_customer_360")
    if args.only_missing:
        paths = rebuild_missing(spark, args.dates or None)
    else:
        paths = main(spark, args.dates or None, debug=args.debug or cfg.DEBUG)
    run_summary(paths)
    spark.stop()
