#####################################################################################################
# Attrition model - model input + delta features
#
#   --stage model_input : 12 feature families per run date (getattr loop, one cached frame per family),
#                         lags / rolling / ratios over the dates, labels -> SYNTH_FEATURES.ftr_model_input
#                         and /tables/SYNTH_MART/MODEL_INPUT/FD_MODEL_INPUT_<run_date>/<period>.parquet
#   --stage delta       : month over month deltas of the model input -> SYNTH_FEATURES.ftr_delta_features
#                         and /tables/SYNTH_MART/DELTA/FD_DELTA_<run_date>/<period>.parquet
#   --stage all         : both, in that order (what the monthly Oozie workflow runs)
#
# 2025-08: features/build_model_input.py, features/feature_sets.py, features/label_builder.py and
#          delta_features/*.py merged into this module. The CHANNEL_COMM / CHANNEL_CONS frames are gone
#          (channel models retired), channel usage now comes straight from core_channel_usage_monthly.
#####################################################################################################
import os, copy, time
import sys
import argparse
import functools
from datetime import datetime

from pyspark import SparkContext
from pyspark.sql import DataFrame as DF, SparkSession
import pyspark.sql.functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import *
import pyspark.sql.functions as F  # noqa: F811

from synthmart.ml_model import config
from synthmart.ml_model.config import spark_model_config
from synthmart.ml_model.ml_utils import session_init
from synthmart.ml_model.ml_utils import (
    to_period,
    prior_period,
    next_period,
    last_sunday,
    build_parquet_path,
    delta_path,
    checking_dataframe_values,
    cast_decimals_to_double,
)
from synthmart.data_engineering.utils import (
    period_from_date,
    month_end_list,
    timed,
)
from lakeio import write_hive_table_from_schema, write_table_from_schema, set_data_config
from lakeio import get_schema
from hive_apply import apply_hive


# Creating variables
data_mart_name = config.data_mart_name
TARGET_TABLE = "SYNTH_FEATURES.ftr_model_input"
DELTA_TABLE = "SYNTH_FEATURES.ftr_delta_features"
HOLDINGS_TBL = "SYNTH_CORE.core_product_holdings"
BUREAU_TBL = "SYNTH_RAW.raw_credit_bureau"
KEY = spark_model_config.key_col
LAG_COLS = ["bureau_score", "utilization_pct", "dpd_max", "loan_bal", "card_bal", "dda_avg_bal", "sav_avg_bal",
            "cd_avg_bal", "total_bal", "product_cnt", "nii_3m", "fee_3m", "total_rev_12m", "txn_cnt_3m",
            "avg_txn_amt", "login_days", "mobile_share", "deposit_cnt", "withdrawal_cnt", "digital_flag"]
ROLL_COLS = ["dda_avg_bal", "sav_avg_bal", "cd_avg_bal", "total_bal", "loan_bal", "card_bal", "utilization_pct",
             "deposit_cnt", "withdrawal_cnt", "avg_txn_amt", "login_days"]
MAX_NULL_SHARE = 0.35
DEBUG = os.getenv("SYNTH_DEBUG", "0") == "1"

# label definition (was label_builder)
OUTCOME_WINDOW_MONTHS = 3
MIN_ACTIVE_BAL = 50.0       # below this the relationship is treated as closed

# delta stage
MIN_ABS_DELTA = 0.0001       # smaller deltas are written as 0
DELTA_COLS = spark_model_config.delta_source_cols
# DELTA_COLS = ["total_bal", "product_cnt", "bureau_score"]     # v1

# old list, before the CHANNEL frames were split
# STAGE_METHODS = ["credit", "deposit", "revenue", "customer_360", "txn_behavior", "digital", "holdings"]
# STAGE_METHODS = [..., "channel_consumer", "channel_commercial", ...]     # until 2025-08

# caps applied before the lags (approx quantiles, per period)
WINSOR_COLS = ["dda_avg_bal", "sav_avg_bal", "cd_avg_bal", "loan_bal", "card_bal", "total_bal",
               "avg_txn_amt", "max_txn_amt", "nii_3m", "fee_3m", "total_rev_12m"]
WINSOR_LOWER = 0.001
WINSOR_UPPER = 0.999

# FEATURE_DESCRIPTIONS moved to docs/model_input_features.md (2025-08), only the extra columns stay here
EXTRA_COLS = ["delinquency_cnt", "inquiries_6m", "total_sessions", "channel_txn_cnt", "top_channel_cd",
              "mobile_sessions", "web_sessions", "branch_sessions", "atm_txn_cnt", "call_cnt"]


def parse_args(argv=None):
    p = argparse.ArgumentParser(description="Builds the attrition model input (one row per cust_id per period) and the delta features")
    p.add_argument("--stage", choices=["model_input", "delta", "all"], default="all", help="which part to run")
    p.add_argument("--run-date", default=config.run_date, help="business run date yyyy-mm-dd")
    p.add_argument("--dates", nargs="*", default=None,
                   help="override spark_model_config.dates; each date must have FD_* parquet under hdfs://synthns/tables already")
    p.add_argument("--skip-write", action="store_true", help="build and validate only")
    p.add_argument("--memory", type=int, default=config.memory, help="executor memory budget in GB")
    return p.parse_args(argv)


#####################################################################################################
# feature families (was features/feature_sets.py)
#####################################################################################################

class attrition_feature_set:
    """One method per feature family. Each takes a run date (yyyy-mm-dd) and returns a DataFrame keyed on cust_id."""

    methods = [
        "credit",
        "deposit",
        "revenue",
        "customer_360",
        "txn_behavior",
        "digital",
        "holdings",
        "balance_range",
        "closed_accounts",
        "region",
        "channel_usage",
        "bureau_attrs",
    ]

    def __init__(self, spark: SparkSession, data_mart_name=None):
        self.spark = spark
        self.data_mart_name = data_mart_name or spark_model_config.data_mart_name

    def _path(self, area, dt):
        period = period_from_date(dt)
        return build_parquet_path(area, dt, period, self.data_mart_name)

    def _parquet(self, area, dt, cols):
        df = self.spark.read.parquet(self._path(area, dt))
        keep = [c for c in cols if c in df.columns]
        return df.select("cust_id", *keep)

    def credit(self, dt) -> DF:
        return self._parquet("CREDIT", dt, ["bureau_score", "utilization_pct", "dpd_max", "loan_bal", "card_bal", "credit_limit"])

    def deposit(self, dt) -> DF:
        return self._parquet("DEPOSIT", dt, ["dda_avg_bal", "sav_avg_bal", "cd_avg_bal", "bal_trend_3m", "deposit_cnt", "withdrawal_cnt"])

    def revenue(self, dt) -> DF:
        return self._parquet("REVENUE", dt, ["nii_3m", "fee_3m", "total_rev_12m", "rev_rank"])

    def customer_360(self, dt) -> DF:
        return self._parquet("C360", dt, ["segment_cd", "age_yrs", "tenure_months", "product_cnt", "total_bal", "digital_flag"])

    def txn_behavior(self, dt) -> DF:
        return self._parquet("TXN", dt, ["avg_txn_amt", "txn_cnt_3m", "max_txn_amt", "merchant_div_idx"])

    def digital(self, dt) -> DF:
        period = period_from_date(dt)
        return self.spark.sql(f"""
            SELECT cust_id, login_days, mobile_share, engagement_band
            FROM SYNTH_FEATURES.ftr_digital_engagement
            WHERE period = '{period}'
        """)

    def holdings(self, dt) -> DF:
        period = period_from_date(dt)
        # pivot product family into holding flags
        h = self.spark.sql(f"""
            SELECT cust_id, lower(product_family) AS fam, max(holding_flag) AS holding_flag
            FROM {HOLDINGS_TBL}
            WHERE period = '{period}' AND product_family <> 'OTHER'
            GROUP BY cust_id, lower(product_family)
        """)
        p = h.groupBy("cust_id").pivot("fam", ["deposit", "card", "loan", "investment"]).agg(F.max("holding_flag"))
        return (p.withColumnRenamed("deposit", "dep_holding_flag")
                 .withColumnRenamed("card", "card_holding_flag")
                 .withColumnRenamed("loan", "loan_holding_flag")
                 .withColumnRenamed("investment", "inv_holding_flag")
                 .fillna(0))

    def balance_range(self, dt) -> DF:
        periods = month_end_list(period_from_date(dt), 3)
        in_list = ",".join(["'%s'" % p for p in periods])
        return self.spark.sql(
            "SELECT cust_id, min(end_bal) AS end_bal_min_3m, max(end_bal) AS end_bal_max_3m "
            "FROM SYNTH_CORE.core_monthly_balances WHERE period IN (" + in_list + ") GROUP BY cust_id"
        )

    def closed_accounts(self, dt) -> DF:
        a = self.spark.table("SYNTH_CORE.core_account_dim")
        a = a.where(F.col("close_dt").isNotNull() & (F.col("close_dt") > F.date_sub(F.lit(dt), 92)) & (F.col("close_dt") <= F.lit(dt)))
        return a.groupBy("cust_id").agg(F.countDistinct("acct_id").alias("closed_acct_cnt_3m"))

    def region(self, dt) -> DF:
        # dimension is not snapshotted, dt unused
        return self.spark.table("SYNTH_CORE.core_customer_dim").select("cust_id", "region_cd").dropDuplicates(["cust_id"])

    def channel_usage(self, dt) -> DF:
        period = period_from_date(dt)
        u = self.spark.table("SYNTH_CORE.core_channel_usage_monthly").where(F.col("period") == period)
        w = Window.partitionBy("cust_id").orderBy(F.col("session_cnt").desc())
        top = u.withColumn("rn", F.row_number().over(w)).where("rn = 1").select("cust_id", F.col("channel_cd").alias("top_channel_cd"))
        tot = u.groupBy("cust_id").agg(F.sum("session_cnt").alias("total_sessions"), F.sum("txn_cnt").alias("channel_txn_cnt"))
        # sessions / transactions per channel (replaces the old CHANNEL_CONS columns)
        piv = (u.groupBy("cust_id")
                .pivot("channel_cd", ["MOBILE", "WEB", "BRANCH", "ATM", "CALL"])
                .agg(F.sum("session_cnt").alias("s"), F.sum("txn_cnt").alias("t")))
        piv = piv.select("cust_id",
                         F.col("MOBILE_s").alias("mobile_sessions"),
                         F.col("WEB_s").alias("web_sessions"),
                         F.col("BRANCH_s").alias("branch_sessions"),
                         F.col("ATM_t").alias("atm_txn_cnt"),
                         F.col("CALL_s").alias("call_cnt"))
        return tot.join(top, "cust_id", "left").join(piv, "cust_id", "left")

    def bureau_attrs(self, dt) -> DF:
        # delinquency / inquiries are not in the CREDIT parquet, latest bureau load of the month
        period = period_from_date(dt)
        return self.spark.sql(f"""
            SELECT cust_id, delinquency_cnt, inquiries_6m
            FROM (
                SELECT cust_id, delinquency_cnt, inquiries_6m,
                       row_number() OVER (PARTITION BY cust_id ORDER BY score_dt DESC, load_date DESC) AS rn
                FROM {BUREAU_TBL}
                WHERE substr(load_date, 1, 6) = '{period}'
            ) b
            WHERE rn = 1
        """)


#####################################################################################################
# labels (was features/label_builder.py)
#####################################################################################################

def active_customers(spark: SparkSession, period: str) -> DF:
    # customers holding at least one product at the observation month
    return spark.sql(f"""
        SELECT cust_id, sum(acct_cnt) AS acct_cnt_obs
        FROM {HOLDINGS_TBL}
        WHERE period = '{period}' AND holding_flag = 1
        GROUP BY cust_id
    """)


def outcome_balances(spark: SparkSession, period: str) -> DF:
    end_period = next_period(period, OUTCOME_WINDOW_MONTHS)
    q = (
        "WITH bal AS ( "
        "  SELECT cust_id, period, sum(end_bal) AS tot_end_bal "
        "  FROM SYNTH_CORE.core_monthly_balances "
        "  WHERE period > '" + period + "' AND period <= '" + end_period + "' "
        "  GROUP BY cust_id, period ) "
        "SELECT cust_id, min(tot_end_bal) AS min_end_bal, max(period) AS last_period FROM bal GROUP BY cust_id"
    )
    return spark.sql(q)


def outcome_holdings(spark: SparkSession, period: str) -> DF:
    end_period = next_period(period, OUTCOME_WINDOW_MONTHS)
    return (spark.table(HOLDINGS_TBL)
            .where(F.col("period") == end_period)
            .groupBy("cust_id")
            .agg(F.max("holding_flag").alias("still_holding")))


def build_labels(spark: SparkSession, run_date: str) -> DF:
    """attrition_flag = 1 when an active customer has no holdings, or balances under MIN_ACTIVE_BAL,
    within OUTCOME_WINDOW_MONTHS after the observation period. Also used by monitoring."""
    period = to_period(run_date)
    base = active_customers(spark, period)
    bal = outcome_balances(spark, period)
    hold = outcome_holdings(spark, period)

    lbl = (base.join(bal, "cust_id", "left")
               .join(hold, "cust_id", "left")
               .withColumn("attrition_flag",
                           F.when(F.col("still_holding").isNull() | (F.col("still_holding") == 0), 1)
                            .when(F.col("min_end_bal") < MIN_ACTIVE_BAL, 1)
                            .otherwise(0).cast("tinyint"))
               .select("cust_id", "attrition_flag")
               .withColumn("period", F.lit(period)))

    # Grabbing one row to check if any values exist
    if len(lbl.take(1)) == 0:
        print("WARNING: no labels for", period, "- outcome window probably not complete yet")
    return lbl


#####################################################################################################
# model input
#####################################################################################################

def log_run_header(run_date, dates):
    # top of the log: what is about to be built
    print("#" * 80)
    print("# build_model_input  run_date=%s  started=%s" % (run_date, datetime.now().strftime("%Y-%m-%d %H:%M:%S")))
    print("# dates: %s" % ", ".join(dates))
    print("# feature methods: %d  lag cols: %d  rolling cols: %d" % (
        len(attrition_feature_set.methods), len(LAG_COLS), len(ROLL_COLS)))
    print("# target: %s + MODEL_INPUT parquet" % TARGET_TABLE)
    print("# memory=%s vcpu=%s" % (config.memory, config.vcpu))
    print("#" * 80)


def missing_config_features(built_cols):
    # config features nobody builds any more (the list in config is never cleaned up)
    exp = set(spark_model_config.feature_cols)
    missing = sorted(exp - set(built_cols))
    if missing:
        print("%d config features not built: %s" % (len(missing), ", ".join(missing[:20])))
    return missing


def null_share_report(df: DF, cols=None) -> dict:
    cols = cols or df.columns
    total = df.count()
    if total == 0:
        return {}
    aggs = [F.sum(F.when(F.col(c).isNull(), 1).otherwise(0)).alias(c) for c in cols]
    row = df.agg(*aggs).first().asDict()
    return {k: float(v) / total for k, v in row.items()}


def _numeric_cols(df: DF):
    numeric = ("int", "bigint", "smallint", "tinyint", "double", "float")
    out = []
    for name, typ in df.dtypes:
        if typ in numeric or typ.startswith("decimal"):
            out.append(name)
    return out


class ModelInputBuilder(object):

    def __init__(self, spark, dates=None):

        self.spark = spark

        self.dates = dates or list(spark_model_config.dates)

        self.feature_set = attrition_feature_set(spark, data_mart_name)

        self.methods = list(attrition_feature_set.methods)

        self.cached = []

        self.stage_frames = {}

        self.timings = {}

    def build_stage(self, dt):

        # one DataFrame per method, joined on cust_id
        stage = None

        for method in self.methods:

            t0 = time.time()

            df = getattr(self.feature_set, method)(dt)

            df = df.cache()

            self.cached.append(df)

            print(method, dt, df.count())

            df.printSchema()

            dupes = [c for c in df.columns if c != KEY and stage is not None and c in stage.columns]

            if dupes:
                print("WARN duplicate columns from", method, dupes)
                df = df.drop(*dupes)

            if stage is None:
                stage = df
            else:
                stage = stage.join(df, on=KEY, how="left")

            self.timings[(method, dt)] = round(time.time() - t0, 1)

        stage = stage.withColumn("period", F.lit(period_from_date(dt))).withColumn("run_date", F.lit(dt))

        return stage

    def build_all(self):

        for dt in self.dates:

            print("eeeee building stage", dt)

            stage = self.build_stage(dt)

            stage = cast_decimals_to_double(stage)

            # stage.write.mode("overwrite").parquet("/tmp/synth_stage_" + dt)   # debug, too slow
        # stage.checkpoint()   # tried 2025-03, the checkpoint dir filled the user quota

            stage.cache()

            self.cached.append(stage)

            print(stage.count())

            self.stage_frames[dt] = stage

        return self.stage_frames

    def union_stages(self):

        frames = [self.stage_frames[d] for d in self.dates if d in self.stage_frames]

        # align columns before the union (some months miss the channel / bureau columns)
        all_cols = []
        for f in frames:
            for c in f.columns:
                if c not in all_cols:
                    all_cols.append(c)

        aligned = []
        for f in frames:
            missing = [c for c in all_cols if c not in f.columns]
            for c in missing:
                f = f.withColumn(c, F.lit(None).cast(DoubleType()))
            aligned.append(f.select(*all_cols))

        unioned = functools.reduce(DF.unionByName, aligned)

        return unioned

    def unpersist_all(self):

        for df in self.cached:
            try:
                df.unpersist()
            except Exception as e:
                print("unpersist failed", e)

        self.cached = []

        self.stage_frames = {}


def add_lag_features(df: DF, cols=LAG_COLS, lags=(1, 2, 3)) -> DF:
    w = Window.partitionBy(KEY).orderBy("period")
    for c in cols:
        if c not in df.columns:
            continue
        for n in lags:
            df = df.withColumn(c + "_l" + str(n), F.lag(F.col(c), n).over(w))
        # delta vs prior month
        df = df.withColumn(c + "_d1", F.col(c) - F.col(c + "_l1"))
    return df


def add_rolling_features(df: DF, cols=ROLL_COLS) -> DF:
    w3 = Window.partitionBy(KEY).orderBy("period").rowsBetween(-2, 0)
    w6 = Window.partitionBy(KEY).orderBy("period").rowsBetween(-5, 0)
    have = set(df.columns)
    for c in cols:
        if c in have:
            df = (df.withColumn(c + "_r3m", F.avg(c).over(w3))
                    .withColumn(c + "_r6m", F.avg(c).over(w6)))
    return df


def add_ratio_features(df: DF) -> DF:
    # Creating ratio variables, guarded for zero denominators
    df = df.withColumn("card_util_ratio",
                       F.when(F.col("credit_limit") > 0, F.col("card_bal") / F.col("credit_limit")).otherwise(F.lit(0.0)))
    df = df.withColumn("loan_to_dep_ratio",
                       F.when((F.col("dda_avg_bal") + F.col("sav_avg_bal")) > 0,
                              F.col("loan_bal") / (F.col("dda_avg_bal") + F.col("sav_avg_bal"))).otherwise(F.lit(None)))
    df = df.withColumn("fee_to_rev_ratio",
                       F.when(F.col("total_rev_12m") > 0, F.col("fee_3m") * 4 / F.col("total_rev_12m")).otherwise(0.0))
    df = df.withColumn("bal_per_product",
                       F.col("total_bal") / F.greatest(F.col("product_cnt").cast("int"), F.lit(1)))
    df = df.withColumn("net_flow_cnt", F.coalesce(F.col("deposit_cnt"), F.lit(0)) - F.coalesce(F.col("withdrawal_cnt"), F.lit(0)))
    df = df.withColumn("total_bal_pct_chg",
                       F.when(F.col("total_bal_l1") > 0, (F.col("total_bal") - F.col("total_bal_l1")) / F.col("total_bal_l1")))
    return df


def winsorize(df: DF, cols=WINSOR_COLS, lower=WINSOR_LOWER, upper=WINSOR_UPPER) -> DF:
    # caps extreme balances; quantiles are per run over all periods together
    have = set(df.columns)
    present = [c for c in cols if c in have]
    if not present:
        return df
    bounds = df.approxQuantile(present, [lower, upper], 0.001)
    for c, (lo, hi) in zip(present, bounds):
        if lo is None or hi is None:
            continue
        df = df.withColumn(c, F.when(F.col(c) < lo, F.lit(lo)).when(F.col(c) > hi, F.lit(hi)).otherwise(F.col(c)))
        if DEBUG:
            print("winsor", c, lo, hi)
    return df


def fill_missing(df: DF) -> DF:
    num_cols = _numeric_cols(df)
    zero_fill = [c for c in num_cols if c.endswith("_cnt") or c.endswith("_flag") or c.endswith("_sessions")]
    df = df.fillna(0, subset=zero_fill)
    df = df.fillna({"segment_cd": "UNK", "region_cd": "UNK", "engagement_band": "NONE", "top_channel_cd": "NONE"})
    return df


def segment_lookup(spark: SparkSession) -> DF:
    # small dimension -> broadcast join
    seg = spark.sql("""
        SELECT DISTINCT segment_cd,
               CASE WHEN segment_cd IN ('PB', 'WM') THEN 'WEALTH'
                    WHEN segment_cd IN ('SB', 'CB') THEN 'BUSINESS'
                    ELSE 'CONSUMER' END AS segment_grp
        FROM SYNTH_CORE.core_customer_dim
    """)
    return seg


def fix_tenure(spark: SparkSession, df: DF, period: str) -> DF:
    # C360 tenure was 0 for customers migrated from the old core; stage table has the right value
    stg = spark.sql(f"""
        SELECT cust_id, max(tenure_months) AS tenure_stg, max(age_yrs) AS age_stg
        FROM SYNTH_STAGE.stg_customer
        WHERE load_date <= '{period}31'
        GROUP BY cust_id
    """)
    out = (df.join(stg, KEY, "left")
             .withColumn("tenure_months",
                         F.when((F.col("tenure_months").isNull()) | (F.col("tenure_months") == 0), F.col("tenure_stg"))
                          .otherwise(F.col("tenure_months")))
             .withColumn("age_yrs", F.coalesce(F.col("age_yrs"), F.col("age_stg")))
             .drop("tenure_stg", "age_stg"))
    return out


def deposit_trend_fallback(spark: SparkSession, df: DF, run_dates) -> DF:
    # bal_trend_3m from the hive table when the parquet copy was written before the trend fix
    frames = []
    for dt in run_dates:
        period = period_from_date(dt)
        q = ("SELECT cust_id, '" + period + "' AS period, bal_trend_3m AS bal_trend_3m_hive "
             "FROM SYNTH_FEATURES.ftr_deposit_monthly WHERE period = '" + period + "'")
        frames.append(spark.sql(q))
    if not frames:
        return df
    trend = frames[0]
    for f in frames[1:]:
        trend = trend.union(f)
    return (df.join(trend, [KEY, "period"], "left")
              .withColumn("bal_trend_3m", F.coalesce(F.col("bal_trend_3m"), F.col("bal_trend_3m_hive")))
              .drop("bal_trend_3m_hive"))


def validate_model_input(df: DF, run_dates) -> list:
    problems = []

    # Grabbing null shares for every feature column
    shares = null_share_report(df)
    for col_nm, share in sorted(shares.items()):
        if share > MAX_NULL_SHARE:
            problems.append("high null share %s=%.2f" % (col_nm, share))

    # every period should be there (12 months at most, take is enough)
    periods = [r["period"] for r in df.select("period").distinct().take(100)]
    for dt in run_dates:
        if period_from_date(dt) not in periods:
            problems.append("missing period " + period_from_date(dt))

    # key should be unique by period
    dupes = df.groupBy(KEY, "period").count().where("count > 1").count()
    if dupes:
        problems.append("%d duplicate cust_id/period rows" % dupes)

    for p in problems:
        print("VALIDATION:", p)
    return problems


def summarise_stage(df: DF, period: str) -> None:
    # label mix by segment for the run log
    summary = (df.where(F.col("period") == period)
                 .groupBy("segment_cd")
                 .agg(F.count(F.lit(1)).alias("cust_cnt"),
                      F.sum(F.when(F.col("attrition_flag") == 1, 1).otherwise(0)).alias("attr_cnt"),
                      F.round(F.avg("product_cnt"), 2).alias("avg_products"),
                      F.avg("total_bal").alias("avg_bal"))
                 .orderBy(F.col("cust_cnt").desc()))
    summary.show(20, False)


@timed
def build_wide_frame(spark: SparkSession, builder: ModelInputBuilder) -> DF:

    builder.build_all()

    wide = builder.union_stages()

    wide = winsorize(wide)
    wide = add_lag_features(wide)
    wide = add_rolling_features(wide)
    wide = add_ratio_features(wide)
    wide = fill_missing(wide)

    # broadcast segment group onto the wide frame
    seg = segment_lookup(spark)
    wide = wide.join(F.broadcast(seg), on="segment_cd", how="left")

    wide = wide.persist()
    print("wide rows", wide.count(), "cols", len(wide.columns))

    return wide


def attach_labels(spark: SparkSession, wide: DF, label_dates) -> DF:
    label_frames = []
    for dt in label_dates:
        lbl = build_labels(spark, dt)
        label_frames.append(lbl)
    if not label_frames:
        return wide.withColumn("attrition_flag", F.lit(None).cast(ByteType()))
    labels = label_frames[0]
    for lf in label_frames[1:]:
        labels = labels.unionByName(lf)
    return wide.join(labels, on=[KEY, "period"], how="left")


def feature_profile(df: DF, out_path="output/model_input_profile.csv") -> None:
    # quick profile of the wide frame for the model review deck
    cols = [c for c in spark_model_config.feature_cols if c in df.columns][:60]
    stats = df.select(*cols).summary("count", "mean", "stddev", "min", "max").toPandas()
    d = os.path.dirname(out_path)
    if d and not os.path.exists(d):
        os.makedirs(d)
    stats.to_csv(out_path, index=False)
    print("profile written", out_path, stats.shape)


def period_drift_check(df: DF, col_nm="total_bal") -> None:
    # month over month mean / p50 of one feature, printed for the run log
    stats = (df.groupBy("period")
               .agg(F.count(F.lit(1)).alias("n"),
                    F.avg(col_nm).alias("mean_" + col_nm),
                    F.expr("percentile_approx(%s, 0.5)" % col_nm).alias("p50_" + col_nm))
               .orderBy("period"))
    prev = None
    for r in stats.toLocalIterator():
        m = r["mean_" + col_nm]
        if prev is not None and prev and m is not None:
            chg = (m - prev) / abs(prev)
            flag = " <-- check" if abs(chg) > 0.2 else ""
            print("%s n=%s mean=%.2f chg=%.1f%%%s" % (r["period"], r["n"], m, 100 * chg, flag))
        prev = m


def segment_counts_broadcast(spark: SparkSession, df: DF):
    # old way of tagging rows with a segment weight (kept, the review deck still reads seg_weight)
    sc = SparkContext.getOrCreate()
    seg_rows = df.groupBy("segment_cd").count().collect()
    total = float(sum([r["count"] for r in seg_rows])) or 1.0
    weights = {r["segment_cd"]: total / max(1, r["count"]) for r in seg_rows}
    bc = sc.broadcast(weights)

    @F.udf(DoubleType())
    def seg_weight(s):
        return float(bc.value.get(s, 1.0))

    return df.withColumn("seg_weight", seg_weight(F.col("segment_cd")))


def write_outputs(spark: SparkSession, df: DF, run_date: str, period: str) -> None:

    # write_hive_table_from_schema conforms to the catalog schema, missing columns come back as null
    out = df
    print("target schema:", get_schema(TARGET_TABLE).simpleString()[:200])
    out = out.withColumn("product_cnt", F.col("product_cnt").cast(ShortType()))

    checking_dataframe_values(out, TARGET_TABLE)

    apply_hive(spark, database="SYNTH_FEATURES", tables=["ftr_model_input"])
    write_hive_table_from_schema(spark, out, TARGET_TABLE, mode="overwrite")

    path = build_parquet_path("MODEL_INPUT", run_date, period)
    # Coalesce to reduce small files on HDFS write
    out.coalesce(10).write.mode("overwrite").partitionBy("period").parquet(path)
    print("written", path)

    # spark.sql("REFRESH TABLE " + TARGET_TABLE)
    return path


# 2025-01: tried building all 13 frames for all dates in one go and joining at the end
# (no per-stage cache) -> executors lost after 3 hours, back to the per-stage loop


def run_model_input(spark: SparkSession, run_date=None, dates=None, skip_write=False):

    run_date = run_date or config.run_date
    period = period_from_date(run_date)
    dates = dates or list(spark_model_config.dates)
    label_dates = [d for d in dates if d <= spark_model_config.training_dates[-1]]
    log_run_header(run_date, dates)

    # dynamic overwrite so other periods survive
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")

    print("run_date", run_date, "period", period, "dates", dates)
    print("months for lags:", month_end_list(period, 6))

    builder = ModelInputBuilder(spark, dates)

    wide = build_wide_frame(spark, builder)

    print("slowest frames:", sorted(builder.timings.items(), key=lambda kv: -kv[1])[:5])

    period_drift_check(wide)
    # period_drift_check(wide, "product_cnt")

    wide = fix_tenure(spark, wide, period)
    wide = deposit_trend_fallback(spark, wide, dates)
    # wide = wide.join(household_features(spark), KEY, "left").fillna(1, subset=["hh_size"])   # dropped 2025-08, no lift

    wide = attach_labels(spark, wide, label_dates)

    wide = segment_counts_broadcast(spark, wide)

    # keep only the months the model uses (training + scoring)
    keep_periods = [period_from_date(d) for d in spark_model_config.training_dates + spark_model_config.holdout_dates]
    final = wide.where(F.col("period").isin(keep_periods))
    final = final.cache()
    print(final.count())

    problems = validate_model_input(final, [d for d in dates if period_from_date(d) in keep_periods])
    if problems and not DEBUG:
        print("eeeee validation problems:", len(problems))

    summarise_stage(final, period)

    feature_profile(final)
    missing_config_features(list(final.columns))
    # write_feature_metadata(final)       # json for the model doc, only needed for MRM submissions
    # compare_with_previous(spark, period)  # SHOW PARTITIONS was slow on the 2025 metastore

    if not skip_write:
        write_outputs(spark, final, run_date, period)

    # free everything that was cached in the loop
    builder.unpersist_all()
    wide.unpersist()

    return final


# def main_old(spark):
#     fs = attrition_feature_set(spark)
#     for dt in spark_model_config.dates:
#         credit = fs.credit(dt).cache()
#         deposit = fs.deposit(dt).cache()
#         c360 = fs.customer_360(dt).cache()
#         final = c360.join(credit, "cust_id", "left").join(deposit, "cust_id", "left")
#         print(final.count())
#         final.write.mode("overwrite").parquet(build_parquet_path("MODEL_INPUT", dt, period_from_date(dt)))

# old SQL version (pre 2024, CREATE TABLE synth_tmp.model_input_<p> AS ...) removed 2025-08, see git history


#####################################################################################################
# delta features (was delta_features/delta_features.py + delta_utils.py)
#####################################################################################################

# def get_sql_context(sc=None):
#     # left over from the Spark 1.6 jobs; nothing calls it since 2025-08
#     sc = sc or SparkContext._active_spark_context
#     return SQLContext(sc)


def pct_change(curr_col, prior_col, cap=10.0):
    # (curr - prior) / |prior|, null when prior is 0 or missing, capped at +-cap
    raw = F.when(F.col(prior_col).isNull() | (F.col(prior_col) == 0), F.lit(None)) \
           .otherwise((F.col(curr_col) - F.col(prior_col)) / F.abs(F.col(prior_col)))
    return F.when(raw > cap, F.lit(cap)).when(raw < -cap, F.lit(-cap)).otherwise(raw)


def suffix_columns(df, suffix, exclude=("cust_id", "period")):
    for c in df.columns:
        if c not in exclude:
            df = df.withColumnRenamed(c, c + suffix)
    return df


def common_numeric_columns(a, b, candidates):
    # Creating variables (dtypes read once, was inside the loop and took 40s on the wide frame)
    a_types = dict(a.dtypes)
    b_cols = set(b.columns)
    out = []
    for c in candidates:
        if c in a_types and c in b_cols:
            dt = a_types.get(c)
            if dt and dt != "string":
                out.append(c)
    return out


def read_month(spark: SparkSession, run_date: str, period: str) -> DF:
    # parquet first, hive table as a fallback
    try:
        df = session_init().read.parquet(build_parquet_path("MODEL_INPUT", run_date, period))
        df = df.where(F.col("period") == period)
        src = "parquet"
    except Exception as e:  # the AnalysisException text is long, keep the first line only
        print("parquet read failed for", period, str(e).split("\n")[0])
        df = spark.sql(f"SELECT * FROM {TARGET_TABLE} WHERE period = '{period}'")
        src = "hive"
    keep = ["cust_id", "period"] + [c for c in DELTA_COLS if c in df.columns]
    print("read_month", period, src, len(keep) - 2, "delta cols")
    return df.select(*keep)


def prior_month_from_hive(spark: SparkSession, prior: str) -> DF:
    # the prior month is always in the hive table (the parquet folder is per run date)
    cols = ", ".join(DELTA_COLS)
    q = "SELECT cust_id, period, " + cols + " FROM SYNTH_FEATURES.ftr_model_input WHERE period = '" + prior + "'"
    return spark.sql(q)


def pair_months(curr: DF, prior: DF) -> DF:
    prior_s = suffix_columns(prior.drop("period"), "_prior")
    joined = curr.join(prior_s, "cust_id", "left")
    return joined


def compute_deltas(paired: DF, cols) -> DF:
    out = paired
    for c in cols:
        prior_c = c + "_prior"
        if prior_c not in paired.columns:
            print("no prior column for", c)
            continue
        out = (out.withColumn(c + "_abs", F.col(c).cast("double") - F.col(prior_c).cast("double"))
                  .withColumn(c + "_pct", pct_change(c, prior_c)))
    return out


def to_long(deltas: DF, cols) -> DF:
    # one row per cust_id / feature_nm
    frames = []
    for c in cols:
        if (c + "_abs") not in deltas.columns:
            continue
        frames.append(
            deltas.select(
                "cust_id",
                "period",
                F.lit(c).alias("feature_nm"),
                F.col(c).cast("double").alias("curr_val"),
                F.col(c + "_prior").cast("double").alias("prior_val"),
                F.col(c + "_abs").alias("delta_abs"),
                F.col(c + "_pct").alias("delta_pct"),
            )
        )
    if not frames:
        raise ValueError("no delta columns in common with the prior month")
    out = frames[0]
    for f in frames[1:]:
        out = out.unionByName(f)
    return out


def zero_small_deltas(df: DF) -> DF:
    return df.withColumn("delta_abs",
                         F.when(F.abs(F.col("delta_abs")) < MIN_ABS_DELTA, F.lit(0.0)).otherwise(F.col("delta_abs")))


def new_and_lost_customers(spark: SparkSession, curr: DF, prior: DF, period: str) -> DF:
    curr.select("cust_id").createOrReplaceTempView("delta_curr_keys")
    prior.select("cust_id").createOrReplaceTempView("delta_prior_keys")
    # the BROADCAST(p) hint was removed in 2025-03, AQE picks the join on its own now
    res = spark.sql(f"""
        SELECT '{period}' AS period,
               sum(CASE WHEN p.cust_id IS NULL THEN 1 ELSE 0 END) AS new_cust_cnt,
               sum(CASE WHEN c.cust_id IS NULL THEN 1 ELSE 0 END) AS lost_cust_cnt,
               count(*) AS union_cnt
        FROM delta_curr_keys c
        FULL OUTER JOIN delta_prior_keys p ON c.cust_id = p.cust_id
    """)
    res.show(1, False)
    return res


def check_delta_sanity(df: DF) -> None:
    # Grabbing one row to check if any values exist
    first = df.take(1)
    assert len(first) == 1, "delta frame is empty"
    bad = df.where(F.col("curr_val").isNull() & F.col("prior_val").isNull()).count()
    print("rows with no current and no prior value:", bad)
    df.groupBy("feature_nm").agg(F.count(F.lit(1)).alias("n"), F.avg("delta_pct").alias("mean_pct")).orderBy("feature_nm").show(50, False)


def build_deltas(spark: SparkSession, run_date: str) -> DF:
    period = to_period(run_date)
    prior = prior_period(period)
    prior_run_date = last_sunday(prior)

    print("delta build", period, "vs", prior, "(prior run date %s)" % prior_run_date)

    curr = read_month(spark, run_date, period)
    try:
        prev = read_month(spark, prior_run_date, prior)
    except Exception:
        prev = prior_month_from_hive(spark, prior)

    curr = curr.cache()
    prev = prev.cache()
    print(curr.count(), prev.count())
    # curr.printSchema()

    new_and_lost_customers(spark, curr, prev, period)

    cols = common_numeric_columns(curr, prev, DELTA_COLS)
    print("delta columns:", cols)

    paired = pair_months(curr, prev)
    deltas = compute_deltas(paired, cols)
    long_df = to_long(deltas, cols)
    long_df = zero_small_deltas(long_df)

    curr.unpersist()
    prev.unpersist()
    return long_df


# 2024-11: delta_pct was uncapped and a few customers had +40000% (prior balance 0.01) which broke the
# insights team's charts; pct_change now caps at +-10 (see pct_change above)


def run_delta(spark: SparkSession, run_date=None, environment=None):

    run_date = run_date or config.run_date
    period = to_period(run_date)
    environment = environment or os.getenv("SQL_ENVIRONMENT", "dev")

    set_data_config(spark, environment)
    # spark.conf.set("spark.sql.shuffle.partitions", "400")   # inherited from the model input stage now

    t0 = time.time()
    final = build_deltas(spark, run_date)
    print(final.count())

    check_delta_sanity(final)

    for c in final.columns:
        if c not in ("cust_id", "period", "feature_nm"):
            final = final.withColumn(c, F.round(F.col(c), 6))

    write_hive_table_from_schema(spark, final, DELTA_TABLE, mode="overwrite")

    path = delta_path(run_date, period)
    # one file per period is fine here, the long table is small (6 rows per customer)
    write_table_from_schema(final, path, DELTA_TABLE, mode="overwrite")
    print("written", path)

    print("delta_features done in %.1fs" % (time.time() - t0))
    return final


def backfill(spark: SparkSession, run_dates, skip_write=False):
    """Rebuilds the model input (and the deltas) for a list of historical run dates.

    Args:
        spark (SparkSession): Active session.
        run_dates (list): Run dates yyyy-mm-dd, oldest first.
        skip_write (bool): Validate only (the delta stage is skipped too).

    Returns:
        dict: run_date -> row count.
    """
    counts = {}
    for rd in run_dates:
        # each backfill month needs the 5 previous months for the lags
        window_periods = month_end_list(period_from_date(rd), 6)
        window_dates = [d for d in spark_model_config.dates if period_from_date(d) in window_periods]
        if rd not in window_dates:
            window_dates.append(rd)
        print("backfill", rd, "using", window_dates)
        out = run_model_input(spark, run_date=rd, dates=sorted(window_dates), skip_write=skip_write)
        counts[rd] = out.count()
        if not skip_write:
            run_delta(spark, rd)
    return counts


def main(spark: SparkSession, run_date=None, dates=None, skip_write=False, stage="all"):

    run_date = run_date or config.run_date
    out = {}

    if stage in ("model_input", "all"):
        out["model_input"] = run_model_input(spark, run_date=run_date, dates=dates, skip_write=skip_write)

    if stage in ("delta", "all") and not skip_write:
        # the delta stage reads back what the model input stage just wrote
        out["delta"] = run_delta(spark, run_date)

    print("eeeee build_model_input done:", ", ".join(sorted(out)))
    return out


if __name__ == "__main__":
    args = parse_args()
    spark = session_init()
    main(spark, run_date=args.run_date, dates=args.dates, skip_write=args.skip_write, stage=args.stage)
    spark.stop()
