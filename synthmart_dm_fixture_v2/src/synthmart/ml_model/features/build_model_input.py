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
from synthmart.ml_model.Utils.session_init import session_init
from synthmart.ml_model.features.feature_sets import attrition_feature_set
from synthmart.ml_model.features.label_builder import build_labels
from synthmart.data_engineering.utils import (
    period_from_date,
    month_end_list,
    timed,
)
from lakeio.io import write_hive_table_from_schema
from lakeio.get_schema import get_schema
from hive_apply import apply_hive


# Creating variables
data_mart_name = config.data_mart_name
TARGET_TABLE = "SYNTH_FEATURES.ftr_model_input"
KEY = spark_model_config.key_col
LAG_COLS = ["bureau_score", "utilization_pct", "dpd_max", "loan_bal", "card_bal", "dda_avg_bal", "sav_avg_bal",
            "cd_avg_bal", "total_bal", "product_cnt", "nii_3m", "fee_3m", "total_rev_12m", "txn_cnt_3m",
            "avg_txn_amt", "login_days", "mobile_share", "deposit_cnt", "withdrawal_cnt", "digital_flag"]
ROLL_COLS = ["dda_avg_bal", "sav_avg_bal", "cd_avg_bal", "total_bal", "loan_bal", "card_bal", "utilization_pct",
             "deposit_cnt", "withdrawal_cnt", "avg_txn_amt", "login_days"]
MAX_NULL_SHARE = 0.35
DEBUG = os.getenv("SYNTH_DEBUG", "0") == "1"

# old list, before the CHANNEL frames were split
# STAGE_METHODS = ["credit", "deposit", "revenue", "customer_360", "txn_behavior", "digital", "holdings"]

# caps applied before the lags (approx quantiles, per period)
WINSOR_COLS = ["dda_avg_bal", "sav_avg_bal", "cd_avg_bal", "loan_bal", "card_bal", "total_bal",
               "avg_txn_amt", "max_txn_amt", "nii_3m", "fee_3m", "total_rev_12m"]
WINSOR_LOWER = 0.001
WINSOR_UPPER = 0.999

# written next to the profile csv for the model documentation
FEATURE_DESCRIPTIONS = {
    "bureau_score": "latest bureau score in the month",
    "utilization_pct": "revolving utilisation from the credit features",
    "dpd_max": "max days past due across loans",
    "loan_bal": "total loan principal balance",
    "card_bal": "total card balance",
    "credit_limit": "total card credit limit",
    "dda_avg_bal": "average checking balance",
    "sav_avg_bal": "average savings balance",
    "cd_avg_bal": "average CD balance",
    "bal_trend_3m": "3 month deposit balance slope",
    "deposit_cnt": "number of deposits in month",
    "withdrawal_cnt": "number of withdrawals in month",
    "nii_3m": "net interest income, last 3 months",
    "fee_3m": "fee income, last 3 months",
    "total_rev_12m": "total revenue, last 12 months",
    "rev_rank": "revenue rank within segment",
    "segment_cd": "customer segment code",
    "age_yrs": "customer age in years",
    "tenure_months": "months since first account",
    "product_cnt": "number of products held",
    "total_bal": "total balances across products",
    "digital_flag": "1 when digitally active",
    "avg_txn_amt": "average transaction amount",
    "txn_cnt_3m": "transaction count, last 3 months",
    "max_txn_amt": "max transaction amount",
    "merchant_div_idx": "merchant diversity index",
    "login_days": "days with a digital login",
    "mobile_share": "share of logins on mobile",
    "engagement_band": "digital engagement band",
    "mobile_sessions": "mobile sessions in month",
    "web_sessions": "web sessions in month",
    "atm_txn_cnt": "ATM transactions in month",
    "branch_txn_cnt": "branch transactions in month",
    "call_cnt": "contact centre calls in month",
    "branch_visits": "commercial branch visits",
    "online_sessions": "commercial online sessions",
    "dep_holding_flag": "holds a deposit product",
    "card_holding_flag": "holds a card product",
    "loan_holding_flag": "holds a loan product",
    "inv_holding_flag": "holds an investment product",
    "end_bal_min_3m": "min month-end balance, last 3 months",
    "end_bal_max_3m": "max month-end balance, last 3 months",
    "closed_acct_cnt_3m": "accounts closed in the last 3 months",
    "region_cd": "region of the home branch",
    "top_channel_cd": "most used channel by sessions",
    "total_sessions": "sessions across channels",
    "channel_txn_cnt": "transactions across channels",
    "card_util_ratio": "card balance / credit limit",
    "loan_to_dep_ratio": "loan balance / deposit balance",
    "fee_to_rev_ratio": "annualised fees / 12m revenue",
    "bal_per_product": "total balance per product",
    "net_flow_cnt": "deposits minus withdrawals",
    "total_bal_pct_chg": "month over month total balance change",
    "seg_weight": "inverse segment frequency weight",
}


def parse_args(argv=None):
    p = argparse.ArgumentParser(description="Builds the attrition model input (one row per cust_id per period)")
    p.add_argument("--run-date", default=config.run_date, help="business run date yyyy-mm-dd")
    p.add_argument("--dates", nargs="*", default=None,
                   help="override spark_model_config.dates; each date must have FD_* parquet on HDFS already")
    p.add_argument("--skip-write", action="store_true", help="build and validate only")
    p.add_argument("--memory", type=int, default=config.memory, help="executor memory budget in GB")
    return p.parse_args(argv)


def build_parquet_path(area, run_date, period):
    return "/tables/" + str(data_mart_name) + "/" + area + "/FD_" + area + "_" + str(run_date) + "/" + str(period) + ".parquet"


def log_run_header(run_date, dates):
    # top of the log: what is about to be built
    print("#" * 80)
    print("# build_model_input  run_date=%s  started=%s" % (run_date, datetime.now().strftime("%Y-%m-%d %H:%M:%S")))
    print("# dates: %s" % ", ".join(dates))
    print("# feature methods: %d  lag cols: %d  rolling cols: %d" % (
        len(attrition_feature_set.methods), len(LAG_COLS), len(ROLL_COLS)))
    print("# memory=%s vcpu=%s" % (config.memory, config.vcpu))
    print("#" * 80)


def expected_columns():
    """Columns the downstream stages expect in the wide frame.

    Returns:
        list: Feature names from the config that this module is able to build.
    """
    buildable = set(LAG_COLS) | set(ROLL_COLS) | set(FEATURE_DESCRIPTIONS)
    out = []
    for c in spark_model_config.feature_cols:
        base = c
        for suffix in ("_l1", "_l2", "_l3", "_d1", "_r3m", "_r6m"):
            if c.endswith(suffix):
                base = c[: -len(suffix)]
        if base in buildable:
            out.append(c)
    return out


def missing_config_features(built_cols):
    # config features nobody builds any more (the list in config is never cleaned up)
    exp = set(spark_model_config.feature_cols)
    missing = sorted(exp - set(built_cols))
    if missing:
        print("%d config features not built: %s" % (len(missing), ", ".join(missing[:20])))
    return missing


def checking_dataframe_values(df: DF, tbl_nm: str) -> None:
    # Grabbing one row to check if any values exist
    row = df.take(1)
    assert len(row) > 0, "No rows found for " + tbl_nm
    print(tbl_nm, "has rows")


def null_share_report(df: DF, cols=None) -> dict:
    cols = cols or df.columns
    total = df.count()
    if total == 0:
        return {}
    aggs = [F.sum(F.when(F.col(c).isNull(), 1).otherwise(0)).alias(c) for c in cols if c in df.columns]
    row = df.agg(*aggs).first().asDict()
    return {k: float(v) / total for k, v in row.items()}


def _numeric_cols(df: DF):
    numeric = ("int", "bigint", "smallint", "tinyint", "double", "float")
    out = []
    for name, typ in df.dtypes:
        if typ in numeric or typ.startswith("decimal"):
            out.append(name)
    return out


def cast_decimals_to_double(df: DF) -> DF:
    # ML stages can not take DecimalType
    for field in df.schema.fields:
        if isinstance(field.dataType, DecimalType):
            df = df.withColumn(field.name, F.col(field.name).cast(DoubleType()))
    return df


def drop_dupe_columns(df: DF, keep=KEY) -> DF:
    seen = set()
    keep_cols = []
    for c in df.columns:
        if c in seen and c != keep:
            print("dropping duplicate column", c)
            continue
        seen.add(c)
        keep_cols.append(c)
    return df.select(*keep_cols)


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

            stage.cache()

            self.cached.append(stage)

            print(stage.count())

            self.stage_frames[dt] = stage

        return self.stage_frames

    def union_stages(self):

        frames = [self.stage_frames[d] for d in self.dates if d in self.stage_frames]

        # align columns before the union (some months miss the channel columns)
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

    def check_stage(self, dt):

        # every method must return cust_id and at least one feature
        stage = self.stage_frames.get(dt)

        if stage is None:
            print("no stage for", dt)
            return False

        if KEY not in stage.columns:
            raise ValueError("stage %s has no %s" % (dt, KEY))

        n_rows = stage.count()

        n_keys = stage.select(KEY).distinct().count()

        if n_rows != n_keys:
            print("WARN stage %s has %d rows but %d keys" % (dt, n_rows, n_keys))

        return n_rows > 0

    def rebuild_one(self, dt):

        # used from the notebook when one month fails
        old = self.stage_frames.pop(dt, None)

        if old is not None:
            old.unpersist()

        stage = cast_decimals_to_double(self.build_stage(dt))

        stage.persist()

        self.cached.append(stage)

        self.stage_frames[dt] = stage

        return stage

    def log_timings(self):

        total = 0.0

        for (method, dt), secs in sorted(self.timings.items(), key=lambda kv: -kv[1]):

            total += secs

            if secs > 60:
                print("SLOW %-20s %s %6.1fs" % (method, dt, secs))

        print("stage build total %.1fs over %d frames" % (total, len(self.timings)))

        return total

    def stage_report(self):

        rows = []

        for dt, stage in sorted(self.stage_frames.items()):

            rows.append((dt, len(stage.columns), stage.count()))

        for r in rows:
            print("stage %s cols=%d rows=%d" % r)

        return rows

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
    for c in cols:
        if c in df.columns:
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
    present = [c for c in cols if c in df.columns]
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


def segment_impute(df: DF, cols=None) -> DF:
    # fill numeric gaps with the segment/period mean instead of 0
    cols = cols or ["bureau_score", "utilization_pct", "tenure_months", "age_yrs"]
    w = Window.partitionBy("segment_cd", "period")
    for c in cols:
        if c in df.columns:
            df = df.withColumn(c, F.coalesce(F.col(c), F.avg(F.col(c)).over(w)))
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


def bureau_fallback(spark: SparkSession, period: str) -> DF:
    # when the CREDIT parquet is missing bureau_score use the raw feed (latest load in the month)
    q = (
        "SELECT cust_id, bureau_score AS bureau_score_raw FROM ("
        " SELECT cust_id, bureau_score, row_number() OVER (PARTITION BY cust_id ORDER BY score_dt DESC) AS rn"
        " FROM SYNTH_RAW.raw_credit_bureau WHERE substr(load_date, 1, 6) = '" + period + "') t WHERE rn = 1"
    )
    return spark.sql(q)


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


def household_features(spark: SparkSession) -> DF:
    # household size and whether another member already attrited is not available -> size only
    return spark.sql("""
        WITH hh AS (
            SELECT household_id, cust_id, hh_role_cd, hh_size,
                   row_number() OVER (PARTITION BY cust_id ORDER BY hh_size DESC) AS rn
            FROM SYNTH_CORE.core_household
        )
        SELECT cust_id, hh_size,
               CASE WHEN hh_role_cd = 'P' THEN 1 ELSE 0 END AS hh_primary_flag
        FROM hh
        WHERE rn = 1
    """)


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


def reconcile_with_c360(spark: SparkSession, df: DF, period: str) -> dict:
    # row count of model input vs customer 360 for the same period
    c360_cnt = spark.sql(
        "SELECT count(DISTINCT cust_id) AS n FROM SYNTH_FEATURES.ftr_customer_360 WHERE period = '%s'" % period
    ).first()["n"]
    mi_cnt = df.where(F.col("period") == period).select(KEY).distinct().count()
    diff = (c360_cnt or 0) - mi_cnt
    res = {"period": period, "c360": c360_cnt, "model_input": mi_cnt, "diff": diff}
    print("reconcile", res)
    if c360_cnt and abs(diff) > 0.01 * c360_cnt:
        print("WARN model input differs from customer 360 by more than 1%")
    return res


def validate_model_input(df: DF, run_dates) -> list:
    problems = []

    # Grabbing null shares for every feature column
    shares = null_share_report(df)
    for col_nm, share in sorted(shares.items()):
        if share > MAX_NULL_SHARE and col_nm in df.columns:
            problems.append("high null share %s=%.2f" % (col_nm, share))

    # every period should be there
    periods = [r["period"] for r in df.select("period").distinct().collect()]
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


def compare_with_previous(spark: SparkSession, period: str) -> None:
    # previous run row counts from the hive table (if the partition exists)
    parts = spark.sql("SHOW PARTITIONS " + TARGET_TABLE).collect() if not DEBUG else []
    prev = [r[0] for r in parts]
    print("existing partitions:", prev[-3:])
    if ("period=" + period) in prev:
        old = spark.sql(f"SELECT count(*) AS n, avg(attrition_flag) AS rate FROM {TARGET_TABLE} WHERE period = '{period}'").first()
        print("previous partition", period, old["n"], old["rate"])


def summarise_stage(spark: SparkSession, df: DF, period: str) -> None:
    df.createOrReplaceTempView("model_input_stage")
    summary = spark.sql(f"""
        SELECT segment_cd,
               count(*) AS cust_cnt,
               sum(CASE WHEN attrition_flag = 1 THEN 1 ELSE 0 END) AS attr_cnt,
               CAST(avg(product_cnt) AS FLOAT) AS avg_products,
               avg(total_bal) AS avg_bal
        FROM model_input_stage
        WHERE period = '{period}'
        GROUP BY segment_cd
        ORDER BY cust_cnt DESC
    """)
    summary.show(20, False)


@timed
def build_wide_frame(spark: SparkSession, builder: ModelInputBuilder) -> DF:

    builder.build_all()

    wide = builder.union_stages()

    wide = winsorize(wide)
    wide = segment_impute(wide)
    wide = add_lag_features(wide)
    wide = add_rolling_features(wide)
    wide = add_ratio_features(wide)
    wide = fill_missing(wide)

    # broadcast segment group onto the wide frame
    seg = segment_lookup(spark)
    wide = wide.join(F.broadcast(seg), on="segment_cd", how="left")

    wide = drop_dupe_columns(wide)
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


def patch_bureau(spark: SparkSession, df: DF, run_dates) -> DF:
    # only patches the rows where bureau_score is missing
    for dt in run_dates:
        period = period_from_date(dt)
        fb = bureau_fallback(spark, period).withColumn("period", F.lit(period))
        df = (df.join(fb, on=[KEY, "period"], how="left")
                .withColumn("bureau_score", F.coalesce(F.col("bureau_score"), F.col("bureau_score_raw")))
                .drop("bureau_score_raw"))
    return df


def to_model_input_schema(df: DF) -> DF:
    schema = get_schema(TARGET_TABLE)
    exprs = []
    for field in schema.fields:
        if field.name in df.columns:
            exprs.append(F.col(field.name).cast(field.dataType).alias(field.name))
        else:
            print("column missing for model input:", field.name)
            exprs.append(F.lit(None).cast(field.dataType).alias(field.name))
    return df.select(*exprs)


def feature_profile(df: DF, out_path="output/model_input_profile.csv") -> None:
    # quick profile of the wide frame for the model review deck
    cols = [c for c in spark_model_config.feature_cols if c in df.columns][:60]
    stats = df.select(*cols).summary("count", "mean", "stddev", "min", "max").toPandas()
    d = os.path.dirname(out_path)
    if d and not os.path.exists(d):
        os.makedirs(d)
    stats.to_csv(out_path, index=False)
    print("profile written", out_path, stats.shape)


def write_feature_metadata(df: DF, out_path="output/model_input_features.json") -> str:
    import json
    meta = []
    for name, typ in df.dtypes:
        meta.append({
            "feature": name,
            "type": typ,
            "description": FEATURE_DESCRIPTIONS.get(name.split("_l")[0], FEATURE_DESCRIPTIONS.get(name, "")),
            "in_config": name in spark_model_config.feature_cols,
        })
    d = os.path.dirname(out_path)
    if d and not os.path.exists(d):
        os.makedirs(d)
    with open(out_path, "w") as fh:
        json.dump(meta, fh, indent=1)
    print("feature metadata ->", out_path, len(meta))
    return out_path


def check_parquet_inputs(spark: SparkSession, dates, areas=("CREDIT", "DEPOSIT", "REVENUE", "C360", "TXN")) -> list:
    # uses the hadoop FileSystem through py4j, fails fast before the 13 x N reads
    missing = []
    try:
        jvm = spark._jvm
        conf = spark._jsc.hadoopConfiguration()
        fs = jvm.org.apache.hadoop.fs.FileSystem.get(conf)
    except Exception as e:
        print("could not get FileSystem, skipping input check", e)
        return missing
    for dt in dates:
        period = period_from_date(dt)
        for area in areas:
            p = build_parquet_path(area, dt, period)
            if not fs.exists(jvm.org.apache.hadoop.fs.Path(p)):
                missing.append(p)
    if missing:
        print("missing inputs:")
        for m in missing:
            print("   ", m)
    return missing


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

    out = to_model_input_schema(df)
    out = out.withColumn("product_cnt", F.col("product_cnt").cast(ShortType()))
    out.cache()

    checking_dataframe_values(out, TARGET_TABLE)

    apply_hive(spark, database="SYNTH_FEATURES", tables=["ftr_model_input"])
    write_hive_table_from_schema(spark, out, TARGET_TABLE, mode="overwrite")

    path = build_parquet_path("MODEL_INPUT", run_date, period)
    # Coalesce to reduce small files on HDFS write
    out.coalesce(10).write.mode("overwrite").partitionBy("period").parquet(path)
    print("written", path)

    # spark.sql("REFRESH TABLE " + TARGET_TABLE)
    out.unpersist()


def timing_report(timings, top_n=10):
    """Formats the per method / per date timings collected by ModelInputBuilder.

    Args:
        timings (dict): (method, dt) -> seconds.
        top_n (int): Slowest entries to list.

    Returns:
        str: Text report.
    """
    by_method = {}
    for (method, _), secs in timings.items():
        by_method[method] = by_method.get(method, 0.0) + secs
    lines = ["slowest methods (all dates):"]
    for m, s in sorted(by_method.items(), key=lambda kv: -kv[1])[:top_n]:
        lines.append("  %-20s %8.1fs" % (m, s))
    return "\n".join(lines)


# 2025-01: tried building all 13 frames for all dates in one go and joining at the end
# (no per-stage cache) -> executors lost after 3 hours, back to the per-stage loop


def describe_dates(dates):
    # which periods are lag-only vs kept in the final frame
    keep = set(spark_model_config.training_dates + spark_model_config.holdout_dates)
    lines = []
    for d in dates:
        role = "kept" if d in keep else "lags only"
        lines.append("  %s (%s) %s" % (d, period_from_date(d), role))
    txt = "\n".join(lines)
    print("dates:\n" + txt)
    return txt


def main(spark: SparkSession, run_date=None, dates=None, skip_write=False):

    run_date = run_date or config.run_date
    period = period_from_date(run_date)
    dates = dates or list(spark_model_config.dates)
    label_dates = [d for d in dates if d <= spark_model_config.training_dates[-1]]
    log_run_header(run_date, dates)
    describe_dates(dates)
    attrition_feature_set(spark).describe()

    # dynamic overwrite so other periods survive
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")

    print("run_date", run_date, "period", period, "dates", dates)
    print("months for lags:", month_end_list(period, 6))

    missing = check_parquet_inputs(spark, dates)
    if missing and os.getenv("SYNTH_ALLOW_MISSING", "0") != "1":
        raise RuntimeError("%d input parquet paths missing" % len(missing))

    builder = ModelInputBuilder(spark, dates)

    wide = build_wide_frame(spark, builder)

    builder.log_timings()
    print(timing_report(builder.timings))
    builder.stage_report()
    for dt in dates:
        if not builder.check_stage(dt):
            print("eeeee empty stage", dt)

    period_drift_check(wide)
    period_drift_check(wide, "product_cnt")

    wide = patch_bureau(spark, wide, dates)
    wide = fix_tenure(spark, wide, period)
    wide = deposit_trend_fallback(spark, wide, dates)
    wide = wide.join(household_features(spark), KEY, "left").fillna(1, subset=["hh_size"])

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

    summarise_stage(spark, final, period)

    recon = reconcile_with_c360(spark, final, period)
    if recon["diff"] and DEBUG:
        # final.where(F.col("period") == period).select(KEY).subtract(...).show()
        pass

    feature_profile(final)
    missing_config_features(list(final.columns))
    print("buildable config features:", len(expected_columns()))
    write_feature_metadata(final)

    compare_with_previous(spark, period)

    if not skip_write:
        write_outputs(spark, final, run_date, period)

    # free everything that was cached in the loop
    builder.unpersist_all()
    wide.unpersist()
    final.unpersist()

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

# ---- old SQL version (pre 2024), kept for reference -----------------------------------------
# def build_sql_version(spark, period):
#     spark.sql("DROP TABLE IF EXISTS synth_tmp.model_input_" + period)
#     spark.sql("""
#         CREATE TABLE synth_tmp.model_input_{p} STORED AS PARQUET AS
#         WITH c AS (
#             SELECT cust_id, bureau_score, utilization_pct, dpd_max, loan_bal, card_bal
#             FROM synth_features.ftr_credit_monthly WHERE period = '{p}'
#         ), d AS (
#             SELECT cust_id, dda_avg_bal, sav_avg_bal, cd_avg_bal, bal_trend_3m
#             FROM synth_features.ftr_deposit_monthly WHERE period = '{p}'
#         ), r AS (
#             SELECT cust_id, nii_3m, fee_3m, total_rev_12m
#             FROM synth_features.ftr_revenue_monthly WHERE period = '{p}'
#         )
#         SELECT x.cust_id, x.segment_cd, x.total_bal, x.product_cnt,
#                c.bureau_score, c.utilization_pct, d.bal_trend_3m, r.total_rev_12m,
#                x.digital_flag
#         FROM synth_features.ftr_customer_360 x
#         LEFT JOIN c ON x.cust_id = c.cust_id
#         LEFT JOIN d ON x.cust_id = d.cust_id
#         LEFT JOIN r ON x.cust_id = r.cust_id
#         WHERE x.period = '{p}'
#     """.format(p=period))
#     return spark.table("synth_tmp.model_input_" + period)
#
# def lag_sql(spark, period):
#     prev = month_end_list(period, 2)[1]
#     return spark.sql(f"""
#         SELECT a.cust_id, a.total_bal, b.total_bal AS total_bal_l1,
#                a.total_bal - b.total_bal AS total_bal_d1
#         FROM synth_tmp.model_input_{period} a
#         LEFT JOIN synth_tmp.model_input_{prev} b ON a.cust_id = b.cust_id
#     """)
# ---------------------------------------------------------------------------------------------


def backfill(spark: SparkSession, run_dates, skip_write=False):
    """Rebuilds the model input for a list of historical run dates.

    Args:
        spark (SparkSession): Active session.
        run_dates (list): Run dates yyyy-mm-dd, oldest first.
        skip_write (bool): Validate only.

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
        out = main(spark, run_date=rd, dates=sorted(window_dates), skip_write=skip_write)
        counts[rd] = out.count()
    return counts


if __name__ == "__main__":
    args = parse_args()
    spark = session_init()
    main(spark, run_date=args.run_date, dates=args.dates, skip_write=args.skip_write)
    spark.stop()
