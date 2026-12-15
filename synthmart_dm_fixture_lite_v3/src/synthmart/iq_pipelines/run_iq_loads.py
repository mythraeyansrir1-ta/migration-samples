#####################################################################
# run_iq_loads.py - builds SYNTH_MART.mart_rm_book and loads the IQ tables in order
#
# Replaces the old one-file-per-table run_* jobs and run_all_iq. Scheduled nightly
# after build_customer_summary and the ml scoring / monitoring jobs. Every job gets the
# same SparkSession and leaves a row in SYNTH_AUDIT.aud_job_runs (S at start, C or F at
# the end); the last job ships that audit table to IQ_JobRuns.
#
#   python run_iq_loads.py --job all --env prod
#   python run_iq_loads.py --job rm_book,attrition_scores --business-date 2025-07-25
#####################################################################
import os, sys, time
import uuid
import json
import argparse
import datetime
import traceback

from pyspark import StorageLevel
from pyspark.sql import DataFrame as DF, SparkSession
from pyspark.sql import Window
import pyspark.sql.functions as F
import pandas as pd

try:
    from pyspark.sql import HiveContext
except ImportError:  # gone in newer spark, only the legacy udf path uses it
    HiveContext = None

try:
    import jaydebeapi
except ImportError:  # only on the edge nodes
    jaydebeapi = None

from sparkprofile import generate_spark_instance
from lakeio import write_hive_table_from_schema, invalidate_impala, get_config
from synthmart.data_engineering.utils import (
    write_data_to_db_env,
    execute_stored_proc_env,
    get_sql_server_properties,
    get_most_recent_business_date,
    date_minus_days,
    period_from_date,
    month_end_list,
)
from synthmart.iq_pipelines.schema_constants import (
    MART_CUSTOMER_SUMMARY,
    MART_ATTRITION_SCORES,
    MART_RM_BOOK,
    MART_SHAP_EXPLANATIONS,
    MART_SCORE_HISTORY,
    AUD_JOB_RUNS,
    AUD_MODEL_METRICS,
    IQ_TABLE_MAP,
    IQ_DAILY_BALANCES,
    IQ_KEYS,
    IQ_DECIMALS,
    MIN_ROWS,
    MAX_NULL_RATE,
    HOME_PATH,
    DEFAULT_RUN_DATE,
    JOB_RUN_SCHEMA,
    JOB_STATUS,
)
from synthmart.iq_pipelines.schema_constants import IQ_CUSTOMER_SUMMARY_COLS, IQ_RM_BOOK_COLS, IQ_ATTRITION_COLS
from synthmart.iq_pipelines.schema_constants import IQ_ATTRITION_SCHEMA, IQ_SHAP_COLS, IQ_SCORE_HISTORY_COLS
from synthmart.iq_pipelines.schema_constants import IQ_MODEL_METRICS_COLS, IQ_JOB_RUNS_COLS, IQ_DAILY_BAL_COLS


# Creating variables
RETRIES = 1
UDF_JAR_VERSION = "1.4"
_REGISTERED = set()

# staging login for the truncate before a full reload (the service account can't truncate)
IQ_STAGING_USER = "svc_iq_stage"
IQ_STAGING_PASSWORD = os.getenv("IQ_STAGING_PWD", "CHANGE_ME_NOT_A_REAL_PASSWORD")

# rm book crediting rules (sales finance, 2025 plan year)
#   PRI 100% / TM 50% balance 25% revenue / SPEC 0% balance 25% revenue / other roles 0
BAL_CREDIT = {"PRI": 1.0, "TM": 0.5, "SPEC": 0.0}
REV_CREDIT = {"PRI": 1.0, "TM": 0.25, "SPEC": 0.25}
REV_MONTHS = 12

PROD_MODEL = "attrition_gbt"
BANDS = [(0.80, "VERY HIGH"), (0.60, "HIGH"), (0.40, "MEDIUM"), (0.20, "LOW")]
TOP_K = 3
FEATURE_LABELS = {
    "total_bal": "Total balance",
    "bal_trend_3m": "Balance trend (3m)",
    "product_cnt": "Number of products",
    "bureau_score": "Credit score",
    "utilization_pct": "Credit utilisation",
    "digital_flag": "Digital banking use",
    "total_rev_12m": "Revenue (12m)",
}
REQUIRED_METRICS = ["auc", "precision", "recall", "f1", "accuracy"]

CHART_DAYS = 30
MONTH_END_POINTS = 6
CHUNK = 10
JOB_RUN_DAYS = 30

#####################################################################
# checks (was iq_utils.py)
#####################################################################
def checking_dataframe_values(df: DF, tbl_nm: str) -> None:
    # Grabbing one row to check if any values exist
    row = df.take(1)
    assert len(row) > 0, f"No values found in {tbl_nm}"


def schema_check(df: DF, expected_cols: list, tbl_nm: str) -> None:
    # every SQL Server column must be present (extra columns get dropped by the select)
    missing = []
    for c in expected_cols:
        if c not in df.columns:
            missing.append(c)
    assert not missing, f"{tbl_nm} missing columns {missing}"


def duplicate_key_check(df: DF, iq_table: str) -> int:
    keys = IQ_KEYS.get(iq_table)
    if not keys:
        return 0
    dups = df.groupBy(*keys).count().where(F.col("count") > 1).count()
    if dups:
        print("WARNING", iq_table, "duplicate keys:", dups)
    return dups


def decimal_overflow_check(df: DF, tbl_nm: str) -> dict:
    # values that would not fit the SQL Server decimal columns
    present = set(df.columns)
    out = {}
    for col_nm, (p, s) in IQ_DECIMALS.items():
        if col_nm in present:
            out[col_nm] = df.where(F.abs(F.col(col_nm)) >= 10 ** (p - s)).count()
    bad = {k: v for k, v in out.items() if v}
    if bad:
        print("WARNING", tbl_nm, "decimal overflow:", bad)
    return out


def log_load(iq_table: str, rows, seconds: float, log_dir: str = "logs/iq_loads") -> str:
    # one line per load, the ops team greps these when IQ looks stale
    if not os.path.isdir(log_dir):
        os.makedirs(log_dir)
    path = os.path.join(log_dir, "%s.log" % time.strftime("%Y%m%d"))
    with open(path, "a") as fh:
        fh.write("%s\t%s\t%s\t%.1f\n" % (time.strftime("%H:%M:%S"), iq_table, rows, seconds))
    return path


def ship(df: DF, iq_table: str, proc: str, environment: str, params=None, mode="overwrite") -> None:
    t0 = time.time()
    write_data_to_db_env(df, iq_table, environment, HOME_PATH, mode=mode)
    execute_stored_proc_env(proc, environment, HOME_PATH, params=params)
    secs = time.time() - t0
    print("loaded", iq_table, "in %.1fs" % secs)
    log_load(iq_table, "-", secs)


#####################################################################
# job run audit -> SYNTH_AUDIT.aud_job_runs
#####################################################################
class JobRunRecorder(object):

    def __init__(self, spark, business_date):
        self.spark = spark
        self.business_date = business_date
        self.run_id = "iq-" + datetime.datetime.now().strftime("%Y%m%d%H%M%S") + "-" + uuid.uuid4().hex[:6]
        self.rows = []
        self.open = {}


    def start(self, job_nm):
        self.open[job_nm] = datetime.datetime.now()
        self.rows.append((job_nm, self.run_id, self.open[job_nm], None, JOB_STATUS["started"], None,
                          self.business_date))


    def finish(self, job_nm, ok=True, row_cnt=None):

        st = self.open.pop(job_nm, None)
        status = JOB_STATUS["completed"] if ok else JOB_STATUS["failed"]
        self.rows.append((job_nm, self.run_id, st, datetime.datetime.now(), status,
                          int(row_cnt) if row_cnt is not None else None, self.business_date))


    def flush(self):

        # appended once at the end so a failed run still leaves its S/F rows
        if not self.rows:
            return 0
        df = self.spark.createDataFrame(self.rows, JOB_RUN_SCHEMA)
        write_hive_table_from_schema(self.spark, df, AUD_JOB_RUNS, mode="append")
        n = len(self.rows)
        self.rows = []
        return n


#####################################################################
# Hive UDFs (was udf_registration.py)
#   synth_mask_acct : masks customer ids for the dev SQL Server copy ('C00012345' -> 'C*****345')
#   synth_bal_band  : buckets a balance into the IQ display bands (A..F)
# Both live in the platform team's jar; bump UDF_JAR_VERSION when they publish a new one.
#####################################################################
def register_mask_udf(spark: SparkSession) -> str:
    if "synth_mask_acct" in _REGISTERED:
        return "synth_mask_acct"
    spark.sql("create temporary function synth_mask_acct as 'com.synthcorp.hive.udf.MaskAcct' "
              "using jar 'hdfs://synthns/user/hive/udfs/synth-hive-udfs-1.4.jar'")
    _REGISTERED.add("synth_mask_acct")
    return "synth_mask_acct"


def register_band_udf(spark: SparkSession) -> str:
    if "synth_bal_band" in _REGISTERED:
        return "synth_bal_band"
    spark.sql("create temporary function synth_bal_band as 'com.synthcorp.hive.udf.BalanceBand' "
              "using jar 'hdfs://synthns/user/hive/udfs/synth-hive-udfs-1.4.jar'")
    _REGISTERED.add("synth_bal_band")
    return "synth_bal_band"


def register_udfs(spark: SparkSession, names=None) -> list:
    # registers the IQ Hive UDFs on the session, all of them when names is None
    funcs = {"synth_mask_acct": register_mask_udf, "synth_bal_band": register_band_udf}
    names = names or list(funcs)
    done = []
    for n in names:
        try:
            done.append(funcs[n](spark))
        except Exception as e:
            # the jar is missing on the local docker image; extracts fall back to the python versions
            print("could not register", n, ":", str(e)[:300])
    if os.getenv("IQ_LEGACY_UDF", "0") == "1" and HiveContext is not None:
        # the 2.x clusters needed the functions on a HiveContext as well (thrift server sessions)
        hc = HiveContext(spark.sparkContext)
        hc.sql("show functions like 'synth_*'").show()
    print("registered udfs:", done)
    return done


def should_mask(environment: str) -> bool:
    # mask everywhere except prod, unless explicitly turned off for a data fix
    if os.getenv("IQ_DISABLE_MASK", "0") == "1":
        return False
    return environment != "prod"


def mask_expr(col_name: str, environment: str) -> str:
    # SQL expression for a masked (or unmasked) id column
    if should_mask(environment):
        return "synth_mask_acct(%s) AS %s" % (col_name, col_name)
    return col_name


#####################################################################
# rm book -> SYNTH_MART.mart_rm_book (was build_rm_book.py)
#####################################################################
def credit_frame(spark):
    rows = []
    for role in sorted(set(BAL_CREDIT) | set(REV_CREDIT)):
        rows.append((role, float(BAL_CREDIT.get(role, 0.0)), float(REV_CREDIT.get(role, 0.0))))
    return spark.createDataFrame(rows, ["rm_role_cd", "bal_credit", "rev_credit"])


def rm_assignments(spark, period):
    rm = spark.table("SYNTH_STAGE.stg_rm_portfolio").where(F.col("snapshot_month") == period)

    # one row per rm/customer/role; the CRM sends repeats when an assignment is edited
    w = Window.partitionBy("a_user_id", "cust_id", "rm_role_cd").orderBy(F.col("is_primary").desc())
    rm = rm.withColumn("rn", F.row_number().over(w)).where("rn = 1").drop("rn")

    # a customer can only have one PRI on the book; extra PRIs are demoted to TM
    w2 = Window.partitionBy("cust_id").orderBy(F.col("is_primary").desc(), "a_user_id")
    rm = (
        rm.withColumn("pri_rank", F.when(F.col("rm_role_cd") == "PRI", F.dense_rank().over(w2)))
        .withColumn("rm_role_cd", F.when((F.col("rm_role_cd") == "PRI") & (F.col("pri_rank") > 1), "TM")
                    .otherwise(F.col("rm_role_cd")))
        .drop("pri_rank")
    )
    return rm


def customer_balances(spark, business_date):
    return spark.sql(f"""
        SELECT cust_id, sum(ledger_bal) AS cust_bal
        FROM SYNTH_CORE.core_daily_balances
        WHERE business_date = '{business_date}'
        GROUP BY cust_id
    """)


def build_book(spark, business_date):
    period = period_from_date(business_date)
    rev = (
        spark.table("SYNTH_CORE.core_revenue_monthly")
        .where(F.col("period").isin(month_end_list(period, REV_MONTHS)))
        .groupBy("cust_id")
        .agg(F.sum("total_rev").alias("cust_rev"))
    )
    book = (
        rm_assignments(spark, period)
        .join(customer_balances(spark, business_date), "cust_id", "left")
        .join(rev, "cust_id", "left")
        .join(credit_frame(spark), "rm_role_cd", "left")
        .fillna(0.0, ["cust_bal", "cust_rev", "bal_credit", "rev_credit"])
        .withColumn("book_bal", F.round(F.col("cust_bal") * F.col("bal_credit"), 2))
        .withColumn("book_rev", F.round(F.col("cust_rev") * F.col("rev_credit"), 2))
        .withColumn("business_date", F.lit(business_date))
        .select("a_user_id", "cust_id", "rm_role_cd", "book_bal", "book_rev", "business_date")
    )
    return book


def check_book(book):
    # Grabbing one row to check if any values exist
    assert book.take(1), "rm book empty"
    dup_pri = book.where(F.col("rm_role_cd") == "PRI").groupBy("cust_id").count().where("count > 1").count()
    assert dup_pri == 0, "customers with more than one PRI: %s" % dup_pri
    book.groupBy("rm_role_cd").agg(F.count("*").alias("rows"), F.sum("book_bal").alias("bal"),
                                   F.sum("book_rev").alias("rev")).orderBy("rm_role_cd").show(20, False)
    # unknown role codes still get zero credit, but the CRM team wants to hear about them
    roles = [r[0] for r in book.select("rm_role_cd").distinct().take(50)]
    unknown = [r for r in roles if r not in BAL_CREDIT and r not in REV_CREDIT]
    if unknown:
        print("role codes with no crediting rule:", unknown)


def build_rm_book(spark, business_date, environment, rec=None):
    book = build_book(spark, business_date).cache()
    n = book.count()
    print("rm book rows", n, business_date)
    check_book(book)
    write_hive_table_from_schema(spark, book, MART_RM_BOOK, mode="overwrite")
    invalidate_impala(MART_RM_BOOK)
    book.unpersist()
    # old: wrote to the table without the role column and the app summed it twice
    # book.groupBy("a_user_id", "cust_id").agg(F.sum("book_bal")).write.mode("append").saveAsTable(MART_RM_BOOK)
    return n


#####################################################################
# loaders
#####################################################################
def load_customer_summary(spark, business_date, environment, rec=None):
    iq_table, proc = IQ_TABLE_MAP[MART_CUSTOMER_SUMMARY]
    df = (
        spark.table(MART_CUSTOMER_SUMMARY)
        .where(F.col("business_date") == business_date)
        .withColumnRenamed("a_user_id", "CBM")
        .withColumn("attrition_score", F.round("attrition_score", 6))
        .distinct()
    )
    # df = df.where(F.col("CBM").isNotNull())    # app wants unassigned customers too (SM-455)
    checking_dataframe_values(df, MART_CUSTOMER_SUMMARY)
    schema_check(df, IQ_CUSTOMER_SUMMARY_COLS, iq_table)
    bad = df.where((F.col("attrition_score") < 0) | (F.col("attrition_score") > 1)).count()
    assert bad == 0, f"{bad} attrition scores outside [0,1]"
    assert duplicate_key_check(df, iq_table) == 0
    n = df.count()
    assert n >= MIN_ROWS.get(iq_table, 1), f"{iq_table} has {n} rows"
    assert not any(decimal_overflow_check(df, iq_table).values()), "decimal overflow in customer summary"
    ship(df.select(*IQ_CUSTOMER_SUMMARY_COLS), iq_table, proc, environment, params=[business_date])
    return n


def load_rm_book(spark, business_date, environment, rec=None):
    iq_table, proc = IQ_TABLE_MAP[MART_RM_BOOK]
    if should_mask(environment):
        register_udfs(spark, ["synth_mask_acct"])
    # mask_expr returns either the raw column or synth_mask_acct(col)
    df = (
        spark.table(MART_RM_BOOK).where(F.col("business_date") == business_date)
        .where((F.col("book_bal") != 0) | (F.col("book_rev") != 0) | (F.col("rm_role_cd") == "PRI"))
        .selectExpr("a_user_id AS CBM", mask_expr("cust_id", environment), "rm_role_cd",
                    "CAST(book_bal AS DECIMAL(18,2)) AS book_bal", "CAST(book_rev AS DECIMAL(18,2)) AS book_rev",
                    "business_date")
    )
    n = df.count()
    assert n >= MIN_ROWS.get(iq_table, 1), f"{iq_table} only has {n} rows"
    if duplicate_key_check(df, iq_table):
        # duplicates after masking mean two ids collided, drop them rather than fail the load
        df = df.dropDuplicates(["CBM", "cust_id", "rm_role_cd"])
    if should_mask(environment):
        leaked = df.where(~F.col("cust_id").contains("*")).count()
        assert leaked == 0, "mask udf did not apply to %s ids" % leaked
    ship(df.select(*IQ_RM_BOOK_COLS), iq_table, proc, environment, params=[business_date])
    return n


def band_case(col: str = "score") -> str:
    # CASE expression built from BANDS so the thresholds live in one place
    parts = ["WHEN %s >= %s THEN '%s'" % (col, t, b) for t, b in BANDS]
    return "CASE " + " ".join(parts) + " ELSE 'VERY LOW' END"


def load_attrition_scores(spark, business_date, environment, rec=None, run_date=None, model_nm=PROD_MODEL):
    # IQ only shows the newest run of the production model, re-deciled over active customers
    iq_table, proc = IQ_TABLE_MAP[MART_ATTRITION_SCORES]
    run_date = run_date or spark.sql(f"""
        SELECT max(run_date) AS rd FROM {MART_ATTRITION_SCORES} WHERE model_nm = '{model_nm}'
    """).first()["rd"]
    print("attrition scores run_date", run_date, "model", model_nm)
    df = spark.sql("""
        SELECT s.cust_id,
               s.model_nm,
               s.score,
               CAST(11 - ntile(10) OVER (ORDER BY s.score DESC) AS TINYINT) AS score_decile,
               {band} AS score_band,
               s.model_version,
               s.run_date
        FROM {tbl} s
        JOIN SYNTH_CORE.core_customer_dim d ON s.cust_id = d.cust_id AND d.is_active = 1
        WHERE s.run_date = '{rd}' AND s.model_nm = '{m}'
    """.format(band=band_case("s.score"), tbl=MART_ATTRITION_SCORES, rd=run_date, m=model_nm))

    schema_check(df, IQ_ATTRITION_COLS, iq_table)
    # band order must follow score order (decile 10 = highest risk, the app sorts descending)
    bands = df.groupBy("score_band").agg(F.min("score").alias("lo"), F.max("score").alias("hi")).collect()
    for r in sorted(bands, key=lambda x: x["lo"]):
        print("%-10s %.4f %.4f" % (r["score_band"], r["lo"], r["hi"]))

    # conform to the explicit schema (tinyint decile, non-null cust_id) before the bulk insert
    typed = spark.createDataFrame(df.select(*IQ_ATTRITION_COLS).rdd, IQ_ATTRITION_SCHEMA)
    ship(typed, iq_table, proc, environment, params=[run_date, model_nm])
    return len(bands)


def load_shap_explanations(spark, business_date, environment, rec=None, run_date=None):
    # mart is long (cust, model, feature, shap_value, rank); IQ wants the top 3 features side by side
    iq_table, proc = IQ_TABLE_MAP[MART_SHAP_EXPLANATIONS]
    run_date = run_date or spark.table(MART_SHAP_EXPLANATIONS).agg(F.max("run_date")).first()[0]
    top = spark.sql(f"""
        SELECT cust_id, model_nm, feature_nm, shap_value, run_date,
               row_number() OVER (PARTITION BY cust_id ORDER BY abs(shap_value) DESC, feature_nm) AS k
        FROM SYNTH_MART.mart_shap_explanations
        WHERE run_date = '{run_date}' AND model_nm = '{PROD_MODEL}'
    """).where(F.col("k") <= TOP_K).persist(StorageLevel.MEMORY_AND_DISK)
    print("shap top-k rows:", top.count(), run_date)

    m = F.create_map(*[x for k, v in FEATURE_LABELS.items() for x in (F.lit(k), F.lit(v))])
    labeled = top.withColumn("feature_nm", F.coalesce(m[F.col("feature_nm")],
                                                      F.initcap(F.regexp_replace("feature_nm", "_", " "))))
    aggs = []
    for k in range(1, TOP_K + 1):
        aggs.append(F.max(F.when(F.col("k") == k, F.col("feature_nm"))).alias("feature_%d" % k))
        aggs.append(F.max(F.when(F.col("k") == k, F.round(F.col("shap_value"), 5))).alias("shap_%d" % k))
    wide = labeled.groupBy("cust_id", "model_nm", "run_date").agg(*aggs)

    total = wide.count()
    for c in wide.columns:
        if c.startswith("feature_") or c.startswith("shap_"):
            print(c, wide.schema[c].dataType.simpleString(), "nulls:", wide.where(F.col(c).isNull()).count(), "/", total)
    # print(wide.where("feature_1 is null").count())

    ship(wide.select(*IQ_SHAP_COLS), iq_table, proc, environment, params=[run_date])
    top.unpersist()
    return total


def read_iq_watermark(spark, environment, default="1900-01-01"):
    # what IQ already has; read straight off SQL Server (skipped in DRY_RUN, nothing may connect)
    if os.getenv("DRY_RUN", "1") != "0":
        print("DRY_RUN: would read max(run_date) from dbo.IQ_ScoreHistory")
        return default
    url, props = get_sql_server_properties(environment, HOME_PATH)
    try:
        r = (spark.read.format("jdbc")
             .option("url", url)
             .option("driver", props["driver"])
             .option("query", "SELECT max(run_date) AS mx FROM dbo.IQ_ScoreHistory")
             .option("user", props["user"])
             .option("password", props["password"])
             .load().first())
        return r["mx"] or default
    except Exception as e:
        print("could not read IQ_ScoreHistory, loading everything:", str(e)[:120])
        return default


def load_score_history(spark, business_date, environment, rec=None):
    # score history is append-only in IQ: send the run_dates IQ doesn't have yet
    iq_table, proc = IQ_TABLE_MAP[MART_SCORE_HISTORY]
    last = read_iq_watermark(spark, environment)
    df = spark.sql(f"""
        SELECT cust_id, model_nm, round(score, 6) AS score, run_date
        FROM {MART_SCORE_HISTORY}
        WHERE run_date > '{last}'
    """).dropDuplicates(["cust_id", "model_nm", "run_date"])
    if not df.take(1):
        print("nothing new to load after", last)
        return 0
    new_dates = sorted(r[0] for r in df.select("run_date").distinct().take(100))
    print("new run_dates:", new_dates)
    bad = df.where((F.col("score") < 0) | (F.col("score") > 1) | F.col("score").isNull()).count()
    if bad:
        print("out of range / null scores dropped:", bad)
        df = df.where(F.col("score").between(0, 1))
    ship(df.select(*IQ_SCORE_HISTORY_COLS), iq_table, proc, environment, mode="append")
    return len(new_dates)


def load_model_metrics(spark, business_date, environment, rec=None):
    # tiny table (a few hundred rows per run) so the checks run in pandas
    iq_table, proc = IQ_TABLE_MAP[AUD_MODEL_METRICS]
    mm = spark.sql("SELECT model_nm, model_version, metric_nm, metric_val, run_date FROM SYNTH_AUDIT.aud_model_metrics")
    run_date = mm.agg(F.max("run_date")).first()[0]
    pdf = mm.where(F.col("run_date") == run_date).toPandas()
    print("metrics rows:", len(pdf), "run_date", run_date)
    problems = []
    for (model_nm, version), grp in pdf.groupby(["model_nm", "model_version"]):
        have = set(grp["metric_nm"].str.lower())
        missing = [m for m in REQUIRED_METRICS if m not in have]
        if missing:
            problems.append("%s %s missing %s" % (model_nm, version, missing))
        out_of_range = grp[(grp["metric_val"] < 0) | (grp["metric_val"] > 1)]
        for _, r in out_of_range.iterrows():
            problems.append("%s %s %s=%s out of range" % (model_nm, version, r["metric_nm"], r["metric_val"]))
    for p in problems:
        print("PROBLEM:", p)
    assert not problems, "model metrics failed checks"
    auc = pdf[pdf["metric_nm"].str.lower() == "auc"]
    if not auc.empty:
        print(auc.pivot_table(index="model_nm", columns="model_version", values="metric_val", aggfunc="max")
              .round(4).to_string())
    pdf["metric_val"] = pdf["metric_val"].round(6)
    ship(spark.createDataFrame(pdf[IQ_MODEL_METRICS_COLS]), iq_table, proc, environment, params=[run_date])
    return len(pdf)


def chart_dates(spark, as_of, days=CHART_DAYS, month_ends=MONTH_END_POINTS):
    # walk back over calendar days until we have enough business days, plus prior month ends
    lower = date_minus_days(as_of, int(days * 1.6) + 7)
    cal = spark.sql(f"""
        SELECT date_format(cal_date, 'yyyy-MM-dd') AS d, fiscal_month
        FROM SYNTH_STAGE.stg_business_calendar
        WHERE is_business_day = 1 AND cal_date BETWEEN add_months('{as_of}', -{month_ends + 1}) AND '{as_of}'
    """)
    recent = [r["d"] for r in cal.where(F.col("d") >= lower).orderBy(F.desc("d")).take(days)]
    me = [r["d"] for r in cal.where(F.col("fiscal_month") != F.lit(period_from_date(as_of)))
          .groupBy("fiscal_month").agg(F.max("d").alias("d")).take(month_ends + 1)]
    return sorted(set(recent) | set(me))


def load_daily_balances(spark, business_date, environment, rec=None):
    # IQ shows a 30 business day balance chart per customer and product family, plus 6 month-end points.
    # SQL is built per chunk of dates; one IN list with 36 dates broke partition pruning on the old metastore
    iq_table, proc = IQ_DAILY_BALANCES
    dates = chart_dates(spark, business_date)
    print("as_of", business_date, "dates:", len(dates), dates[:3], "...", dates[-3:])
    df = None
    for i in range(0, len(dates), CHUNK):
        chunk = dates[i:i + CHUNK]
        print("eeeee chunk", chunk[0], "->", chunk[-1])
        part = spark.sql(
            "SELECT cust_id, product_family, business_date, "
            "sum(ledger_bal) AS ledger_bal, sum(avail_bal) AS avail_bal, sum(avg_bal_mtd) AS avg_bal_mtd "
            "FROM SYNTH_CORE.core_daily_balances "
            "WHERE business_date IN (" + ",".join("'%s'" % d for d in chunk) + ") "
            "GROUP BY cust_id, product_family, business_date"
        )
        df = part if df is None else df.unionByName(part)
    df = df.cache()
    n = df.count()
    assert n >= MIN_ROWS.get(iq_table, 1), "too few daily balance rows: %s" % n
    for name in ["ledger_bal", "avail_bal", "avg_bal_mtd"]:
        # decimal precision has to fit the SQL Server decimal(18,2) columns
        print(name, [f.dataType.simpleString() for f in df.schema.fields if f.name == name])
    got = set(r[0] for r in df.select("business_date").distinct().take(500))
    holes = [d for d in dates if d not in got]
    if holes:
        print("WARNING: no balances for", holes)
    assert not any(decimal_overflow_check(df, iq_table).values()), "balances too large for the IQ decimal columns"
    assert duplicate_key_check(df, iq_table) == 0, "duplicate cust/product/date rows"
    ship(df.select(*IQ_DAILY_BAL_COLS), iq_table, proc, environment, params=[dates[0], dates[-1]])
    df.unpersist()
    return n


def purge_iq_staging(environment, iq_table):
    # TRUNCATE on the stage copy before a full reload; the merge proc can't do it under the service login
    cfg = get_config(environment)
    url = "jdbc:sqlserver://%s:1433;databaseName=%s" % (cfg["sql_server_host"], cfg["sql_server_db"])
    stmt = "TRUNCATE TABLE stage." + iq_table
    if os.getenv("DRY_RUN", "1") != "0" or jaydebeapi is None:
        print("DRY_RUN:", stmt)
        return False
    conn = jaydebeapi.connect("com.microsoft.sqlserver.jdbc.SQLServerDriver", url,
                              [IQ_STAGING_USER, IQ_STAGING_PASSWORD], "/opt/synth/jars/mssql-jdbc-9.2.1.jre8.jar")
    try:
        curs = conn.cursor()
        curs.execute(stmt)
        curs.close()
    finally:
        conn.close()
    return True


def load_job_runs(spark, business_date, environment, rec=None, days_back=JOB_RUN_DAYS):
    # job run history for the IQ admin page, last 30 days, no checks (empty is fine)
    if rec is not None:
        rec.flush()   # so tonight's rows go out too
    iq_table, proc = IQ_TABLE_MAP[AUD_JOB_RUNS]
    since = date_minus_days(business_date, days_back)
    df = spark.sql(
        "SELECT job_nm, run_id, start_ts, end_ts, status_cd, row_cnt, business_date FROM "
        + AUD_JOB_RUNS + " WHERE business_date >= '" + since + "'"
    )
    # print(df.where("status_cd = 'F'").orderBy("start_ts").show(50, False))
    if os.getenv("IQ_FULL_RELOAD", "0") == "1":
        purge_iq_staging(environment, iq_table)
    ship(df.select(*IQ_JOB_RUNS_COLS), iq_table, proc, environment)
    return None


#####################################################################
# dispatcher (was run_all_iq.py)
#####################################################################
# (name, function) in dependency order: the rm book is built before it is loaded
JOBS = [
    ("build_rm_book", build_rm_book),
    ("customer_summary", load_customer_summary),
    ("rm_book", load_rm_book),
    ("attrition_scores", load_attrition_scores),
    ("score_history", load_score_history),
    ("shap_explanations", load_shap_explanations),
    ("daily_balances", load_daily_balances),
    ("model_metrics", load_model_metrics),
    ("job_runs", load_job_runs),
]

# jobs that may fail without stopping the run (nice-to-have screens)
OPTIONAL_JOBS = {"model_metrics", "job_runs", "shap_explanations"}

# jobs paused while the app team rebuilds the screen
# PAUSED = {"shap_explanations"}
PAUSED = set()


def parse_args(argv=None):
    p = argparse.ArgumentParser(description="Build the RM book and load the IQ SQL Server tables")
    p.add_argument("--job", default="all", help="all or comma separated job names")
    p.add_argument("--env", default=os.getenv("SQL_ENVIRONMENT", "dev"), help="dev or prod SQL Server")
    p.add_argument("--business-date", default=None, help="yyyy-mm-dd; latest business date when omitted")
    p.add_argument("--continue-on-error", action="store_true", help="keep going after a failed job")
    p.add_argument("--memory", type=int, default=300, help="total executor memory GB")
    p.add_argument("--vcpu", type=int, default=20, help="total executor vcpu")
    return p.parse_args(argv)


def run_job(name, fn, spark, business_date, environment, rec):
    rec.start(name)
    for attempt in range(RETRIES + 1):
        try:
            t0 = time.time()
            rows = fn(spark, business_date, environment, rec)
            rec.finish(name, True, rows)
            print("eeeee %s ok in %.1fs rows=%s" % (name, time.time() - t0, rows))
            return True
        except Exception:
            traceback.print_exc()
            print("FAILED", name, "attempt", attempt + 1)
    rec.finish(name, False)
    return False


def main(spark, job="all", business_date=None, environment=None, continue_on_error=False):
    environment = environment or os.getenv("SQL_ENVIRONMENT", "dev")
    business_date = business_date or get_most_recent_business_date(spark) or DEFAULT_RUN_DATE
    names = [j[0] for j in JOBS]
    wanted = names if job == "all" else [x.strip() for x in job.split(",") if x.strip()]
    unknown = set(wanted) - set(names)
    if unknown:
        raise ValueError("unknown jobs: %s" % sorted(unknown))
    print("run_iq_loads", environment, business_date, wanted)

    rec = JobRunRecorder(spark, business_date)
    results = {}
    for name, fn in JOBS:
        if name not in wanted or name in PAUSED:
            continue
        ok = run_job(name, fn, spark, business_date, environment, rec)
        results[name] = ok
        if not ok and name not in OPTIONAL_JOBS and not continue_on_error:
            print("stopping after", name)
            break
    rec.flush()
    invalidate_impala(AUD_JOB_RUNS)
    print(json.dumps(results, indent=1))
    return results


if __name__ == "__main__":
    args = parse_args()
    spark = generate_spark_instance(total_memory=args.memory, total_vcpu=args.vcpu, app_name="synthmart-iq-loads")
    res = main(spark, args.job, args.business_date, args.env, args.continue_on_error)
    spark.stop()
    sys.exit(0 if all(res.values()) else 1)
