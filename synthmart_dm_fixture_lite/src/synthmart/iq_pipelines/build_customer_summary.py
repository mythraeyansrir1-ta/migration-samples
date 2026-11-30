#####################################################################################
# build_customer_summary.py
#
# Builds SYNTH_MART.mart_customer_summary, the one-row-per-customer table behind the
# IQ "Customer Summary" screen. Pulls together:
#   - customer dim (segment, branch, active flag)          SYNTH_CORE
#   - balances on the business date                        SYNTH_CORE
#   - 12 month revenue                                     SYNTH_FEATURES / SYNTH_CORE
#   - product count                                        SYNTH_CORE / SYNTH_FEATURES
#   - latest attrition score                               SYNTH_MART (ml_model output)
#   - primary relationship manager                         SYNTH_STAGE
#
# Run after the ml scoring job and before run_iq_loads --job customer_summary (which loads IQ).
#
# History:
#   2024-09  first version (balances + segment only)
#   2024-12  added attrition score
#   2025-03  revenue fallback to core_revenue_monthly when features are late
#   2025-06  RM ranking rewrite (multiple primaries in the CRM feed)
#   2025-09  refactor: iq_utils folded in here / run_iq_loads, write goes through insertInto
#####################################################################################
import os, sys, copy, time
import datetime
import argparse

from pyspark.sql import DataFrame as DF, SparkSession
from pyspark.sql import Window
import pyspark.sql.functions as F
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType, DoubleType, StringType

from sparkprofile import generate_spark_instance
from lakeio import invalidate_impala
from lakeio import get_schema
from synthmart.data_engineering.utils import (
    get_most_recent_business_date,
    date_minus_days,
    period_from_date,
    month_end_list,
    timed,
)
from synthmart.iq_pipelines.schema_constants import *


#############################
# Creating variables
#############################
CORE_DB = "SYNTH_CORE"
FEAT_DB = "SYNTH_FEATURES"
STAGE_DB = "SYNTH_STAGE"

DEFAULT_BUSINESS_DATE = "2025-07-27"
SHUFFLE_PARTITIONS = "600"

# preferred model order when more than one attrition model scored the customer
MODEL_PREFERENCE = ["attrition_gbt", "attrition_rfc", "attrition_sklearn_rf"]

# how far back we look for a score before treating the customer as unscored
SCORE_LOOKBACK_DAYS = 45

# customers below this total balance AND revenue are excluded from IQ (dormant)
DORMANT_BAL = 1.00
DORMANT_REV = 0.00

# segment overrides requested by the business (ticket SM-301), applied after the dim
SEGMENT_OVERRIDES = {
    "WLTH": "CONS",      # wealth is shown under consumer in IQ until the wealth screens ship
    "UNK": "CONS",
}

# product families that count toward product_cnt in IQ (excludes internal GL products)
COUNTABLE_FAMILIES = ["DDA", "SAV", "CD", "LOAN", "MORT", "CARD", "LOC", "TM", "INV"]

# old business dates used for the parallel run with the legacy summary
# PARALLEL_RUN_DATES = ["2025-01-31", "2025-02-28", "2025-03-31"]
# PARALLEL_RUN_DATES = ["2025-04-30", "2025-05-30"]

DEBUG = os.getenv("CS_DEBUG", "0") == "1"


def rename_rm(df):
    # the app calls the relationship manager CBM
    if "a_user_id" in df.columns:
        return df.withColumnRenamed("a_user_id", "CBM")
    return df


def duplicate_key_check(df, iq_table):
    # same check run_iq_loads does before the bulk insert, keys from schema_constants.IQ_KEYS
    keys = IQ_KEYS.get(iq_table)
    if not keys:
        return 0
    dups = df.groupBy(*keys).count().where(F.col("count") > 1).count()
    if dups:
        print("WARNING", iq_table, "duplicate keys:", dups)
    return dups


def resolve_dates(spark, business_date=None):
    """Works out the business date, period and the look-back windows.

    Args:
        spark (SparkSession): Active session.
        business_date (str): yyyy-mm-dd override; most recent business date when None.

    Returns:
        dict: business_date, period, prior_business_date, score_floor, periods_12m.
    """
    bd = business_date or get_most_recent_business_date(spark)
    period = period_from_date(bd)
    prior_bd = get_most_recent_business_date(spark, date_minus_days(bd, 1))
    out = {
        "business_date": bd,
        "period": period,
        "prior_business_date": prior_bd,
        "score_floor": date_minus_days(bd, SCORE_LOOKBACK_DAYS),
        "periods_12m": month_end_list(period, 12),
    }
    print("dates:", out)
    return out


class CustomerSummaryBuilder(object):

    def __init__(self, spark, dates, debug=DEBUG):

        self.spark = spark

        self.dates = dates

        self.bd = dates["business_date"]

        self.period = dates["period"]

        self.debug = debug

        self.frames = {}


    #################################################################
    # Stage 1 - customer base
    #################################################################
    def stage_customer_base(self):

        base = self.spark.sql("""
            SELECT cust_id, segment_cd, branch_id, region_cd, household_id, is_active
            FROM SYNTH_CORE.core_customer_dim
            WHERE is_active = 1
        """)

        # apply the segment overrides
        seg = F.col("segment_cd")
        for old, new in SEGMENT_OVERRIDES.items():
            seg = F.when(F.col("segment_cd") == old, F.lit(new)).otherwise(seg)
        base = base.withColumn("segment_cd", seg)

        # print(base.groupBy("segment_cd").count().show())

        base = base.dropDuplicates(["cust_id"])
        base.createOrReplaceTempView("v_cs_base")

        if self.debug:
            print("base:", base.count())

        self.frames["base"] = base

        return base


    #################################################################
    # Stage 2 - balances on the business date
    #################################################################
    def stage_balances(self):

        bal = self.spark.sql(f"""
            SELECT cust_id,
                   sum(ledger_bal) AS total_bal,
                   sum(CASE WHEN product_family IN ('DDA', 'SAV', 'CD') THEN ledger_bal ELSE 0 END) AS dep_bal,
                   sum(CASE WHEN product_family IN ('LOAN', 'MORT', 'LOC', 'CARD') THEN ledger_bal ELSE 0 END) AS lend_bal,
                   count(DISTINCT acct_id) AS acct_cnt
            FROM {CORE_DB}.core_daily_balances
            WHERE business_date = '{self.bd}'
            GROUP BY cust_id
        """)

        # if the daily load is missing for the business date fall back to last month end
        n = bal.count()
        print("balances for", self.bd, ":", n)
        if n == 0:
            print("WARNING: no daily balances for", self.bd, "- falling back to monthly end_bal")
            prior_period = month_end_list(self.period, 2)[1]
            bal = self.spark.sql(f"""
                SELECT cust_id,
                       sum(end_bal) AS total_bal,
                       sum(CASE WHEN product_family IN ('DDA', 'SAV', 'CD') THEN end_bal ELSE 0 END) AS dep_bal,
                       sum(CASE WHEN product_family IN ('LOAN', 'MORT', 'LOC', 'CARD') THEN end_bal ELSE 0 END) AS lend_bal,
                       CAST(NULL AS BIGINT) AS acct_cnt
                FROM SYNTH_CORE.core_monthly_balances
                WHERE period = '{prior_period}'
                GROUP BY cust_id
            """)

        self.frames["balances"] = bal

        return bal


    #################################################################
    # Stage 3 - 12 month revenue
    #################################################################
    def stage_revenue(self):

        rev = (
            self.spark.table("SYNTH_FEATURES.ftr_revenue_monthly")
            .where(F.col("period") == self.period)
            .select("cust_id", "total_rev_12m", "rev_rank")
        )

        if rev.take(1):
            self.frames["revenue"] = rev
            return rev

        # features not built yet for the period -> sum the last 12 core revenue months
        print("ftr_revenue_monthly empty for", self.period, ", using core_revenue_monthly")
        periods = ",".join("'" + p + "'" for p in self.dates["periods_12m"])
        rev = self.spark.sql(
            "SELECT cust_id, sum(total_rev) AS total_rev_12m, "
            "dense_rank() OVER (ORDER BY sum(total_rev) DESC) AS rev_rank "
            "FROM " + CORE_DB + ".core_revenue_monthly "
            "WHERE period IN (" + periods + ") "
            "GROUP BY cust_id"
        )

        # rev = rev.where("total_rev_12m > 0")   # removed, the app wants zero revenue customers too

        self.frames["revenue"] = rev

        return rev


    #################################################################
    # Stage 4 - product count
    #################################################################
    def stage_products(self):

        holdings = (
            self.spark.table(CORE_DB + ".core_product_holdings")
            .where((F.col("period") == self.period) & (F.col("holding_flag") == 1))
            .where(F.col("product_family").isin(COUNTABLE_FAMILIES))
            .groupBy("cust_id")
            .agg(F.countDistinct("product_family").alias("product_cnt_core"))
        )

        c360 = self.spark.sql(f"""
            SELECT cust_id, product_cnt AS product_cnt_c360, digital_flag
            FROM SYNTH_FEATURES.ftr_customer_360
            WHERE period = '{self.period}'
        """)

        # core holdings win, c360 fills the gaps (c360 is a month behind on new accounts)
        prod = (
            holdings.join(c360, "cust_id", "full_outer")
            .withColumn("product_cnt", F.coalesce("product_cnt_core", "product_cnt_c360", F.lit(0)))
            .withColumn("product_cnt_diff",
                        F.abs(F.coalesce("product_cnt_core", F.lit(0)) - F.coalesce("product_cnt_c360", F.lit(0))))
        )

        if self.debug:
            prod.where("product_cnt_diff > 2").show(20, False)

        self.frames["products"] = prod.select("cust_id", "product_cnt", "digital_flag")

        return self.frames["products"]


    #################################################################
    # Stage 5 - attrition score
    #################################################################
    def stage_scores(self):

        # one score per customer: newest run_date first, then model preference
        pref_case = "CASE model_nm " + " ".join(
            "WHEN '%s' THEN %d" % (m, i) for i, m in enumerate(MODEL_PREFERENCE)) + " ELSE 99 END"

        scores = self.spark.sql(f"""
            WITH recent AS (
                SELECT cust_id, model_nm, score, score_band, run_date,
                       {pref_case} AS model_pref
                FROM SYNTH_MART.mart_attrition_scores
                WHERE run_date BETWEEN '{self.dates["score_floor"]}' AND '{self.bd}'
                  AND score IS NOT NULL
            ),
            ranked AS (
                SELECT r.*,
                       row_number() OVER (PARTITION BY cust_id ORDER BY run_date DESC, model_pref ASC) AS rn
                FROM recent r
            )
            SELECT cust_id, score AS attrition_score, score_band, model_nm, run_date AS score_run_date
            FROM ranked
            WHERE rn = 1
        """)

        scores.createOrReplaceTempView("v_cs_scores")

        # print("eeeee scores")
        # print(scores.count())

        self.frames["scores"] = scores

        return scores


    #################################################################
    # Stage 6 - primary relationship manager
    #################################################################
    def stage_rm(self):

        # the CRM feed sometimes has 2+ primaries for one customer; pick a stable one
        rm = self.spark.table("SYNTH_STAGE.stg_rm_portfolio").where(F.col("snapshot_month") == self.period)

        w = Window.partitionBy("cust_id").orderBy(
            F.col("is_primary").desc(),
            F.when(F.col("rm_role_cd") == "PRI", 0).when(F.col("rm_role_cd") == "TM", 1).otherwise(2),
            F.col("a_user_id"),
        )
        rm = (
            rm.withColumn("rm_rank", F.row_number().over(w))
            .where(F.col("rm_rank") == 1)
            .select("cust_id", "a_user_id", "rm_role_cd", "is_primary")
        )

        # the shared pool id is not a real RM
        rm = rm.where(F.col("a_user_id") != "POOL0000")

        self.frames["rm"] = rm.cache()

        print("rm rows:", self.frames["rm"].count())

        return self.frames["rm"]


    #################################################################
    # Stage 7 - assemble
    #################################################################
    def stage_assemble(self):

        # one inputs frame keyed on cust_id, so the SQL below only has three views to deal with
        inputs = (
            self.frames["balances"].select("cust_id", "total_bal")
            .join(self.frames["revenue"].select("cust_id", "total_rev_12m"), "cust_id", "full_outer")
            .join(self.frames["products"], "cust_id", "full_outer")
            .join(self.frames["rm"].select("cust_id", "a_user_id"), "cust_id", "full_outer")
        )
        # self.frames["balances"].createOrReplaceTempView("v_cs_bal")
        # self.frames["revenue"].createOrReplaceTempView("v_cs_rev")
        # self.frames["products"].createOrReplaceTempView("v_cs_prod")
        # self.frames["rm"].createOrReplaceTempView("v_cs_rm")
        inputs.createOrReplaceTempView("v_cs_inputs")

        final = self.spark.sql(f"""
            WITH joined AS (
                SELECT /*+ BROADCAST(s) */
                       b.cust_id,
                       i.a_user_id,
                       b.segment_cd,
                       b.region_cd,
                       coalesce(i.total_bal, 0) AS total_bal,
                       coalesce(i.total_rev_12m, 0) AS total_rev_12m,
                       coalesce(i.product_cnt, 0) AS product_cnt,
                       s.attrition_score,
                       s.score_band,
                       i.digital_flag
                FROM v_cs_base b
                LEFT JOIN v_cs_inputs i ON b.cust_id = i.cust_id
                LEFT JOIN v_cs_scores s ON b.cust_id = s.cust_id
            ),
            flagged AS (
                SELECT j.*,
                       CASE WHEN total_bal < {DORMANT_BAL} AND total_rev_12m <= {DORMANT_REV} THEN 1 ELSE 0 END AS is_dormant
                FROM joined j
            )
            SELECT cust_id,
                   a_user_id,
                   segment_cd,
                   CAST(total_bal AS DECIMAL(18,2)) AS total_bal,
                   CAST(total_rev_12m AS DECIMAL(18,2)) AS total_rev_12m,
                   CAST(product_cnt AS SMALLINT) AS product_cnt,
                   attrition_score,
                   '{self.bd}' AS business_date
            FROM flagged
            WHERE is_dormant = 0
              AND segment_cd <> 'EMP'
        """)

        self.frames["final"] = final.cache()

        print("eeeee final")
        print(self.frames["final"].count())

        return self.frames["final"]


    #################################################################
    # Stage 8 - checks
    #################################################################
    def stage_checks(self):

        final = self.frames["final"]

        # Grabbing one row to check if any values exist
        assert final.take(1), "customer summary is empty for " + self.bd

        # schema vs catalog (types are cast on insert, names must match)
        expected = [f.name for f in get_schema(MART_CUSTOMER_SUMMARY).fields]
        for col_nm in expected:
            if col_nm not in final.columns:
                raise ValueError("missing column %s in customer summary" % col_nm)

        # null shares on the important columns
        null_cols = ["a_user_id", "segment_cd", "attrition_score"]
        nulls = final.select([F.sum(F.col(c).isNull().cast("long")).alias(c) for c in null_cols]).first()
        for c in null_cols:
            share = float(nulls[c] or 0) / max(final.count(), 1)
            print("null share %-16s %.3f" % (c, share))
            if c == "a_user_id" and share > 0.30:
                print("WARNING: more than 30% of customers have no RM")

        # duplicate keys
        dups = duplicate_key_check(rename_rm(final), "IQ_CustomerSummary")
        assert dups == 0, "duplicate cust_id in customer summary"

        # segment distribution, for the run log
        seg_rows = final.groupBy("segment_cd").count().orderBy("segment_cd").collect()
        for r in seg_rows:
            print("segment", r["segment_cd"], r["count"])

        # score band distribution vs scored share
        scored = final.where(F.col("attrition_score").isNotNull()).count()
        print("scored customers:", scored, "of", final.count())

        return True


    #################################################################
    # Stage 9 - compare with the prior business date
    #################################################################
    def stage_compare_prior(self):

        prior_bd = self.dates["prior_business_date"]
        prior = self.spark.sql(f"""
            SELECT count(*) AS cust_cnt, sum(total_bal) AS total_bal, avg(attrition_score) AS avg_score
            FROM SYNTH_MART.mart_customer_summary
            WHERE business_date = '{prior_bd}'
        """).first()

        cur = self.frames["final"].agg(
            F.count("*").alias("cust_cnt"),
            F.sum("total_bal").alias("total_bal"),
            F.avg("attrition_score").alias("avg_score"),
        ).first()

        print("prior", prior_bd, prior)
        print("current", self.bd, cur)

        if prior is None or not prior["cust_cnt"]:
            print("no prior summary to compare")
            return None

        chg = (cur["cust_cnt"] - prior["cust_cnt"]) / float(prior["cust_cnt"])
        print("customer count change vs prior: %.2f%%" % (chg * 100))
        if abs(chg) > 0.05:
            print("WARNING: customer count moved more than 5%")

        # balance swing is noisy at month end, print only
        if prior["total_bal"] and cur["total_bal"]:
            bal_chg = float(cur["total_bal"] - prior["total_bal"]) / float(prior["total_bal"])
            print("total balance change vs prior: %.2f%%" % (bal_chg * 100))

        return chg


    #################################################################
    # Stage 10 - write
    #################################################################
    def stage_write(self):

        # self.frames["final"].createOrReplaceTempView("v_cs_final")
        # self.spark.sql(f"""
        #     INSERT OVERWRITE TABLE SYNTH_MART.mart_customer_summary PARTITION (business_date = '{self.bd}')
        #     SELECT cust_id, a_user_id, segment_cd, total_bal, total_rev_12m, product_cnt, attrition_score
        #     FROM v_cs_final
        # """)
        # final.write.mode("overwrite").insertInto(MART_CUSTOMER_SUMMARY)   # old way, wiped all partitions once

        # column order = catalog order, business_date last; dynamic partition overwrite only replaces this date
        out = self.frames["final"].select(
            "cust_id", "a_user_id", "segment_cd", "total_bal", "total_rev_12m", "product_cnt",
            "attrition_score", "business_date")
        out.write.insertInto(MART_CUSTOMER_SUMMARY, overwrite=True)

        invalidate_impala(MART_CUSTOMER_SUMMARY)

        print("written", MART_CUSTOMER_SUMMARY, self.bd)


    def cleanup(self):

        for k in ("rm", "final"):
            if k in self.frames:
                self.frames[k].unpersist()

        for v in ("v_cs_base", "v_cs_inputs", "v_cs_scores"):
            self.spark.catalog.dropTempView(v)


    def run(self, skip_write=False):

        stages = [
            "stage_customer_base",
            "stage_balances",
            "stage_revenue",
            "stage_products",
            "stage_scores",
            "stage_rm",
            "stage_assemble",
            "stage_checks",
            "stage_compare_prior",
        ]
        timings = {}
        for s in stages:
            t0 = time.time()
            getattr(self, s)()
            timings[s] = round(time.time() - t0, 1)
            print(s, "done in", timings[s], "s")

        if not skip_write:
            self.stage_write()

        print("timings:", timings)

        self.cleanup()

        return timings


###########################################################################
# Ad-hoc helpers used when the business questions a number in IQ
###########################################################################
def explain_customer(spark, cust_id, business_date):
    # prints every input row for one customer, handy for SM tickets
    print("---- customer", cust_id, business_date)
    spark.table("SYNTH_CORE.core_customer_dim").where(F.col("cust_id") == cust_id).show(5, False)
    (spark.table(CORE_DB + ".core_daily_balances")
     .where((F.col("cust_id") == cust_id) & (F.col("business_date") == business_date))
     .show(50, False))
    (spark.table(MART_ATTRITION_SCORES)
     .where(F.col("cust_id") == cust_id)
     .orderBy(F.col("run_date").desc())
     .show(10, False))
    (spark.table(STAGE_DB + ".stg_rm_portfolio")
     .where(F.col("cust_id") == cust_id)
     .orderBy(F.col("snapshot_month").desc())
     .show(10, False))


def score_band_crosstab(spark, business_date):
    # segment x band, the business likes this one in the monthly deck
    summ = spark.table(MART_CUSTOMER_SUMMARY).where(F.col("business_date") == business_date)
    bands = (
        summ.withColumn("band", F.when(F.col("attrition_score") >= 0.7, "HIGH")
                        .when(F.col("attrition_score") >= 0.4, "MED")
                        .when(F.col("attrition_score").isNotNull(), "LOW")
                        .otherwise("NONE"))
        .groupBy("segment_cd").pivot("band", ["HIGH", "MED", "LOW", "NONE"]).count()
        .fillna(0)
        .orderBy("segment_cd")
    )
    bands.show(20, False)
    return bands


def top_balance_movers(spark, business_date, prior_business_date, n=25):
    cur = spark.table(MART_CUSTOMER_SUMMARY).where(F.col("business_date") == business_date) \
        .select("cust_id", F.col("total_bal").alias("bal_now"))
    prv = spark.table(MART_CUSTOMER_SUMMARY).where(F.col("business_date") == prior_business_date) \
        .select("cust_id", F.col("total_bal").alias("bal_prior"))
    mv = (
        cur.join(prv, "cust_id", "inner")
        .withColumn("delta", F.col("bal_now") - F.col("bal_prior"))
        .orderBy(F.abs(F.col("delta")).desc())
        .limit(n)
    )
    mv.show(n, False)
    return mv


def household_rollup(spark, business_date):
    """Rolls the customer summary up to household level.

    Not loaded to IQ yet; the household screen is still in design. The numbers are
    printed so the app team can size the table.

    Args:
        spark (SparkSession): Active session.
        business_date (str): yyyy-mm-dd partition of the summary.

    Returns:
        DataFrame: household_id, member_cnt, hh_bal, hh_rev, max_score.
    """
    summ = spark.table(MART_CUSTOMER_SUMMARY).where(F.col("business_date") == business_date)
    hh = spark.table(CORE_DB + ".core_household").select("household_id", "cust_id", "hh_role_cd")

    roll = (
        summ.join(hh, "cust_id", "left")
        .withColumn("household_id", F.coalesce("household_id", F.concat(F.lit("S"), F.col("cust_id"))))
        .groupBy("household_id")
        .agg(
            F.count("cust_id").alias("member_cnt"),
            F.sum("total_bal").alias("hh_bal"),
            F.sum("total_rev_12m").alias("hh_rev"),
            F.max("attrition_score").alias("max_score"),
            F.sum(F.when(F.col("hh_role_cd") == "HEAD", 1).otherwise(0)).alias("head_cnt"),
        )
    )

    # households with no HEAD happen when the head customer is inactive
    no_head = roll.where(F.col("head_cnt") == 0).count()
    print("households:", roll.count(), "without head:", no_head)

    return roll


def region_summary(spark, business_date):
    # region totals for the run log, joined back to the dim for region_cd
    summ = spark.table(MART_CUSTOMER_SUMMARY).where(F.col("business_date") == business_date)
    dim = spark.table(CORE_DB + ".core_customer_dim").select("cust_id", "region_cd")
    reg = (
        summ.join(dim, "cust_id", "left")
        .groupBy(F.coalesce("region_cd", F.lit("UNK")).alias("region_cd"))
        .agg(
            F.count("*").alias("cust_cnt"),
            F.round(F.sum("total_bal") / 1e6, 2).alias("bal_mm"),
            F.round(F.sum("total_rev_12m") / 1e3, 1).alias("rev_k"),
            F.round(F.avg("attrition_score"), 4).alias("avg_score"),
        )
        .orderBy(F.col("bal_mm").desc())
    )
    reg.show(50, False)
    return reg


def rm_coverage(spark, business_date, min_book=25):
    # RMs with tiny books usually mean an assignment feed problem
    summ = spark.table(MART_CUSTOMER_SUMMARY).where(F.col("business_date") == business_date)
    books = (
        summ.where(F.col("a_user_id").isNotNull())
        .groupBy("a_user_id")
        .agg(F.count("cust_id").alias("book_size"), F.sum("total_bal").alias("book_bal"))
    )
    small = books.where(F.col("book_size") < min_book)
    print("rms:", books.count(), "with book under", min_book, ":", small.count())
    unassigned = summ.where(F.col("a_user_id").isNull()).count()
    print("customers without rm:", unassigned)
    return books


def sample_for_business(spark, business_date, out_dir="output/samples", n=500):
    # the business asks for a csv sample after every model refresh
    summ = (
        spark.table(MART_CUSTOMER_SUMMARY)
        .where(F.col("business_date") == business_date)
        .orderBy(F.col("attrition_score").desc_nulls_last())
        .limit(n)
    )
    pdf = summ.toPandas()
    if not os.path.isdir(out_dir):
        os.makedirs(out_dir)
    path = os.path.join(out_dir, "customer_summary_top%s_%s.csv" % (n, business_date))
    pdf.to_csv(path, index=False)
    print("sample written to", path, "rows:", len(pdf))
    return path


def customer_movement(spark, business_date, prior_business_date):
    """New and lost customers between two summary partitions.

    Args:
        spark (SparkSession): Active session.
        business_date (str): Current partition.
        prior_business_date (str): Partition to compare with.

    Returns:
        tuple: (new_cnt, lost_cnt)
    """
    cur = spark.table(MART_CUSTOMER_SUMMARY).where(F.col("business_date") == business_date).select("cust_id")
    prv = spark.table(MART_CUSTOMER_SUMMARY).where(F.col("business_date") == prior_business_date).select("cust_id")

    new_cust = cur.join(prv, "cust_id", "left_anti")
    lost_cust = prv.join(cur, "cust_id", "left_anti")

    new_cnt = new_cust.count()
    lost_cnt = lost_cust.count()
    print("new customers:", new_cnt, "lost customers:", lost_cnt)

    # lost customers are usually closures; anything big is a dim problem
    if lost_cnt > 0:
        reasons = (
            lost_cust.join(spark.table(CORE_DB + ".core_customer_dim").select("cust_id", "is_active"), "cust_id", "left")
            .withColumn("reason", F.when(F.col("is_active").isNull(), "NOT_IN_DIM")
                        .when(F.col("is_active") == 0, "INACTIVE")
                        .otherwise("DORMANT_OR_EMP"))
            .groupBy("reason").count()
        )
        reasons.show(10, False)

    return new_cnt, lost_cnt


def score_coverage_by_segment(spark, business_date):
    # share of customers with a score, per segment (model only covers COMM/CONS)
    summ = spark.table(MART_CUSTOMER_SUMMARY).where(F.col("business_date") == business_date)
    cov = (
        summ.groupBy("segment_cd")
        .agg(F.count("*").alias("cust_cnt"),
             F.sum(F.when(F.col("attrition_score").isNotNull(), 1).otherwise(0)).alias("scored"))
        .withColumn("coverage", F.round(F.col("scored") / F.col("cust_cnt"), 4))
        .orderBy("segment_cd")
    )
    cov.show(20, False)
    return cov


def write_run_stats(timings, dates, out_dir="logs/build_customer_summary"):
    # small json next to the scheduler log so the ops dashboard can pick up stage timings
    import json
    if not os.path.isdir(out_dir):
        os.makedirs(out_dir)
    path = os.path.join(out_dir, "stats_%s.json" % dates["business_date"])
    payload = {
        "business_date": dates["business_date"],
        "period": dates["period"],
        "prior_business_date": dates["prior_business_date"],
        "timings": timings,
        "written_at": datetime.datetime.now().isoformat(),
    }
    with open(path, "w") as fh:
        json.dump(payload, fh, indent=2)
    print("run stats ->", path)
    return path


def product_count_histogram(spark, business_date):
    # product_cnt distribution; IQ caps the badge at 9+
    summ = spark.table(MART_CUSTOMER_SUMMARY).where(F.col("business_date") == business_date)
    hist = (
        summ.withColumn("pc", F.when(F.col("product_cnt") >= 9, F.lit("9+"))
                        .otherwise(F.col("product_cnt").cast(StringType())))
        .groupBy("pc").count()
        .orderBy("pc")
    )
    hist.show(12, False)
    return hist


def segment_score_quantiles(spark, business_date, probs=(0.1, 0.25, 0.5, 0.75, 0.9)):
    # approx quantiles per segment, compared month to month by the model owners
    summ = spark.table(MART_CUSTOMER_SUMMARY).where(
        (F.col("business_date") == business_date) & F.col("attrition_score").isNotNull())
    out = {}
    for seg in ["COMM", "CONS"]:
        q = summ.where(F.col("segment_cd") == seg).approxQuantile("attrition_score", list(probs), 0.01)
        out[seg] = dict(zip(probs, q))
        print(seg, ["%.3f" % v for v in q])
    return out


# ---------------------------------------------------------------------------------
# Legacy assemble step (pre 2025-03). Kept because the parallel run reconciled
# against it; the CTE version above gives the same numbers except for dormant rows.
# ---------------------------------------------------------------------------------
# def legacy_assemble(spark, bd):
#     base = spark.table("SYNTH_CORE.core_customer_dim").where("is_active = 1")
#     bal = spark.sql("select cust_id, sum(ledger_bal) total_bal from SYNTH_CORE.core_daily_balances "
#                     "where business_date = '" + bd + "' group by cust_id")
#     rev = spark.table("SYNTH_FEATURES.ftr_revenue_monthly").where("period = '" + bd[:4] + bd[5:7] + "'")
#     sc = spark.table("SYNTH_MART.mart_attrition_scores").where("run_date = '" + bd + "'")
#     out = base.join(bal, "cust_id", "left").join(rev, "cust_id", "left").join(sc, "cust_id", "left")
#     out = out.withColumn("product_cnt", F.lit(None))
#     out = out.withColumn("attrition_score", F.col("score"))
#     return out
#
# def legacy_rm(spark, period):
#     rm = spark.table("SYNTH_STAGE.stg_rm_portfolio").where("is_primary = 1 and snapshot_month = '" + period + "'")
#     return rm.dropDuplicates(["cust_id"])


def branch_concentration(spark, business_date, top_n=10):
    """Top branches by summary balance, joined through the customer dim.

    Args:
        spark (SparkSession): Active session.
        business_date (str): yyyy-mm-dd.
        top_n (int): Branches to print.

    Returns:
        DataFrame: branch_id, cust_cnt, total_bal.
    """
    summ = spark.table(MART_CUSTOMER_SUMMARY).where(F.col("business_date") == business_date)
    dim = spark.table(CORE_DB + ".core_customer_dim").select("cust_id", "branch_id")
    br = (
        summ.join(dim, "cust_id", "left")
        .groupBy("branch_id")
        .agg(F.count("cust_id").alias("cust_cnt"), F.sum("total_bal").alias("total_bal"))
        .orderBy(F.col("total_bal").desc())
    )
    br.show(top_n, False)
    return br


def dormant_report(spark, dates):
    """How many active customers the dormant rule removed from the summary.

    Args:
        spark (SparkSession): Active session.
        dates (dict): Output of resolve_dates.

    Returns:
        int: Active customers not in the summary.
    """
    active = spark.table(CORE_DB + ".core_customer_dim").where("is_active = 1").select("cust_id")
    summ = spark.table(MART_CUSTOMER_SUMMARY).where(F.col("business_date") == dates["business_date"]) \
        .select("cust_id")
    removed = active.join(summ, "cust_id", "left_anti").count()
    total = active.count()
    print("active customers left out (dormant / EMP): %s of %s" % (removed, total))
    return removed


def parse_args(argv=None):
    p = argparse.ArgumentParser(description="Build the IQ customer summary mart table")
    p.add_argument("--business-date", default=None, help="yyyy-mm-dd, defaults to the latest business date")
    p.add_argument("--skip-write", action="store_true", help="build and check only")
    p.add_argument("--explain", default=None, help="cust_id to print inputs for")
    return p.parse_args(argv)


@timed
def main(spark, business_date=None, skip_write=False, explain=None):
    spark.conf.set("spark.sql.shuffle.partitions", SHUFFLE_PARTITIONS)

    dates = resolve_dates(spark, business_date)

    # business_date = "2025-06-30"   # month end rerun
    builder = CustomerSummaryBuilder(spark, dates)
    timings = builder.run(skip_write=skip_write)

    if explain:
        explain_customer(spark, explain, dates["business_date"])

    if not skip_write:
        score_band_crosstab(spark, dates["business_date"])
        region_summary(spark, dates["business_date"])
        rm_coverage(spark, dates["business_date"])
        segment_score_quantiles(spark, dates["business_date"])
        score_coverage_by_segment(spark, dates["business_date"])
        product_count_histogram(spark, dates["business_date"])
        customer_movement(spark, dates["business_date"], dates["prior_business_date"])
        write_run_stats(timings, dates)
        dormant_report(spark, dates)
        # branch_concentration(spark, dates["business_date"])   # only on request, slow on month end
        if os.getenv("CS_SAMPLE", "0") == "1":
            sample_for_business(spark, dates["business_date"])
        # household_rollup(spark, dates["business_date"])
        # top_balance_movers(spark, dates["business_date"], dates["prior_business_date"])

    return timings


if __name__ == "__main__":
    args = parse_args()
    spark = generate_spark_instance(total_memory=300, total_vcpu=20, app_name="build_customer_summary")
    main(spark, args.business_date, args.skip_write, args.explain)
    spark.stop()
