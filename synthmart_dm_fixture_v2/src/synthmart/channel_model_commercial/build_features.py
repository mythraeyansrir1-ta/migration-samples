import os, sys, time
import datetime

from pyspark.sql import DataFrame as DF, SparkSession
import pyspark.sql.functions as F

from sparkprofile.create_spark_instance import generate_spark_instance
from lakeio.io import write_hive_table_from_schema, invalidate_impala
from lakeio.vault import get_secret
from lakeio.get_config import get_config
from synthmart.channel_model_commercial.config import cfg, CrmSource, USE_CRM, DEBUG, ENVIRONMENT
from synthmart.channel_model_commercial.constants import *
from synthmart.channel_model_commercial.utils import SqlHelper, checking_dataframe_values, in_list, parquet_path
from synthmart.channel_model_commercial.segment_rules import DEFAULT_RULES


# commercial channel features, one row per commercial customer per period
# inputs: core channel usage, the customer 360 feature table, RM portfolio, enriched txns (wires / ach)

OUT_COLS = ["cust_id", "branch_visits", "online_sessions", "rm_contacts", "wire_cnt", "ach_cnt", "pref_channel", "period"]


def prev_period(period):
    y, m = int(period[:4]), int(period[4:])
    return "%04d%02d" % ((y - 1, 12) if m == 1 else (y, m - 1))


class CommercialFeatureBuilder(object):

    def __init__(self, spark, run_date, period):

        self.spark = spark

        self.run_date = run_date

        self.period = period

        self.sql = SqlHelper(spark, verbose=DEBUG)


    def commercial_customers(self):

        # commercial book = COMM segment in the 360 for this period
        q = f"""
            SELECT cust_id, segment_cd, region_cd, total_bal, total_rev_12m, product_cnt,
                   tenure_months, digital_flag
            FROM SYNTH_FEATURES.ftr_customer_360
            WHERE period = '{self.period}'
              AND segment_cd = '{COMM_SEGMENT}'
        """

        df = self.sql.run(q, "commercial_customers")

        self.sql.view(df, "v_comm_cust")

        return df


    def channel_usage(self):

        online = in_list(ONLINE_CODES)

        branch = in_list(BRANCH_CODES)

        q = f"""
            SELECT u.cust_id,
                   CAST(sum(CASE WHEN u.channel_cd IN {branch} THEN u.session_cnt + u.txn_cnt ELSE 0 END) AS INT) AS branch_visits,
                   CAST(sum(CASE WHEN u.channel_cd IN {online} THEN u.session_cnt ELSE 0 END) AS INT) AS online_sessions,
                   count(DISTINCT u.channel_cd) AS channel_cnt,
                   max(u.last_event_ts) AS last_event_ts
            FROM SYNTH_CORE.core_channel_usage_monthly u
            JOIN v_comm_cust c ON u.cust_id = c.cust_id
            WHERE u.period = '{self.period}'
            GROUP BY u.cust_id
        """

        df = self.sql.run(q, "channel_usage")

        self.sql.view(df, "v_comm_usage")

        return df


    def payments(self):

        wires = in_list(WIRE_TYPES)

        ach = in_list(ACH_TYPES)

        q = (
            "SELECT /*+ BROADCAST(c) */ t.cust_id, "
            "sum(CASE WHEN t.txn_type_cd IN " + wires + " THEN 1 ELSE 0 END) AS wire_cnt, "
            "sum(CASE WHEN t.txn_type_cd IN " + ach + " THEN 1 ELSE 0 END) AS ach_cnt, "
            "sum(CASE WHEN t.txn_type_cd IN " + wires + " THEN abs(t.txn_amt) ELSE 0 END) AS wire_amt "
            "FROM SYNTH_STAGE.stg_txn_enriched t "
            "JOIN v_comm_cust c ON t.cust_id = c.cust_id "
            "WHERE t.txn_month = '" + self.period + "' "
            "AND t.channel_cd <> 'UNK' "
            "GROUP BY t.cust_id"
        )

        df = self.sql.run(q, "payments")

        self.sql.view(df, "v_comm_pay")

        return df


    def rm_portfolio(self):

        roles = in_list(RM_ROLES)

        q = f"""
            SELECT p.cust_id,
                   max(p.is_primary) AS has_primary_rm,
                   count(DISTINCT p.a_user_id) AS rm_cnt,
                   max(CASE WHEN p.is_primary = 1 THEN p.a_user_id END) AS primary_rm
            FROM SYNTH_STAGE.stg_rm_portfolio p
            WHERE p.snapshot_month = '{self.period}'
              AND p.rm_role_cd IN {roles}
            GROUP BY p.cust_id
        """

        df = self.sql.run(q, "rm_portfolio")

        self.sql.view(df, "v_comm_rm")

        return df


    def rm_contacts_from_crm(self):

        # CRM contact log, only when COMM_USE_CRM=1 and not a dry run; otherwise a proxy from RM usage
        if USE_CRM and os.getenv("DRY_RUN", "1") == "0":
            env_cfg = get_config(ENVIRONMENT)
            pwd = get_secret(CrmSource.user, env_cfg["vault_folder"], ENVIRONMENT) or CrmSource.password_fallback
            query = (
                "(SELECT CustomerId AS cust_id, count(*) AS rm_contacts FROM " + CrmSource.table +
                " WHERE ContactMonth = '" + self.period + "' GROUP BY CustomerId) q"
            )
            crm = (
                self.spark.read.format("jdbc")
                .option("url", CrmSource.url())
                .option("driver", CrmSource.driver)
                .option("dbtable", query)
                .option("user", CrmSource.user)
                .option("password", pwd)
                .option("fetchsize", CrmSource.fetchsize)
                .load()
            )
            self.sql.view(crm, "v_comm_crm")
            return crm

        print("CRM read disabled, using RM channel sessions as rm_contacts")

        q = f"""
            SELECT cust_id, CAST(sum(session_cnt) AS INT) AS rm_contacts
            FROM SYNTH_CORE.core_channel_usage_monthly
            WHERE period = '{self.period}'
              AND channel_cd IN ('{CH_RM}', '{CH_CALL}')
            GROUP BY cust_id
        """

        crm = self.sql.run(q, "rm_contacts_proxy")

        self.sql.view(crm, "v_comm_crm")

        return crm


    def assemble(self):

        q = f"""
            WITH base AS (
                SELECT c.cust_id,
                       coalesce(u.branch_visits, 0) AS branch_visits,
                       coalesce(u.online_sessions, 0) AS online_sessions,
                       coalesce(r.rm_contacts, 0) AS rm_contacts,
                       coalesce(p.wire_cnt, 0) AS wire_cnt,
                       coalesce(p.ach_cnt, 0) AS ach_cnt,
                       coalesce(u.channel_cnt, 0) AS channel_cnt,
                       coalesce(m.has_primary_rm, 0) AS has_primary_rm,
                       coalesce(m.rm_cnt, 0) AS rm_cnt,
                       c.total_bal
                FROM v_comm_cust c
                LEFT JOIN v_comm_usage u ON c.cust_id = u.cust_id
                LEFT JOIN v_comm_pay p ON c.cust_id = p.cust_id
                LEFT JOIN v_comm_crm r ON c.cust_id = r.cust_id
                LEFT JOIN v_comm_rm m ON c.cust_id = m.cust_id
            ),
            observed AS (
                SELECT b.*,
                       greatest(branch_visits, online_sessions, rm_contacts, wire_cnt + ach_cnt) AS top_val
                FROM base b
            )
            SELECT cust_id, branch_visits, online_sessions, rm_contacts, wire_cnt, ach_cnt,
                   channel_cnt, has_primary_rm, rm_cnt, total_bal,
                   CASE WHEN top_val = 0 THEN 'UNK'
                        WHEN wire_cnt + ach_cnt = top_val THEN '{PREF_PAYMENTS}'
                        WHEN rm_contacts = top_val THEN '{PREF_RM}'
                        WHEN online_sessions = top_val THEN '{PREF_ONLINE}'
                        ELSE '{PREF_BRANCH}' END AS pref_channel,
                   {DEFAULT_RULES.to_sql_case()} AS rule_channel,
                   '{self.period}' AS period
            FROM observed
        """

        return self.sql.run(q, "assemble")


    def build(self):

        self.commercial_customers()

        self.channel_usage()

        self.payments()

        self.rm_portfolio()

        self.rm_contacts_from_crm()

        final = self.assemble()

        return final


def model_frame(spark: SparkSession, period: str) -> DF:
    """Feature table joined back to the 360 and RM portfolio: the wide frame train/score use.

    Args:
        spark (SparkSession): Active session.
        period (str): yyyymm.

    Returns:
        DataFrame: cust_id, primary_rm, every column in cfg.feature_cols, pref_channel.
    """
    df = spark.sql(f"""
        SELECT f.cust_id, f.branch_visits, f.online_sessions, f.rm_contacts, f.wire_cnt, f.ach_cnt, f.pref_channel,
               c.total_bal, c.total_rev_12m, c.product_cnt, c.tenure_months, c.digital_flag,
               coalesce(r.has_primary_rm, 0) AS has_primary_rm,
               coalesce(r.rm_cnt, 0) AS rm_cnt,
               r.primary_rm,
               coalesce(u.channel_cnt, 0) AS channel_cnt
        FROM SYNTH_FEATURES.ftr_channel_commercial f
        JOIN SYNTH_FEATURES.ftr_customer_360 c ON f.cust_id = c.cust_id AND c.period = f.period
        LEFT JOIN (
            SELECT cust_id, max(is_primary) AS has_primary_rm, count(DISTINCT a_user_id) AS rm_cnt,
                   max(CASE WHEN is_primary = 1 THEN a_user_id END) AS primary_rm
            FROM SYNTH_STAGE.stg_rm_portfolio WHERE snapshot_month = '{period}' GROUP BY cust_id
        ) r ON f.cust_id = r.cust_id
        LEFT JOIN (
            SELECT cust_id, count(DISTINCT channel_cd) AS channel_cnt
            FROM SYNTH_CORE.core_channel_usage_monthly WHERE period = '{period}' GROUP BY cust_id
        ) u ON f.cust_id = u.cust_id
        WHERE f.period = '{period}'
    """)
    act = (F.col("branch_visits") + F.col("online_sessions") + F.col("rm_contacts") + F.col("wire_cnt")
           + F.col("ach_cnt"))
    df = (
        df.withColumn("_act", act)
        .withColumn("online_share", F.when(F.col("_act") > 0, F.col("online_sessions") / F.col("_act")).otherwise(0.0))
        .withColumn("branch_share", F.when(F.col("_act") > 0, F.col("branch_visits") / F.col("_act")).otherwise(0.0))
        .withColumn("payments_share",
                    F.when(F.col("_act") > 0, (F.col("wire_cnt") + F.col("ach_cnt")) / F.col("_act")).otherwise(0.0))
        .drop("_act")
    )
    return df


class FeatureShift(object):
    """Compares this period's commercial features with the previous period in the hive table."""

    def __init__(self, spark, period):

        self.spark = spark

        self.period = period

        self.prev = prev_period(period)


    def previous(self):

        return self.spark.sql(f"""
            SELECT cust_id, branch_visits AS prev_branch, online_sessions AS prev_online,
                   rm_contacts AS prev_rm, wire_cnt + ach_cnt AS prev_pay, pref_channel AS prev_pref
            FROM {cfg.feature_table}
            WHERE period = '{self.prev}'
        """)


    def switch_matrix(self, final):

        prev = self.previous()

        m = final.join(prev, "cust_id", "left").fillna("NEW", subset=["prev_pref"])

        return m.groupBy("prev_pref").pivot("pref_channel").count().orderBy("prev_pref")


    def mean_shift(self, final):

        prev = self.previous()

        cur = final.agg(F.avg("branch_visits").alias("b"), F.avg("online_sessions").alias("o"),
                        F.avg("rm_contacts").alias("r"), F.avg(F.col("wire_cnt") + F.col("ach_cnt")).alias("p")).first()

        old = prev.agg(F.avg("prev_branch").alias("b"), F.avg("prev_online").alias("o"),
                       F.avg("prev_rm").alias("r"), F.avg("prev_pay").alias("p")).first()

        res = {}

        for k, nm in (("b", "branch"), ("o", "online"), ("r", "rm"), ("p", "payments")):
            a, b = cur[k], old[k]
            res[nm] = None if not b else round((a - b) / b, 4)

        print("mean shift vs", self.prev, res)

        return res


def rule_agreement(final: DF) -> float:
    # how often the ops rules agree with the observed dominant channel
    n = final.where(F.col("pref_channel") != "UNK").count()
    agree = final.where((F.col("pref_channel") != "UNK") & (F.col("pref_channel") == F.col("rule_channel"))).count()
    rate = agree / float(n) if n else 0.0
    print("rules agree with observed channel: %.3f (%s customers)" % (rate, n))
    return rate


def activity_profile(final: DF) -> None:
    # distribution of total activity, shows how many customers the rules decide for
    act = (F.col("branch_visits") + F.col("online_sessions") + F.col("rm_contacts") + F.col("wire_cnt")
           + F.col("ach_cnt"))
    bucket = (
        F.when(act == 0, "0")
        .when(act < MIN_ACTIVITY, "1_" + str(MIN_ACTIVITY - 1))
        .when(act < 20, str(MIN_ACTIVITY) + "_19")
        .when(act < 100, "20_99")
        .otherwise("100_PLUS")
    )
    final.groupBy(bucket.alias("activity")).count().orderBy("activity").show()


def write(spark: SparkSession, final: DF, run_date: str, period: str) -> str:
    out = final.select(*OUT_COLS)
    write_hive_table_from_schema(spark, out, cfg.feature_table, mode="overwrite")
    path = parquet_path(run_date, period)
    # small table, one overwrite of the whole folder is fine (no partitionBy here, period is in the path)
    out.write.mode("overwrite").parquet(path)
    invalidate_impala(cfg.feature_table)
    print("wrote", path)
    return path


# old periods, before ftr_customer_360 had the COMM segment fix
# for p in ["202410", "202411", "202412"]:
#     main(spark, period=p)


def main(spark: SparkSession, run_date: str = None, period: str = None):
    run_date = run_date or cfg.run_date
    period = period or cfg.period
    t0 = time.time()

    builder = CommercialFeatureBuilder(spark, run_date, period)
    final = builder.build()
    final = final.persist()
    print(final.count())

    checking_dataframe_values(final, cfg.feature_table)
    rule_agreement(final)
    activity_profile(final)
    final.groupBy("pref_channel").count().orderBy(F.desc("count")).show()

    if DEBUG:
        builder.sql.run("SELECT count(*) AS n, sum(wire_cnt) AS wires FROM v_comm_pay", "debug_pay").show()
        shift = FeatureShift(spark, period)
        shift.mean_shift(final)
        shift.switch_matrix(final).show(10, False)

    path = write(spark, final, run_date, period)
    builder.sql.dump_log("build_features_sql_" + period + ".json")
    final.unpersist()
    print("commercial features done in %.1fs" % (time.time() - t0))
    return path


if __name__ == "__main__":
    spark = generate_spark_instance(total_memory=80, total_vcpu=4, app_name="channel_comm_features")
    main(spark, *sys.argv[1:3])
    spark.stop()
