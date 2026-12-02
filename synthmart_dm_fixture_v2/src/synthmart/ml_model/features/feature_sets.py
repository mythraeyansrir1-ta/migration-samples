from pyspark.sql import DataFrame as DF, SparkSession
import pyspark.sql.functions as F
from pyspark.sql.window import Window

from synthmart.ml_model.config import spark_model_config
from synthmart.data_engineering.utils import period_from_date, month_end_list


class attrition_feature_set:
    """One method per feature family. Each takes a run date (yyyy-mm-dd) and returns a DataFrame keyed on cust_id."""

    methods = [
        "credit",
        "deposit",
        "revenue",
        "customer_360",
        "txn_behavior",
        "digital",
        "channel_consumer",
        "channel_commercial",
        "holdings",
        "balance_range",
        "closed_accounts",
        "region",
        "channel_usage",
    ]

    def __init__(self, spark: SparkSession, data_mart_name=None):
        self.spark = spark
        self.data_mart_name = data_mart_name or spark_model_config.data_mart_name

    def _path(self, area, dt):
        period = period_from_date(dt)
        return "/tables/" + str(self.data_mart_name) + "/" + area + "/FD_" + area + "_" + str(dt) + "/" + str(period) + ".parquet"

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

    def channel_consumer(self, dt) -> DF:
        period = period_from_date(dt)
        return self.spark.sql(
            "SELECT cust_id, mobile_sessions, web_sessions, atm_txn_cnt, branch_txn_cnt, call_cnt "
            "FROM SYNTH_FEATURES.ftr_channel_consumer WHERE period = '" + period + "'"
        )

    def channel_commercial(self, dt) -> DF:
        period = period_from_date(dt)
        df = self.spark.table("SYNTH_FEATURES.ftr_channel_commercial").where(F.col("period") == period)
        return df.select("cust_id", "branch_visits", "online_sessions")

    def holdings(self, dt) -> DF:
        period = period_from_date(dt)
        # pivot product family into holding flags
        h = self.spark.sql(f"""
            SELECT cust_id, lower(product_family) AS fam, max(holding_flag) AS holding_flag
            FROM SYNTH_CORE.core_product_holdings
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

    # def bureau(self, dt) -> DF:
    #     # moved into credit() when CREDIT parquet got bureau_score
    #     return self.spark.table("SYNTH_RAW.raw_credit_bureau").where(...)

    def describe(self):
        # which method reads what (printed at the top of the run log)
        sources = {
            "credit": "parquet CREDIT",
            "deposit": "parquet DEPOSIT",
            "revenue": "parquet REVENUE",
            "customer_360": "parquet C360",
            "txn_behavior": "parquet TXN",
            "digital": "hive ftr_digital_engagement",
            "channel_consumer": "hive ftr_channel_consumer",
            "channel_commercial": "hive ftr_channel_commercial",
            "holdings": "hive core_product_holdings",
            "balance_range": "hive core_monthly_balances",
            "closed_accounts": "hive core_account_dim",
            "region": "hive core_customer_dim",
            "channel_usage": "hive core_channel_usage_monthly",
        }
        for m in self.methods:
            print("  %-20s <- %s" % (m, sources.get(m, "?")))
        return sources

    def channel_usage(self, dt) -> DF:
        period = period_from_date(dt)
        u = self.spark.table("SYNTH_CORE.core_channel_usage_monthly").where(F.col("period") == period)
        w = Window.partitionBy("cust_id").orderBy(F.col("session_cnt").desc())
        top = u.withColumn("rn", F.row_number().over(w)).where("rn = 1").select("cust_id", F.col("channel_cd").alias("top_channel_cd"))
        tot = u.groupBy("cust_id").agg(F.sum("session_cnt").alias("total_sessions"), F.sum("txn_cnt").alias("channel_txn_cnt"))
        return tot.join(top, "cust_id", "left")
