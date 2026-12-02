import os, sys, time
import datetime
import logging
from functools import reduce

from pyspark.sql import SparkSession
from pyspark.sql import DataFrame
import pyspark.sql.functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import *

from lakeio.config import get_config
from synthmart.retention_model.preprocess import preprocess, TRANS_CHANNELS
from synthmart.retention_model.spark_model_config import spark_model_config
from synthmart.retention_model.utils import recent_date, max_date, monthsix, monthsix_four, decrypt, \
    to_lowercase_cols

logging.basicConfig(level=logging.INFO)


class features:
    """Feature builders for the retention model.

    bsb_customers(var) is the base population (DF1); every other builder starts from it (or from the account level
    cust_account_no(var)) and returns one row per cust_key. scoring_dataset inner joins the sibling frames on
    cust_key.

    Join graph (both big facts hang off the same population, through different keys):

        customer --+-- customer_account -- account -- product_hier          (bsb_customers / cust_account)
                   |                          |
                   |                          +-- account_fact_profit       (customer_revenue, on ar_id)
                   |
                   +-- ref_retail_cust_h == ref_acct_bridge_h -- ref_acct_h  (cust_account_no, alpha/accum/tiebrkr)
                                                                  |
                                                                  +-- deposit_txn  (customer_dpst_trans, on the
                                                                                    decrypted unq_id_in_src_sys)
        Kudu customer_monthly_snapshot (customer_snapshotattribute, on orig_cust_key / orig_cust_seq)
    """

    def __init__(self, spark=None):

        if spark is None:
            spark = SparkSession.builder.getOrCreate()
        self.spark = spark

        self.preprocess = preprocess(spark)
        self.instance = spark_model_config()
        self.data_mart_name = self.instance.data_mart_name

        # per-instance cache: population frames are reused by every builder for the same date
        self._cache = {}

        self.config = get_config("synthmart.retention_model", "config.yml")
        self.use_oracle_population = self.config.get("use_oracle_population", False)

        self.logger = logging.getLogger(__name__)

    # ==========================================================================================================
    # POPULATION
    # ==========================================================================================================
    def cust_account(self, var):
        """Business banking customers with at least one open SMB account at var.

        Args:
            var (str): run date yyyy-mm-dd

        Returns:
            DataFrame: cust_key, cust_seq, tax_id, web_banking_nbr, cust_id, cust_name (one row per cust_key)
        """
        key = "cust_account_" + str(var)
        if key in self._cache:
            return self._cache[key]

        if self.use_oracle_population:
            # only the customer master is mirrored in Oracle; the bridge / account / product stay on Hive
            df1 = to_lowercase_cols(self.preprocess.customer_oracle(var))
        else:
            df1 = self.preprocess.customer(var)
        df2 = self.preprocess.customer_account()
        df3 = self.preprocess.account()
        df4 = self.preprocess.product()

        df = df1.join(df2, df1.cust_key == df2.cust_key, "inner") \
            .join(df3, df2.ar_id == df3.ar_id, "inner") \
            .join(F.broadcast(df4), df3.product_cd == df4.product_cd, "inner") \
            .filter((df3.business_segment_cd == "SMB_SEG")
                    & ((df1.close_dt > var) | (F.trim(df1.close_dt).isNull()))
                    & ((df3.close_dt > var) | (F.trim(df3.close_dt).isNull()))) \
            .select(df1.cust_key.alias("cust_key"),
                    df1.cust_seq,
                    df1.create_business_dt,
                    df1.tax_id,
                    df1.web_banking_nbr,
                    df1.cust_id,
                    df1.cust_name)

        # old version: broadcast on all three tables (blew the driver once customer_account passed 2GB)
        # df = df1.join(F.broadcast(df2), df1.cust_key == df2.cust_key, "inner") \
        #     .join(F.broadcast(df3), df2.ar_id == df3.ar_id, "inner") \
        #     .join(F.broadcast(df4), df3.product_cd == df4.product_cd, "inner") \
        #     .filter(df3.business_segment_cd == "SMB_SEG") \
        #     .select(df1.cust_key, df1.cust_seq, df1.create_business_dt, df1.tax_id, df1.web_banking_nbr,
        #             df1.cust_id, df1.cust_name)
        # df = df.distinct()

        # one row per customer: latest create_business_dt wins
        w = Window.partitionBy("cust_key").orderBy(F.col("create_business_dt").desc())
        df = df.withColumn("rn", F.row_number().over(w)) \
            .filter(F.col("rn") == 1) \
            .select("cust_key", "cust_seq", "tax_id", "web_banking_nbr", "cust_id", "cust_name") \
            .cache()

        self._cache[key] = df
        return df

    def bsb_customers(self, var):
        """Base population (DF1) for every builder."""
        key = "bsb_customers_" + str(var)
        if key in self._cache:
            return self._cache[key]

        df = self.cust_account(var).groupBy("cust_key", "cust_seq", "tax_id", "web_banking_nbr", "cust_id",
                                            "cust_name").count()
        df = df.select([c for c in df.columns if "cnt" not in c]).cache()

        self._cache[key] = df
        return df

    def population_accounts(self, var):
        """Population customers with their core account ids (ar_id) - the key into account_fact_profit."""
        key = "population_accounts_" + str(var)
        if key in self._cache:
            return self._cache[key]

        df1 = self.bsb_customers(var)
        df2 = self.preprocess.customer_account()
        df3 = self.preprocess.account()

        df = df1.join(df2, (df1.cust_key == df2.cust_key) & (df1.cust_seq == df2.cust_seq), "inner") \
            .join(df3, df2.ar_id == df3.ar_id, "inner") \
            .select(df1.cust_key, df3.ar_id, df3.open_dt, df3.close_dt) \
            .cache()

        self._cache[key] = df
        return df

    def feature_summary(self, df, name):
        """Debug helper used from the notebook: row count, distinct keys and column count of a builder output."""
        t0 = time.time()
        rows = df.count()
        keys = df.select("cust_key").distinct().count()
        print(name + ": rows=" + str(rows) + " keys=" + str(keys) + " cols=" + str(len(df.columns))
              + " (" + str(round(time.time() - t0, 1)) + "s)")
        if rows != keys:
            print("WARNING " + name + " has more than one row per cust_key")
        return rows, keys

    def cust_account_no(self, var):
        """Account level population: cust_key, decrypted account id, product code (mainframe reference files).

        Three snapshot tables are joined on a composite key (alpha / accum / tiebrkr) to get from the customer
        number to the account; the account id is encrypted on the reference file and decrypted with the Hive UDF.

        Args:
            var (str): run date yyyy-mm-dd

        Returns:
            DataFrame: cust_key, ar_unq_id_in_src_sys (plain), ra_prodcode
        """
        key = "cust_account_no_" + str(var)
        if key in self._cache:
            return self._cache[key]

        tables = ["synth_raw_ref.ref_retail_cust_h", "synth_raw_ref.ref_acct_bridge_h", "synth_raw_ref.ref_acct_h"]
        d = []
        for t in tables:
            d.append(recent_date(t, var, "<"))
        print(d)

        df2 = self.preprocess.customer_retail_ref(d[0])
        df3 = self.preprocess.acct_bridge_ref(d[1])
        df4 = self.preprocess.acct_ref(d[2], var)

        df1 = self.bsb_customers(var).withColumn("cust_key_int", F.col("cust_key").cast("long"))

        df5 = df1.join(df2, df1.cust_key_int == df2.cust_number, "left") \
            .join(df3, (df2.alpha == df3.rb_alpha) & (df2.accum == df3.rb_accum) & (df2.tiebrkr == df3.rb_tiebrkr),
                  "left") \
            .join(df4, df3.rb_acct == df4.ra_acct, "left") \
            .select(df1.cust_key, df4.ar_unq_id_in_src_sys, df4.ra_prodcode)

        # decrypt only the distinct account ids: the decrypt UDF is slow and these ids drive the scan of
        # synth_feat.deposit_txn (~48 billion rows), so they must be plain text before the join
        distinct_ids = df5.select("ar_unq_id_in_src_sys").distinct()
        distinct_ids = distinct_ids.withColumn("_encrypted_id", F.col("ar_unq_id_in_src_sys"))
        decrypted = decrypt(distinct_ids, ["ar_unq_id_in_src_sys"]).cache()

        result = df5.join(decrypted, df5.ar_unq_id_in_src_sys == decrypted._encrypted_id, "left") \
            .select(df5.cust_key, decrypted.ar_unq_id_in_src_sys, df5.ra_prodcode) \
            .cache()

        # old version: decrypt every row (14x slower)
        # df5 = decrypt(df5, ["ar_unq_id_in_src_sys"]).cache()

        self._cache[key] = result
        return result

    # old version: max_date instead of recent_date (picked up files loaded after the run date) and every row
    # decrypted; kept for the reconciliation notebook
    # def cust_account_no(self, var):
    #     d0 = max_date("synth_raw_ref.ref_retail_cust_h")
    #     d1 = max_date("synth_raw_ref.ref_acct_bridge_h")
    #     d2 = max_date("synth_raw_ref.ref_acct_h")
    #     df2 = self.preprocess.customer_retail_ref(d0)
    #     df3 = self.preprocess.acct_bridge_ref(d1)
    #     df4 = self.preprocess.acct_ref(d2, var)
    #     df1 = self.bsb_customers(var).withColumn("cust_key_int", F.col("cust_key").cast("long"))
    #     df5 = df1.join(df2, df1.cust_key_int == df2.cust_number, "left") \
    #         .join(df3, (df2.alpha == df3.rb_alpha) & (df2.accum == df3.rb_accum) & (df2.tiebrkr == df3.rb_tiebrkr), "left") \
    #         .join(df4, df3.rb_acct == df4.ra_acct, "left") \
    #         .select(df1.cust_key, df4.ar_unq_id_in_src_sys, df4.ra_prodcode)
    #     return decrypt(df5, ["ar_unq_id_in_src_sys"]).cache()

    # ==========================================================================================================
    # BUILDER 1: deposit transactions (synth_feat.deposit_txn)
    # ==========================================================================================================
    def customer_dpst_trans(self, var):
        """Six months of deposit transaction sums per customer (12 measures x 6 months = 72 columns).

        Args:
            var (str): run date yyyy-mm-dd

        Returns:
            DataFrame: cust_key, ods_tramt0 .. atm_debit5 (0 = oldest month, 5 = most recent)
        """
        tw_mon = list(monthsix(var, "none").keys())
        start_time = time.time()

        df1 = self.cust_account_no(var).cache()

        df_all = self.preprocess.deposit_trans_full_range(tw_mon, df1).cache()
        self.logger.info("deposit_trans_full_range submitted %s", time.time() - start_time)

        # several accounts per customer: account level sums -> customer level, pivoted on the month bucket
        df2 = df1.join(df_all, df1.ar_unq_id_in_src_sys == df_all.unq_id_in_src_sys, "left")

        trans_cols = [c for c in df_all.columns if c not in ("unq_id_in_src_sys", "_period")]
        self.logger.info("trans_cols: %s", len(trans_cols))

        df3 = df2.groupBy("cust_key").agg(
            *[F.sum(F.when(F.col("_period") == i, F.col(c))).alias(f"{c}{i}") for i in range(6) for c in trans_cols]
        ).cache()

        self.logger.info("customer_dpst_trans done %s %s", time.time() - start_time, var)

        df1.unpersist()
        df_all.unpersist()

        return df3

    # old version: one scan of deposit_txn per month (6 scans, ~14 hours), pivot on the month label
    # def customer_dpst_trans(self, var):
    #     tw_mon = list(monthsix(var, "none").keys())
    #     df1 = self.cust_account_no(var).cache()
    #     frames = []
    #     for i, (s, e) in enumerate([(0, 1), (2, 3), (4, 5), (6, 7), (8, 9), (10, 11)]):
    #         df = self.preprocess.deposit_trans(tw_mon[s], tw_mon[e], df1)
    #         df = df.select("unq_id_in_src_sys", *[F.col(c).alias(c + str(i)) for c in df.columns
    #                                                if c != "unq_id_in_src_sys"])
    #         frames.append(df)
    #     df_all = reduce(lambda a, b: a.join(b, "unq_id_in_src_sys", "outer"), frames)
    #     df2 = df1.join(df_all, df1.ar_unq_id_in_src_sys == df_all.unq_id_in_src_sys, "left")
    #     return df2.groupBy("cust_key").sum()

    # ==========================================================================================================
    # BUILDER 2: revenue (synth_core.account_fact_profit)
    # ==========================================================================================================
    def customer_revenue(self, var, purpose="scoring"):
        """Month-end revenue rev_1..rev_6, net interest income nii_1..nii_6 and fees fee_1..fee_6.

        NOTE: arr_bck is sorted ascending and only indexes 0..3 are summed, so avg_bck is the average of the
        FOUR LOWEST of the six backward months (kept from training, not a model input).

        Args:
            var (str): run date yyyy-mm-dd
            purpose (str): "scoring" (6 back months); "training" also needs rev_7..rev_10 (training repo only)

        Returns:
            DataFrame: cust_key, window_date, rev_1..6, nii_1..6, fee_1..6, arr_bck, avg_bck
        """
        months_back = monthsix_four(var, "rev_")
        if purpose == "training":
            dates = list(months_back.keys())
        else:
            dates = list(months_back.keys())[:6]
        print("Cus_revenue")

        df1 = self.population_accounts(var)
        df4 = self.preprocess.account_profit_revenue(dates, ar_ids=df1)

        df = df1.join(df4, df1.ar_id == df4.ar_id, "left") \
            .select(df1.cust_key,
                    F.lit(var).alias("window_date"),
                    df4.business_date.alias("business_dt"),
                    df4.revenue_amount,
                    df4.net_interest_income_amount,
                    df4.fee_amount)

        aggs = []
        for dt in dates:
            idx = months_back[dt].split("_")[1]
            aggs.append(F.sum(F.when(F.col("business_dt") == dt, F.col("revenue_amount"))).alias("rev_" + idx))
            aggs.append(F.sum(F.when(F.col("business_dt") == dt, F.col("net_interest_income_amount")))
                        .alias("nii_" + idx))
            aggs.append(F.sum(F.when(F.col("business_dt") == dt, F.col("fee_amount"))).alias("fee_" + idx))

        df = df.groupBy("cust_key", "window_date").agg(*aggs).na.fill(0)
        # put the columns in rev / nii / fee blocks (the scoring select relies on names, the yml on order)
        ordered = ["cust_key", "window_date"] + [p + str(i) for p in ("rev_", "nii_", "fee_")
                                                 for i in range(1, len(dates) + 1)]
        df = df.select(ordered)
        print("Cus_revenue1")

        df = df.withColumn("arr_bck", F.array_sort(F.array(*[F.col("rev_" + str(i)) for i in range(1, 7)])))
        df = df.withColumn("avg_bck", (F.col("arr_bck")[0] + F.col("arr_bck")[1] + F.col("arr_bck")[2]
                                       + F.col("arr_bck")[3]) / 4)
        df = df.drop("null")
        print("Cus_revenue2")

        return df.na.fill(0).cache()

    # first revenue version: pivot on business_dt (pivot over 31 bn rows needed a distinct pass first, +2 hours)
    # def customer_revenue(self, var, purpose="scoring"):
    #     months_back = monthsix_four(var, "rev_")
    #     dates = list(months_back.keys())[:6]
    #     df1 = self.bsb_customers(var)
    #     df2 = self.preprocess.customer_account()
    #     df4 = self.preprocess.account_profit_revenue(dates)
    #     df = df1.join(df2, ["cust_key", "cust_seq"], "left").join(df4, "ar_id", "left")
    #     df = df.groupBy("cust_key").pivot("business_date").sum("revenue_amount")
    #     for dt in dates:
    #         df = df.withColumnRenamed(dt, months_back[dt])
    #     return df.na.fill(0)

    # ==========================================================================================================
    # BUILDER 3: sibling mix (deposit_txn x account_fact_profit, joined on cust_key)
    # ==========================================================================================================
    def customer_txn_revenue_mix(self, var, txn=None, rev=None):
        """Revenue per transaction dollar and debit / credit ratios, month by month.

        Joins the two sibling builder outputs (customer_dpst_trans and customer_revenue). Pass the frames that
        were already built (scoring_dataset does) - otherwise both big scans run again.

        Months line up as: txn month 0 (oldest) .. 5 (most recent)  <->  rev_1 (oldest) .. rev_6 (most recent).

        Args:
            var (str): run date yyyy-mm-dd
            txn (DataFrame): output of customer_dpst_trans
            rev (DataFrame): output of customer_revenue

        Returns:
            DataFrame: cust_key, rev_per_tramt_1..6, debit_credit_ratio0..5
        """
        if txn is None:
            txn = self.customer_dpst_trans(var)
        if rev is None:
            rev = self.customer_revenue(var, purpose="scoring")

        df = txn.join(rev, txn.cust_key == rev.cust_key, "full_outer") \
            .select(F.coalesce(txn.cust_key, rev.cust_key).alias("cust_key"),
                    *[txn[c] for c in txn.columns if c != "cust_key"],
                    *[rev[c] for c in rev.columns if c.startswith("rev_")])

        out = [F.col("cust_key")]
        for i in range(6):
            tramt = F.col("ods_tramt" + str(i))
            out.append(F.when(F.abs(tramt) > 0, F.col("rev_" + str(i + 1)) / F.abs(tramt))
                       .otherwise(F.lit(None).cast(DoubleType()))
                       .alias("rev_per_tramt_" + str(i + 1)))

            debit = reduce(lambda a, b: a + b, [F.coalesce(F.col(ch + "_debit" + str(i)), F.lit(0))
                                                 for ch in TRANS_CHANNELS] + [F.coalesce(F.col("card_pin_debit" + str(i)), F.lit(0))])
            credit = reduce(lambda a, b: a + b, [F.coalesce(F.col(ch + "_credit" + str(i)), F.lit(0))
                                                  for ch in TRANS_CHANNELS] + [F.coalesce(F.col("card_credit" + str(i)), F.lit(0))])
            out.append(F.when(credit != 0, debit / credit).otherwise(F.lit(None).cast(DoubleType()))
                       .alias("debit_credit_ratio" + str(i)))

        df = df.select(*out)

        # clip the ratios: a handful of sweep accounts move billions with no revenue and blow up the RF splits
        for c in df.columns:
            if c.startswith("rev_per_tramt_") or c.startswith("debit_credit_ratio"):
                df = df.withColumn(c, F.when(F.col(c) > 1000, 1000.0).otherwise(F.col(c)))

        return df

    # ==========================================================================================================
    # BUILDER 4: monthly snapshot attributes (Kudu)
    # ==========================================================================================================
    def customer_snapshotattribute(self, var):
        """12 product / channel flags plus segments from the monthly snapshot (Kudu)."""

        df1 = self.bsb_customers(var)
        df2 = self.preprocess.customer_snapshot(var)

        df3 = df1.join(df2, (df1.cust_key == df2.orig_cust_key) & (df1.cust_seq == df2.orig_cust_seq), "left")

        df3 = df3.select([df2[c] for c in df2.columns if "cust_key" not in c and "seq" not in c and c != "cust_type"]
                         + [df1.cust_key, df2.cust_type]).cache()

        return df3

    # old version against the Hive copy of the snapshot (stopped refreshing when the table moved to Kudu)
    # def customer_snapshotattribute(self, var):
    #     tw_mon = list(monthsix(var, "none").keys())
    #     df1 = self.bsb_customers(var)
    #     df2 = self.spark.sql(f"""
    #         select * from synth_core.customer_monthly_snapshot_hist
    #         where business_dt = '{tw_mon[9]} 00:00:00.0'
    #     """)
    #     df3 = df1.join(df2, (df1.cust_key == df2.orig_cust_key) & (df1.cust_seq == df2.orig_cust_seq), "left")
    #     return df3.drop("orig_cust_key", "orig_cust_seq", "cust_seq", "tax_id", "web_banking_nbr", "cust_id", "cust_name")

    # ==========================================================================================================
    # BUILDER 5: customer attributes (tenure, product counts)
    # ==========================================================================================================
    def customer_attribute(self, var):
        """Relationship age, products held at each month boundary and years since the last account was opened.

        Args:
            var (str): run date yyyy-mm-dd

        Returns:
            DataFrame: cust_key, relationship_age, no_of_products_1..6, last_acct_open_dt (not cached)
        """
        tw_mon = list(monthsix(var, "none").keys())

        df1 = self.bsb_customers(var)
        df2 = self.preprocess.customer(var)
        df3 = self.preprocess.customer_account()
        df4 = self.preprocess.account()

        df5 = df1.join(df2, (df1.cust_key == df2.cust_key) & (df1.cust_seq == df2.cust_seq), "left") \
            .join(df3, (df2.cust_key == df3.cust_key) & (df2.cust_seq == df3.cust_seq), "left") \
            .join(df4, df3.ar_id == df4.ar_id, "left") \
            .select(df1.cust_key,
                    df2.first_acct_open_dt,
                    df4.close_dt.alias("acc_close_dt"),
                    df4.open_dt.alias("acc_open_dt"))

        df5 = df5.groupBy("cust_key",
                          "acc_close_dt",
                          "acc_open_dt",
                          F.when(F.col("acc_open_dt") <= var,
                                 F.round(F.datediff(F.to_date(F.lit(var)), F.to_date(F.col("acc_open_dt"))) / 365, 2))
                          .alias("last_acct_open_dt")) \
            .agg(F.round(F.datediff(F.to_date(F.lit(var)), F.to_date(F.max("first_acct_open_dt"))) / 365, 2)
                 .alias("relationship_age"))

        counter = 0
        for df in range(6):
            if df == 0:
                df5 = df5.withColumn("no_of_products_" + str(df + 1),
                                     F.when((F.col("acc_open_dt") < tw_mon[0])
                                            & ((F.col("acc_close_dt") > tw_mon[0]) | (F.col("acc_close_dt").isNull())), 1)
                                     .otherwise(0))
                counter = 1
            else:
                df5 = df5.withColumn("no_of_products_" + str(df + 1),
                                     F.when((F.col("acc_open_dt") <= tw_mon[counter])
                                            & ((F.col("acc_close_dt") > tw_mon[counter]) | (F.col("acc_close_dt").isNull())), 1)
                                     .otherwise(0))
                counter += 2

        grp_cols = [c for c in df5.columns if "acc" not in c and "products" not in c]
        df5 = df5.groupBy(grp_cols).agg(*([F.sum(c).alias(c) for c in df5.columns if "products" in c]
                                          + [F.min("last_acct_open_dt").alias("last_acct_open_dt")]))

        return df5


if __name__ == "__main__":
    f = features()
    f.feature_summary(f.bsb_customers("2025-07-31"), "bsb_customers")
