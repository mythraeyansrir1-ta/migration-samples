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
from synthmart.retention_model.preprocess import preprocess
from synthmart.retention_model.spark_model_config import spark_model_config
from synthmart.retention_model.Utils.maximum_date import recent_date, max_date
from synthmart.retention_model.Utils.monthsix_four import monthsix, monthsix_four
from synthmart.retention_model.Utils.decrypt import decrypt
from synthmart.retention_model.Utils.change_lowercase import to_lowercase_cols, changecase
from synthmart.retention_model.Utils.Spark_session import launch_spark

logging.basicConfig(level=logging.INFO)


class features:
    """Feature builders for the retention model.

    bsb_customers(var) is the base population (DF1); every other builder starts from it (or from the account level
    cust_account_no(var)) and returns one row per cust_key. The scoring / training classes inner join the 13 frames
    on cust_key.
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
            df1 = to_lowercase_cols(self.preprocess.customer_oracle(var))
            df2 = to_lowercase_cols(self.preprocess.customer_account_oracle())
            df3 = to_lowercase_cols(self.preprocess.account_oracle())
            df4 = to_lowercase_cols(self.preprocess.product_oracle())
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
        #     .filter((df1.close_dt > var) | (F.trim(df1.close_dt).isNull())) \
        #     .filter((df3.close_dt > var) | (F.trim(df3.close_dt).isNull())) \
        #     .select(df1.cust_key.alias("cust_key"),
        #             df1.cust_seq,
        #             df1.create_business_dt,
        #             df1.tax_id,
        #             df1.web_banking_nbr,
        #             df1.cust_id,
        #             df1.cust_name,
        #             df3.ar_id,
        #             df3.product_cd,
        #             df4.core_product_class_desc)
        # df = df.drop("ar_id", "product_cd", "core_product_class_desc").distinct()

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

        df = self.cust_account(var).groupBy("cust_key", "cust_seq", "tax_id", "web_banking_nbr", "cust_id", "cust_name").count()
        df = df.select([c for c in df.columns if "cnt" not in c]).cache()

        self._cache[key] = df
        return df

    # old version: distinct instead of groupBy().count() (the count column was used for a duplicate report)
    # def bsb_customers(self, var):
    #     df = self.cust_account(var).select("cust_key", "cust_seq", "tax_id", "web_banking_nbr", "cust_id", "cust_name") \
    #         .distinct()
    #     df.cache()
    #     print(df.count())
    #     return df

    def feature_summary(self, df, name):
        """Debug helper used from the notebooks: row count, distinct keys and column count of a builder output."""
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

        Args:
            var (str): run date yyyy-mm-dd

        Returns:
            DataFrame: cust_key, ar_unq_id_in_src_sys (plain), ra_prodcode
        """
        key = "cust_account_no_" + str(var)
        if key in self._cache:
            return self._cache[key]

        tables = ["synth_raw_ref.ref_retail_cust_h", "synth_raw_ref.ref_nonretail_cust_h",
                  "synth_raw_ref.ref_acct_bridge_h", "synth_raw_ref.ref_acct_h"]
        d = []
        for t in tables:
            d.append(recent_date(t, var, "<"))
        print(d)

        df2 = self.preprocess.customer_retail_nonretail(d[0], d[1])
        df3 = self.preprocess.customer_account_rf(d[2])
        df4 = self.preprocess.account_rf(d[3], var)

        df1 = self.bsb_customers(var).withColumn("cust_key_int", F.col("cust_key").cast("long"))

        df5 = df1.join(df2, df1.cust_key_int == df2.cust_number, "left") \
            .join(df3, (df2.alpha == df3.rb_alpha) & (df2.accum == df3.rb_accum) & (df2.tiebrkr == df3.rb_tiebrkr), "left") \
            .join(df4, df3.rb_acct == df4.ra_acct, "left") \
            .select(df1.cust_key, df4.ar_unq_id_in_src_sys, df4.ra_prodcode)

        # decrypt only the distinct account ids: the decrypt UDF is slow and these ids drive the scans of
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
    #     d1 = max_date("synth_raw_ref.ref_nonretail_cust_h")
    #     d2 = max_date("synth_raw_ref.ref_acct_bridge_h")
    #     d3 = max_date("synth_raw_ref.ref_acct_h")
    #     df2 = self.preprocess.customer_retail_nonretail(d0, d1)
    #     df3 = self.preprocess.customer_account_rf(d2)
    #     df4 = self.preprocess.account_rf(d3, var)
    #     df1 = self.bsb_customers(var).withColumn("cust_key_int", F.col("cust_key").cast("long"))
    #     df5 = df1.join(df2, df1.cust_key_int == df2.cust_number, "left") \
    #         .join(df3, (df2.alpha == df3.rb_alpha) & (df2.accum == df3.rb_accum) & (df2.tiebrkr == df3.rb_tiebrkr), "left") \
    #         .join(df4, df3.rb_acct == df4.ra_acct, "left") \
    #         .select(df1.cust_key, df4.ar_unq_id_in_src_sys, df4.ra_prodcode)
    #     df5 = decrypt(df5, ["ar_unq_id_in_src_sys"])
    #     df5 = df5.cache()
    #     print(df5.count())
    #     return df5

    # ==========================================================================================================
    # BUILDER 2: address change
    # ==========================================================================================================
    def customer_address_change(self, var):
        """Flags a change of city between consecutive month-ends (addresschange1..6).

        Args:
            var (str): run date yyyy-mm-dd

        Returns:
            DataFrame: cust_key, addresschange1 .. addresschange6
        """
        tw_mon = list(monthsix(var, "none").keys())

        df1 = self.bsb_customers(var)
        df1 = df1.withColumn("cust_key_int", F.col("cust_key").cast("long"))

        dt = 0
        counter = 0
        for i in range(7):

            if dt == 0:
                samedayinc = "<"
            else:
                samedayinc = "<="

            max_business_date1 = recent_date("synth_raw_ref.ref_retail_cust_h", tw_mon[dt], samedayinc)
            max_business_date2 = recent_date("synth_raw_ref.ref_nonretail_cust_h", tw_mon[dt], samedayinc)
            print(i, tw_mon[dt], max_business_date1, max_business_date2)

            df2 = self.preprocess.customer_retail_nonretail(max_business_date1, max_business_date2)

            df3 = df1.join(df2, df1.cust_key_int == df2.cust_number, "left")
            df1 = df3.select([df1[c] for c in df1.columns if "cust_key" not in c]
                             + [df1.cust_key, df1.cust_key_int, df2.city.alias("address" + str(counter))])

            if counter > 0:
                df1 = df1.withColumn("addresschange" + str(counter),
                                     F.when(F.col("address" + str(counter - 1)) == F.col("address" + str(counter)), 0)
                                     .otherwise(1))

            counter += 1
            if dt == 0:
                dt += 1
            else:
                dt += 2

        df1 = df1.select([c for c in df1.columns if "change" in c] + ["cust_key"]).cache()

        return df1

    # old version, one reference snapshot per month read with max_date (picked up next month's file)
    # def customer_address_change(self, var):
    #     tw_mon = list(monthsix(var, "none").keys())
    #     df1 = self.bsb_customers(var).withColumn("cust_key_int", F.col("cust_key").cast("long"))
    #     for counter, dt in enumerate([0, 1, 3, 5, 7, 9, 11]):
    #         d1 = max_date("synth_raw_ref.ref_retail_cust_h")
    #         d2 = max_date("synth_raw_ref.ref_nonretail_cust_h")
    #         df2 = self.preprocess.customer_retail_nonretail(d1, d2)
    #         df1 = df1.join(df2, df1.cust_key_int == df2.cust_number, "left") \
    #             .withColumnRenamed("city", "address" + str(counter))
    #     for counter in range(1, 7):
    #         df1 = df1.withColumn("addresschange" + str(counter),
    #                              F.when(F.col("address" + str(counter - 1)) == F.col("address" + str(counter)), 0)
    #                              .otherwise(1))
    #     return df1.select(["cust_key"] + ["addresschange" + str(i) for i in range(1, 7)])

    # ==========================================================================================================
    # BUILDER 3: call count
    # ==========================================================================================================
    def customer_callcount(self, var):
        """Number of days with a call to the contact centre in the last 6 months.

        Args:
            var (str): run date yyyy-mm-dd

        Returns:
            DataFrame: cust_key, callcount
        """
        tw_mon = list(monthsix(var, "none").keys())

        df1 = self.bsb_customers(var)
        df2 = self.preprocess.cc_callcount(tw_mon[6], tw_mon[11])

        df3 = df1.join(df2, df1.cust_key == df2.cust_key, "left") \
            .groupBy(df1.cust_key) \
            .agg(F.count(df2.calleddate).alias("callcount")) \
            .cache()

        return df3

    # six month version (tw_mon[0] .. tw_mon[11]); the model was retrained on the 3 month window above
    # def customer_callcount(self, var):
    #     tw_mon = list(monthsix(var, "none").keys())
    #     df1 = self.bsb_customers(var)
    #     df2 = self.preprocess.cc_callcount(tw_mon[0], tw_mon[11])
    #     df3 = df1.join(df2, df1.cust_key == df2.cust_key, "left") \
    #         .groupBy(df1.cust_key) \
    #         .agg(F.count(df2.calleddate).alias("callcount"))
    #     return df3

    # ==========================================================================================================
    # BUILDER 13: last call reason
    # ==========================================================================================================
    def customer_lastcr(self, var):
        """Category and reason of the most recent call in the window.

        Args:
            var (str): run date yyyy-mm-dd

        Returns:
            DataFrame: cust_key, callcategory, callreason, count(1)
        """
        tw_mon = list(monthsix(var, "none").keys())

        df1 = self.bsb_customers(var)
        q1 = self.preprocess.cc_last_callreason_q1(tw_mon[6], tw_mon[11])
        q2 = self.preprocess.cc_last_callreason_q2(tw_mon[6], tw_mon[11])

        df4 = df1.join(q1, df1.cust_key == q1.cust_key, "left") \
            .join(q2, q1.id == q2.callmasterid, "left") \
            .select(df1.cust_key,
                    q2.callcategory,
                    F.coalesce(q1.updatedon, F.lit("1990-01-01")).alias("updatedon"),
                    q2.callreason)

        df5 = df4.groupBy("cust_key").agg(F.max("updatedon").alias("max_updatedon")) \
            .withColumnRenamed("cust_key", "cust_key_max")

        # several reasons at the same latest timestamp give several rows per customer here
        df6 = df4.join(df5, (df4.cust_key == df5.cust_key_max) & (df4.updatedon == df5.max_updatedon), "inner") \
            .groupBy("cust_key", "callcategory", "callreason") \
            .agg(F.count("*")) \
            .cache()

        return df6

    # window version (one row per customer, ties broken by id); dropped because the model was trained with the
    # groupBy version above and the scores moved
    # def customer_lastcr(self, var):
    #     tw_mon = list(monthsix(var, "none").keys())
    #     df1 = self.bsb_customers(var)
    #     q1 = self.preprocess.cc_last_callreason_q1(tw_mon[6], tw_mon[11])
    #     q2 = self.preprocess.cc_last_callreason_q2(tw_mon[6], tw_mon[11])
    #     df4 = df1.join(q1, df1.cust_key == q1.cust_key, "left") \
    #         .join(q2, q1.id == q2.callmasterid, "left") \
    #         .select(df1.cust_key, q2.callcategory, q1.updatedon, q2.callreason, q1.id)
    #     w = Window.partitionBy("cust_key").orderBy(F.col("updatedon").desc(), F.col("id").desc())
    #     df4 = df4.withColumn("rn", F.row_number().over(w)).filter(F.col("rn") == 1).drop("rn", "id", "updatedon")
    #     return df4.cache()

    # ==========================================================================================================
    # BUILDER 4: deposit / savings / time deposit attributes
    # ==========================================================================================================
    def customer_dep_sav_tm_attr(self, var):
        """Function reads the CC tables from synth_raw_cc and builds call attributes per customer.

        Args:
            var (str): run date yyyy-mm-dd

        Returns:
            DataFrame: cust_key + 156 columns (DD_ / TD_ / TI_ x 52 master file columns)
        """
        tables = ["synth_raw_dep.dp_master_h", "synth_raw_dep.sv_master_h", "synth_raw_tm.td_master_h"]
        dates = [recent_date(t, var, "<") for t in tables]
        print(dates)

        df1 = self.cust_account_no(var)
        df2 = self.preprocess.deposit_savings_balance(dates[0], dates[1], dates[2])
        print("GGGGGGG")

        df3 = df1.join(df2, (df1.ar_unq_id_in_src_sys == df2.unq_id_in_src_sys)
                       & (df1.ra_prodcode.isin("DD", "TI", "TD")), "left")

        dpm_cols = [c for c in df2.columns if "dpm" in c and c not in ("dpm_mtype", "dpm_account")]
        print(len(dpm_cols))
        print("eeeeeeeeee")

        df4 = df3.groupBy(df1.cust_key).agg(
            *[F.sum(F.when(F.col("ra_prodcode") == prod, F.col(c))).alias(f"{prod}_{c}")
              for prod in ["DD", "TD", "TI"] for c in dpm_cols]
        ).cache()

        # earlier pivot version (pivot on ra_prodcode, then rename the generated columns)
        # df3 = df1.join(df2, df1.ar_unq_id_in_src_sys == df2.unq_id_in_src_sys, "left") \
        #     .filter(F.col("ra_prodcode").isin("DD", "TI", "TD"))
        # dpm_cols = [c for c in df2.columns if "dpm" in c and c not in ("dpm_mtype", "dpm_account")]
        # df4 = df3.groupBy("cust_key").pivot("ra_prodcode", ["DD", "TD", "TI"]) \
        #     .agg(*[F.sum(c).alias(c) for c in dpm_cols])
        # for prod in ["DD", "TD", "TI"]:
        #     for c in dpm_cols:
        #         df4 = df4.withColumnRenamed(prod + "_" + c, prod + "_" + c)
        # # pivot drops customers without any of the three products, add them back
        # df4 = self.bsb_customers(var).select("cust_key").join(df4, "cust_key", "left")
        # # the pivot ran out of memory on the 156 x n_customers frame, replaced by the sum(when) below
        # df4 = df4.na.fill(0)
        # df4.cache()
        # print(df4.count())
        #
        # even earlier version: three separate joins, one per product
        # dd = df3.filter(F.col("ra_prodcode") == "DD").groupBy("cust_key") \
        #     .agg(*[F.sum(c).alias("DD_" + c) for c in dpm_cols])
        # td = df3.filter(F.col("ra_prodcode") == "TD").groupBy("cust_key") \
        #     .agg(*[F.sum(c).alias("TD_" + c) for c in dpm_cols])
        # ti = df3.filter(F.col("ra_prodcode") == "TI").groupBy("cust_key") \
        #     .agg(*[F.sum(c).alias("TI_" + c) for c in dpm_cols])
        # df4 = df1.select("cust_key").distinct() \
        #     .join(dd, "cust_key", "left") \
        #     .join(td, "cust_key", "left") \
        #     .join(ti, "cust_key", "left")

        return df4

    # first version, demand deposits only, every column spelled out (TD / TI were added with the pivot)
    # def customer_dep_sav_tm_attr(self, var):
    #     d0 = recent_date("synth_raw_dep.dp_master_h", var, "<")
    #     df1 = self.cust_account_no(var).filter(F.col("ra_prodcode") == "DD")
    #     df2 = self.spark.sql(f"select * from synth_raw_dep.dp_master_h where ods_business_dt = '{d0}'")
    #     df3 = df1.join(df2, df1.ar_unq_id_in_src_sys == df2.unq_id_in_src_sys, "left")
    #     df4 = df3.groupBy("cust_key").agg(
    #         F.sum("dpm_balcur").alias("DD_dpm_balcur"),
    #         F.sum("dpm_nsfitems").alias("DD_dpm_nsfitems"),
    #         F.sum("dpm_nsfretck").alias("DD_dpm_nsfretck"),
    #         F.sum("dpm_odcount").alias("DD_dpm_odcount"),
    #         F.sum("dpm_balavg_1").alias("DD_dpm_balavg_1"),
    #         F.sum("dpm_balavg_2").alias("DD_dpm_balavg_2"),
    #         F.sum("dpm_balavg_3").alias("DD_dpm_balavg_3"),
    #         F.sum("dpm_balavg_4").alias("DD_dpm_balavg_4"),
    #         F.sum("dpm_balavg_5").alias("DD_dpm_balavg_5"),
    #         F.sum("dpm_balavg_6").alias("DD_dpm_balavg_6"),
    #         F.sum("dpm_balavg_7").alias("DD_dpm_balavg_7"),
    #         F.sum("dpm_balavg_8").alias("DD_dpm_balavg_8"),
    #         F.sum("dpm_balavg_9").alias("DD_dpm_balavg_9"),
    #         F.sum("dpm_balavg_10").alias("DD_dpm_balavg_10"),
    #         F.sum("dpm_balavg_11").alias("DD_dpm_balavg_11"),
    #         F.sum("dpm_balavg_12").alias("DD_dpm_balavg_12"),
    #         F.sum("dpm_ody_1").alias("DD_dpm_ody_1"),
    #         F.sum("dpm_ody_2").alias("DD_dpm_ody_2"),
    #         F.sum("dpm_ody_3").alias("DD_dpm_ody_3"),
    #         F.sum("dpm_ody_4").alias("DD_dpm_ody_4"),
    #         F.sum("dpm_ody_5").alias("DD_dpm_ody_5"),
    #         F.sum("dpm_ody_6").alias("DD_dpm_ody_6"),
    #         F.sum("dpm_ody_7").alias("DD_dpm_ody_7"),
    #         F.sum("dpm_ody_8").alias("DD_dpm_ody_8"),
    #         F.sum("dpm_ody_9").alias("DD_dpm_ody_9"),
    #         F.sum("dpm_ody_10").alias("DD_dpm_ody_10"),
    #         F.sum("dpm_ody_11").alias("DD_dpm_ody_11"),
    #         F.sum("dpm_ody_12").alias("DD_dpm_ody_12"),
    #         F.sum("dpm_nsfretcky_1").alias("DD_dpm_nsfretcky_1"),
    #         F.sum("dpm_nsfretcky_2").alias("DD_dpm_nsfretcky_2"),
    #         F.sum("dpm_nsfretcky_3").alias("DD_dpm_nsfretcky_3"),
    #         F.sum("dpm_nsfretcky_4").alias("DD_dpm_nsfretcky_4"),
    #         F.sum("dpm_nsfretcky_5").alias("DD_dpm_nsfretcky_5"),
    #         F.sum("dpm_nsfretcky_6").alias("DD_dpm_nsfretcky_6"),
    #         F.sum("dpm_nsfretcky_7").alias("DD_dpm_nsfretcky_7"),
    #         F.sum("dpm_nsfretcky_8").alias("DD_dpm_nsfretcky_8"),
    #         F.sum("dpm_nsfretcky_9").alias("DD_dpm_nsfretcky_9"),
    #         F.sum("dpm_nsfretcky_10").alias("DD_dpm_nsfretcky_10"),
    #         F.sum("dpm_nsfretcky_11").alias("DD_dpm_nsfretcky_11"),
    #         F.sum("dpm_nsfretcky_12").alias("DD_dpm_nsfretcky_12"),
    #         F.sum("dpm_nsfy_1").alias("DD_dpm_nsfy_1"),
    #         F.sum("dpm_nsfy_2").alias("DD_dpm_nsfy_2"),
    #         F.sum("dpm_nsfy_3").alias("DD_dpm_nsfy_3"),
    #         F.sum("dpm_nsfy_4").alias("DD_dpm_nsfy_4"),
    #         F.sum("dpm_nsfy_5").alias("DD_dpm_nsfy_5"),
    #         F.sum("dpm_nsfy_6").alias("DD_dpm_nsfy_6"),
    #         F.sum("dpm_nsfy_7").alias("DD_dpm_nsfy_7"),
    #         F.sum("dpm_nsfy_8").alias("DD_dpm_nsfy_8"),
    #         F.sum("dpm_nsfy_9").alias("DD_dpm_nsfy_9"),
    #         F.sum("dpm_nsfy_10").alias("DD_dpm_nsfy_10"),
    #         F.sum("dpm_nsfy_11").alias("DD_dpm_nsfy_11"),
    #         F.sum("dpm_nsfy_12").alias("DD_dpm_nsfy_12")
    #     )
    #     return df4


    # ==========================================================================================================
    # BUILDER 7: loan balances
    # ==========================================================================================================
    def customer_loan_balances(self, var):
        """Function reads the CC tables from synth_raw_cc and builds call attributes per customer.

        Args:
            var (str): run date yyyy-mm-dd

        Returns:
            DataFrame: cust_key, curr_bal_ln, ls_out_prn_bal_1 .. ls_out_prn_bal_12
        """
        d = recent_date("synth_raw_ln.loan_master_h", var, "<")

        df1 = self.cust_account_no(var)
        df2 = self.preprocess.loan_balance(d)
        df2 = decrypt(df2, ["unq_id_in_src_sys"])

        df3 = df1.join(df2, (df1.ar_unq_id_in_src_sys == df2.unq_id_in_src_sys) & (df1.ra_prodcode == "IL"), "left")

        cols = [c for c in df2.columns if "ls_out_prn_bal" in c or "curr" in c]

        df4 = df3.groupBy("cust_key").agg(*[F.sum(c).alias(c) for c in cols]).cache()

        return df4

    # old version, column list spelled out
    # def customer_loan_balances(self, var):
    #     d = recent_date("synth_raw_ln.loan_master_h", var, "<")
    #     df1 = self.cust_account_no(var)
    #     df2 = decrypt(self.preprocess.loan_balance(d), ["unq_id_in_src_sys"])
    #     df3 = df1.join(df2, (df1.ar_unq_id_in_src_sys == df2.unq_id_in_src_sys) & (df1.ra_prodcode == "IL"), "left")
    #     df4 = df3.groupBy("cust_key").agg(
    #         F.sum("curr_bal_ln").alias("curr_bal_ln"),
    #         F.sum("ls_out_prn_bal_1").alias("ls_out_prn_bal_1"),
    #         F.sum("ls_out_prn_bal_2").alias("ls_out_prn_bal_2"),
    #         F.sum("ls_out_prn_bal_3").alias("ls_out_prn_bal_3"),
    #         F.sum("ls_out_prn_bal_4").alias("ls_out_prn_bal_4"),
    #         F.sum("ls_out_prn_bal_5").alias("ls_out_prn_bal_5"),
    #         F.sum("ls_out_prn_bal_6").alias("ls_out_prn_bal_6"),
    #         F.sum("ls_out_prn_bal_7").alias("ls_out_prn_bal_7"),
    #         F.sum("ls_out_prn_bal_8").alias("ls_out_prn_bal_8"),
    #         F.sum("ls_out_prn_bal_9").alias("ls_out_prn_bal_9"),
    #         F.sum("ls_out_prn_bal_10").alias("ls_out_prn_bal_10"),
    #         F.sum("ls_out_prn_bal_11").alias("ls_out_prn_bal_11"),
    #         F.sum("ls_out_prn_bal_12").alias("ls_out_prn_bal_12")
    #     )
    #     return df4


    # ==========================================================================================================
    # BUILDER 5: digital
    # ==========================================================================================================
    def customer_digital(self, var):
        """Online / mobile banking activity of the relationship (39 columns).

        Args:
            var (str): run date yyyy-mm-dd

        Returns:
            DataFrame: cust_key + 39 dig_ columns
        """
        d = recent_date("synth_raw_dig.digital_daily_h", var, "<")

        df1 = self.bsb_customers(var)
        df2 = self.preprocess.digital_activity(d)

        sum_cols = [c for c in df2.columns if "mth_" in c or "mth30_" in c]
        max_cols = [c for c in df2.columns if "lst" in c]

        df2 = df2.groupBy(F.concat(F.col("dig_relt_tin"), F.col("dig_relt_tb")).alias("dig_rel_nbr")) \
            .agg(*([F.sum(c).alias(c) for c in sum_cols] + [F.max(c).alias(c) for c in max_cols]))

        df3 = df1.join(df2, df1.web_banking_nbr == df2.dig_rel_nbr, "left")

        df3 = df3.select([c for c in df2.columns if "dig" in c and c != "dig_rel_nbr"] + ["cust_key"]).cache()

        return df3

    # old version: explicit aggregations (two columns were missed for a year: see the git history)
    # def customer_digital(self, var):
    #     d = recent_date("synth_raw_dig.digital_daily_h", var, "<")
    #     df1 = self.bsb_customers(var)
    #     df2 = self.preprocess.digital_activity(d)
    #     df2 = df2.withColumn("dig_rel_nbr", F.concat(F.col("dig_relt_tin"), F.col("dig_relt_tb")))
    #     df2 = df2.groupBy("dig_rel_nbr").agg(
    #         F.sum("dig_mth_cnt_logins_olb").alias("dig_mth_cnt_logins_olb"),
    #         F.sum("dig_mth_cnt_logins_mob").alias("dig_mth_cnt_logins_mob"),
    #         F.sum("dig_mth_cnt_pymts_olb").alias("dig_mth_cnt_pymts_olb"),
    #         F.sum("dig_mth_cnt_pymts_mob").alias("dig_mth_cnt_pymts_mob"),
    #         F.sum("dig_mth_cnt_tfrs_olb").alias("dig_mth_cnt_tfrs_olb"),
    #         F.sum("dig_mth_cnt_tfrs_mob").alias("dig_mth_cnt_tfrs_mob"),
    #         F.sum("dig_mth_cnt_zashpay_tfrs").alias("dig_mth_cnt_zashpay_tfrs"),
    #         F.sum("dig_mth_cnt_wu_tfrs").alias("dig_mth_cnt_wu_tfrs"),
    #         F.sum("dig_mth_cnt_wu_pymts").alias("dig_mth_cnt_wu_pymts"),
    #         F.sum("dig_mth_amt_pymts_olb").alias("dig_mth_amt_pymts_olb"),
    #         F.sum("dig_mth_amt_pymts_mob").alias("dig_mth_amt_pymts_mob"),
    #         F.sum("dig_mth_amt_tfrs_olb").alias("dig_mth_amt_tfrs_olb"),
    #         F.sum("dig_mth_amt_tfrs_mob").alias("dig_mth_amt_tfrs_mob"),
    #         F.sum("dig_mth_amt_zashpay_tfrs").alias("dig_mth_amt_zashpay_tfrs"),
    #         F.sum("dig_mth_amt_wu_tfrs").alias("dig_mth_amt_wu_tfrs"),
    #         F.sum("dig_mth_amt_wu_pymts").alias("dig_mth_amt_wu_pymts"),
    #         F.sum("dig_mth30_cnt_logins_olb").alias("dig_mth30_cnt_logins_olb"),
    #         F.sum("dig_mth30_cnt_logins_mob").alias("dig_mth30_cnt_logins_mob"),
    #         F.sum("dig_mth30_cnt_pymts_olb").alias("dig_mth30_cnt_pymts_olb"),
    #         F.sum("dig_mth30_cnt_pymts_mob").alias("dig_mth30_cnt_pymts_mob"),
    #         F.sum("dig_mth30_cnt_tfrs_olb").alias("dig_mth30_cnt_tfrs_olb"),
    #         F.sum("dig_mth30_cnt_tfrs_mob").alias("dig_mth30_cnt_tfrs_mob"),
    #         F.sum("dig_mth30_cnt_zashpay_tfrs").alias("dig_mth30_cnt_zashpay_tfrs"),
    #         F.sum("dig_mth30_cnt_wu_tfrs").alias("dig_mth30_cnt_wu_tfrs"),
    #         F.sum("dig_mth30_cnt_wu_pymts").alias("dig_mth30_cnt_wu_pymts"),
    #         F.sum("dig_mth30_amt_pymts_olb").alias("dig_mth30_amt_pymts_olb"),
    #         F.sum("dig_mth30_amt_pymts_mob").alias("dig_mth30_amt_pymts_mob"),
    #         F.sum("dig_mth30_amt_tfrs_olb").alias("dig_mth30_amt_tfrs_olb"),
    #         F.sum("dig_mth30_amt_tfrs_mob").alias("dig_mth30_amt_tfrs_mob"),
    #         F.sum("dig_mth30_amt_zashpay_tfrs").alias("dig_mth30_amt_zashpay_tfrs"),
    #         F.sum("dig_mth30_amt_wu_tfrs").alias("dig_mth30_amt_wu_tfrs"),
    #         F.sum("dig_mth30_amt_wu_pymts").alias("dig_mth30_amt_wu_pymts"),
    #         F.max("dig_lst_dt_login_olb").alias("dig_lst_dt_login_olb"),
    #         F.max("dig_lst_dt_login_mob").alias("dig_lst_dt_login_mob"),
    #         F.max("dig_lst_dt_pymt_olb").alias("dig_lst_dt_pymt_olb"),
    #         F.max("dig_lst_dt_pymt_mob").alias("dig_lst_dt_pymt_mob"),
    #         F.max("dig_lst_dt_trfr_olb").alias("dig_lst_dt_trfr_olb"),
    #         F.max("dig_lst_dt_trfr_mob").alias("dig_lst_dt_trfr_mob"),
    #         F.max("dig_lst_dt_pfm").alias("dig_lst_dt_pfm")
    #     )
    #     df3 = df1.join(df2, df1.web_banking_nbr == df2.dig_rel_nbr, "left").drop("dig_rel_nbr")
    #     return df3.drop("cust_seq", "tax_id", "web_banking_nbr", "cust_id", "cust_name", "count")


    # ==========================================================================================================
    # BUILDER 6: deposit transactions
    # ==========================================================================================================
    # earlier 6-scan version: one scan of synth_feat.deposit_txn (~48 billion rows) per month, six scans per date,
    # 36 scans per training run. Replaced by preprocess.deposit_trans_full_range (one scan, CASE period bucket).
    # def customer_dpst_trans(self, var):
    #     tw_mon = list(monthsix(var, "none").keys())
    #     df1 = self.cust_account_no(var).cache()
    #     start_time = time.time()
    #
    #     df_m0 = self.preprocess.deposit_trans(tw_mon[0], tw_mon[1], df1)
    #     df_m1 = self.preprocess.deposit_trans(tw_mon[2], tw_mon[3], df1)
    #     df_m2 = self.preprocess.deposit_trans(tw_mon[4], tw_mon[5], df1)
    #     df_m3 = self.preprocess.deposit_trans(tw_mon[6], tw_mon[7], df1)
    #     df_m4 = self.preprocess.deposit_trans(tw_mon[8], tw_mon[9], df1)
    #     df_m5 = self.preprocess.deposit_trans(tw_mon[10], tw_mon[11], df1)
    #     self.logger.info("six scans submitted", time.time() - start_time)
    #
    #     final = None
    #     for i, df_m in enumerate([df_m0, df_m1, df_m2, df_m3, df_m4, df_m5]):
    #         trans_cols = [c for c in df_m.columns if c != "unq_id_in_src_sys"]
    #         df_i = df1.join(df_m, df1.ar_unq_id_in_src_sys == df_m.unq_id_in_src_sys, "left") \
    #             .groupBy("cust_key") \
    #             .agg(*[F.sum(c).alias(c + str(i)) for c in trans_cols])
    #         if final is None:
    #             final = df_i
    #         else:
    #             final = final.join(df_i, "cust_key", "left")
    #         print("month " + str(i) + " done " + str(time.time() - start_time))
    #
    #     final = final.cache()
    #     print(final.count())
    #     df1.unpersist()
    #     return final

    def customer_dpst_trans(self, var):
        """Six months of deposit transaction sums per customer (38 measures x 6 months = 228 columns).

        Args:
            var (str): run date yyyy-mm-dd

        Returns:
            DataFrame: cust_key, ods_tramt0 .. elec_debit_count5 (0 = oldest month, 5 = most recent)
        """
        tw_mon = list(monthsix(var, "none").keys())
        start_time = time.time()

        df1 = self.cust_account_no(var).cache()

        df_all = self.preprocess.deposit_trans_full_range(tw_mon, df1).cache()
        self.logger.info("deposit_trans_full_range submitted", time.time() - start_time)

        df2 = df1.join(df_all, df1.ar_unq_id_in_src_sys == df_all.unq_id_in_src_sys, "left")

        trans_cols = [c for c in df_all.columns if c not in ("unq_id_in_src_sys", "_period")]
        self.logger.info("trans_cols: %s", len(trans_cols))

        df3 = df2.groupBy("cust_key").agg(
            *[F.sum(F.when(F.col("_period") == i, F.col(c))).alias(f"{c}{i}") for i in range(6) for c in trans_cols]
        ).cache()

        self.logger.info("customer_dpst_trans done", time.time() - start_time, var)

        df1.unpersist()
        df_all.unpersist()

        return df3

    # ==========================================================================================================
    # BUILDER 8: merchant services
    # ==========================================================================================================
    def customer_merchant(self, var):
        """Merchant services accounts on the customer's tax id.

        merchant_services = smallest k in 1..6 whose month-end is on or after the open date (0 when the merchant
        account opened after the last month-end, or never).

        Args:
            var (str): run date yyyy-mm-dd

        Returns:
            DataFrame: cust_key, merchant_accounts, merchant_services
        """
        tw_mon = list(monthsix(var, "none").keys())

        df1 = self.bsb_customers(var)
        df2 = self.preprocess.merchant_services(var)

        df3 = df1.join(df2, df1.tax_id == df2.tax_id, "left") \
            .groupBy(df1.cust_key,
                     df2.mer_date_open,
                     F.when(F.to_date(df2.mer_date_open) <= F.to_date(F.lit(var)), 1).otherwise(0).alias("merchant_accounts")) \
            .agg(F.count(df1.cust_key))

        counter = 0
        for i in range(7):
            if i == 0:
                df3 = df3.withColumn("merchant_services",
                                     F.when(F.col("mer_date_open") < tw_mon[0], 0).otherwise(0))
                counter = 1
            else:
                df3 = df3.withColumn("merchant_services",
                                     F.when((F.col("merchant_services") == 0) & (F.col("mer_date_open") <= tw_mon[counter]), i)
                                     .when(F.col("merchant_services") != 0, F.col("merchant_services"))
                                     .otherwise(0))
                counter += 2

        df4 = df3.groupBy("cust_key") \
            .agg(F.sum("merchant_accounts").alias("merchant_accounts"),
                 F.max("merchant_services").alias("merchant_services")) \
            .cache()

        return df4

    # old version, explicit month blocks (same result, harder to change the window)
    # def customer_merchant(self, var):
    #     tw_mon = list(monthsix(var, "none").keys())
    #     df1 = self.bsb_customers(var)
    #     df2 = self.preprocess.merchant_services(var)
    #     df3 = df1.join(df2, df1.tax_id == df2.tax_id, "left") \
    #         .withColumn("merchant_accounts", F.when(F.to_date(F.col("mer_date_open")) <= F.to_date(F.lit(var)), 1).otherwise(0))
    #     df3 = df3.withColumn("merchant_services",
    #                          F.when(F.col("mer_date_open") <= tw_mon[1], 1)
    #                          .when(F.col("mer_date_open") <= tw_mon[3], 2)
    #                          .when(F.col("mer_date_open") <= tw_mon[5], 3)
    #                          .when(F.col("mer_date_open") <= tw_mon[7], 4)
    #                          .when(F.col("mer_date_open") <= tw_mon[9], 5)
    #                          .when(F.col("mer_date_open") <= tw_mon[11], 6)
    #                          .otherwise(0))
    #     df4 = df3.groupBy("cust_key").agg(F.sum("merchant_accounts").alias("merchant_accounts"),
    #                                       F.max("merchant_services").alias("merchant_services"))
    #     return df4

    # ==========================================================================================================
    # BUILDER 9: other attributes (segment codes)
    # ==========================================================================================================
    def customer_otherattribute(self, var):

        df1 = self.bsb_customers(var)
        df2 = self.preprocess.segment_code()

        df3 = df1.join(df2, (df1.cust_key == df2.cust_key) & (df1.cust_seq == df2.cust_seq), "left")

        df3 = df3.select([df2[c] for c in df2.columns
                          if "acc" not in c and "products" not in c and "seq" not in c and c != "cust_key"]
                         + [df1.cust_key]).cache()

        return df3

    # old version: segment code joined on cust_key only (fanned out on customers with several instances)
    # def customer_otherattribute(self, var):
    #     df1 = self.bsb_customers(var)
    #     df2 = self.preprocess.segment_code()
    #     df3 = df1.join(df2, df1.cust_key == df2.cust_key, "left") \
    #         .select(df1.cust_key, df2.lifestage, df2.affluence, df2.spending_velocity)
    #     return df3

    # ==========================================================================================================
    # BUILDER 10: revenue (and the training label)
    # ==========================================================================================================
    def customer_revenue(self, var, purpose="training"):
        """Month-end revenue rev_1..rev_6 (and rev_7..rev_10 plus target_label for training).

        target_label = 1 when the average of the four forward months dropped at least 70 percent against the
        backward average. NOTE: arr_bck is sorted ascending and only indexes 0..3 are summed, so avg_bck is the
        average of the FOUR LOWEST of the six backward months.

        Args:
            var (str): run date yyyy-mm-dd
            purpose (str): "training" or "scoring"

        Returns:
            DataFrame
        """
        months_back = monthsix_four(var, "rev_")
        if purpose == "training":
            dates = list(months_back.keys())
        else:
            dates = list(months_back.keys())[:6]
        print("Cus_revenue")

        df1 = self.bsb_customers(var)
        df2 = self.preprocess.customer_account()
        df3 = self.preprocess.account()
        df4 = self.preprocess.account_profit_revenue(dates)

        df = df1.join(df2, (df1.cust_key == df2.cust_key) & (df1.cust_seq == df2.cust_seq), "left") \
            .join(df3, df2.ar_id == df3.ar_id, "left") \
            .join(df4, df3.ar_id == df4.ar_id, "left") \
            .select(df1.cust_key,
                    F.lit(var).alias("window_date"),
                    df4.business_date.alias("business_dt"),
                    df4.revenue_amount)

        df = df.groupBy("cust_key", "window_date") \
            .agg(*[F.sum(F.when(F.col("business_dt") == dt, F.col("revenue_amount"))).alias(months_back[dt])
                   for dt in dates]) \
            .na.fill(0)
        print("Cus_revenue1")

        if purpose == "training":
            df = df.withColumn("arr_bck", F.array_sort(F.array(*[F.col("rev_" + str(i)) for i in range(1, 7)])))
            df = df.withColumn("arr_fwd", F.array_sort(F.array(*[F.col("rev_" + str(i)) for i in range(7, 11)])))
            df = df.withColumn("avg_bck", (F.col("arr_bck")[0] + F.col("arr_bck")[1] + F.col("arr_bck")[2]
                                           + F.col("arr_bck")[3]) / 4)
            df = df.withColumn("avg_fwd", (F.col("arr_fwd")[0] + F.col("arr_fwd")[1] + F.col("arr_fwd")[2]
                                           + F.col("arr_fwd")[3]) / 4)
            df = df.withColumn("per_dec", F.abs(F.col("avg_fwd") - F.col("avg_bck")) / F.abs(F.col("avg_bck")) * 100)
            df = df.withColumn("target_label",
                               F.when((F.col("avg_bck") > F.col("avg_fwd")) & (F.col("per_dec") >= 70), 1).otherwise(0))
            df = df.drop("arr_bck", "arr_fwd")
        else:
            df = df.withColumn("arr_bck", F.array_sort(F.array(*[F.col("rev_" + str(i)) for i in range(1, 7)])))
            df = df.withColumn("avg_bck", (F.col("arr_bck")[0] + F.col("arr_bck")[1] + F.col("arr_bck")[2]
                                           + F.col("arr_bck")[3]) / 4)
            df = df.drop("null")
        print("Cus_revenue2")

        return df.na.fill(0).cache()

    # first revenue version: pivot on business_dt, label on the plain 6 / 4 month averages
    # def customer_revenue(self, var, purpose="training"):
    #     months_back = monthsix_four(var, "rev_")
    #     dates = list(months_back.keys())
    #     df1 = self.bsb_customers(var)
    #     df2 = self.preprocess.customer_account()
    #     df4 = self.preprocess.account_profit_revenue(dates)
    #     df = df1.join(df2, ["cust_key", "cust_seq"], "left").join(df4, "ar_id", "left")
    #     df = df.groupBy("cust_key").pivot("business_date", dates).sum("revenue_amount")
    #     for dt in dates:
    #         df = df.withColumnRenamed(dt, months_back[dt])
    #     df = df.withColumn("avg_bck", sum([F.col("rev_" + str(i)) for i in range(1, 7)]) / 6)
    #     df = df.withColumn("avg_fwd", sum([F.col("rev_" + str(i)) for i in range(7, 11)]) / 4)
    #     df = df.withColumn("target_label", F.when(F.col("avg_fwd") < F.col("avg_bck") * 0.5, 1).otherwise(0))
    #     return df.na.fill(0)

    # scoring revenue from the Hive copy of the Oracle table (synth_feat.account_revenue, loaded by
    # preprocess.account_profit_revenue_loadk). Switched back to synth_core.account_fact_profit when the copy
    # fell two months behind.
    # def customer_revenue_scoring(self, var):
    #     months_back = monthsix_four(var, "rev_")
    #     dates = list(months_back.keys())[:6]
    #     self.preprocess.account_profit_revenue_loadk(dates)
    #     df1 = self.bsb_customers(var)
    #     df2 = self.preprocess.customer_account()
    #     df4 = self.preprocess.account_revenue(dates)
    #     df = df1.join(df2, (df1.cust_key == df2.cust_key) & (df1.cust_seq == df2.cust_seq), "left") \
    #         .join(df4, df2.ar_id == df4.ar_id, "left") \
    #         .select(df1.cust_key, F.lit(var).alias("window_date"), df4.business_date.alias("business_dt"),
    #                 df4.revenue_amount)
    #     df = df.groupBy("cust_key", "window_date") \
    #         .agg(*[F.sum(F.when(F.col("business_dt") == dt, F.col("revenue_amount"))).alias(months_back[dt])
    #                for dt in dates])
    #     df = df.withColumn("arr_bck", F.array_sort(F.array(*[F.col("rev_" + str(i)) for i in range(1, 7)])))
    #     df = df.withColumn("avg_bck", (F.col("arr_bck")[0] + F.col("arr_bck")[1] + F.col("arr_bck")[2]
    #                                    + F.col("arr_bck")[3]) / 4)
    #     return df.na.fill(0)

    # ==========================================================================================================
    # BUILDER 11: monthly snapshot attributes (Kudu)
    # ==========================================================================================================
    def customer_snapshotattribute(self, var):
        """29 product / channel flags plus segments from the monthly snapshot (Kudu)."""

        df1 = self.bsb_customers(var)
        df2 = self.preprocess.customer_snapshot(var)

        df3 = df1.join(df2, (df1.cust_key == df2.orig_cust_key) & (df1.cust_seq == df2.orig_cust_seq), "left")

        df3 = df3.select([df2[c] for c in df2.columns if "cust_key" not in c and "seq" not in c and c != "cust_type"]
                         + [df1.cust_key, df2.cust_type]).cache()

        return df3

    # old version against the Hive copy of the snapshot, flags listed one by one
    # def customer_snapshotattribute(self, var):
    #     tw_mon = list(monthsix(var, "none").keys())
    #     df1 = self.bsb_customers(var)
    #     df2 = self.spark.sql(f"""
    #         select orig_cust_key,
    #                orig_cust_seq,
    #                priority_bnk_ind,
    #                wlth_mgmt_ind,
    #                pcs_pwm_cust_ind,
    #                vcc_active_ind,
    #                quality_checking_ind,
    #                private_wlth_mgmt_ind,
    #                managed_cust_ind,
    #                rrr_elig_ind,
    #                rrr_activated_ind,
    #                email_contactability_ind,
    #                phone_contactability_ind,
    #                mail_contactability_ind,
    #                footprint_ind,
    #                vcc_pix_ind,
    #                cc_pix_ind,
    #                mob_active_ind,
    #                olb_active_ind,
    #                bill_pay_active_ind,
    #                pfm_active_ind,
    #                direct_deposit_ind,
    #                od_protection_ind,
    #                estmt_ind,
    #                insurance_ind,
    #                single_svc_ind,
    #                sd_acct_ind,
    #                psycle_ne_ind,
    #                priority_banking_bus_ind,
    #                rdc_active_ind,
    #                lockit_active_ind,
    #                cust_type,
    #                lifestyle_segment,
    #                value_segment,
    #                income
    #         from synth_core.customer_monthly_snapshot_hist
    #         where business_dt = '{tw_mon[9]} 00:00:00.0'
    #     """)
    #     df3 = df1.join(df2, (df1.cust_key == df2.orig_cust_key) & (df1.cust_seq == df2.orig_cust_seq), "left")
    #     return df3.drop("orig_cust_key", "orig_cust_seq", "cust_seq", "tax_id", "web_banking_nbr", "cust_id", "cust_name")


    # ==========================================================================================================
    # BUILDER 12: customer attributes (tenure, product counts)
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

    # old version: product counts written out per boundary
    # def customer_attribute(self, var):
    #     tw_mon = list(monthsix(var, "none").keys())
    #     df1 = self.bsb_customers(var)
    #     df2 = self.preprocess.customer(var)
    #     df3 = self.preprocess.customer_account()
    #     df4 = self.preprocess.account()
    #     df5 = df1.join(df2, ["cust_key", "cust_seq"], "left") \
    #         .join(df3, ["cust_key", "cust_seq"], "left") \
    #         .join(df4, "ar_id", "left")
    #     df5 = df5.withColumn("no_of_products_1", F.when((df4.open_dt < tw_mon[0]) & ((df4.close_dt > tw_mon[0]) | df4.close_dt.isNull()), 1).otherwise(0))
    #     df5 = df5.withColumn("no_of_products_2", F.when((df4.open_dt <= tw_mon[1]) & ((df4.close_dt > tw_mon[1]) | df4.close_dt.isNull()), 1).otherwise(0))
    #     df5 = df5.withColumn("no_of_products_3", F.when((df4.open_dt <= tw_mon[3]) & ((df4.close_dt > tw_mon[3]) | df4.close_dt.isNull()), 1).otherwise(0))
    #     df5 = df5.withColumn("no_of_products_4", F.when((df4.open_dt <= tw_mon[5]) & ((df4.close_dt > tw_mon[5]) | df4.close_dt.isNull()), 1).otherwise(0))
    #     df5 = df5.withColumn("no_of_products_5", F.when((df4.open_dt <= tw_mon[7]) & ((df4.close_dt > tw_mon[7]) | df4.close_dt.isNull()), 1).otherwise(0))
    #     df5 = df5.withColumn("no_of_products_6", F.when((df4.open_dt <= tw_mon[9]) & ((df4.close_dt > tw_mon[9]) | df4.close_dt.isNull()), 1).otherwise(0))
    #     df5 = df5.groupBy("cust_key").agg(
    #         F.round(F.datediff(F.lit(var), F.max("first_acct_open_dt")) / 365, 2).alias("relationship_age"),
    #         F.sum("no_of_products_1").alias("no_of_products_1"),
    #         F.sum("no_of_products_2").alias("no_of_products_2"),
    #         F.sum("no_of_products_3").alias("no_of_products_3"),
    #         F.sum("no_of_products_4").alias("no_of_products_4"),
    #         F.sum("no_of_products_5").alias("no_of_products_5"),
    #         F.sum("no_of_products_6").alias("no_of_products_6"),
    #         F.round(F.datediff(F.lit(var), F.max(df4.open_dt)) / 365, 2).alias("last_acct_open_dt"))
    #     return df5


    # ==========================================================================================================
    # retired builders
    # ==========================================================================================================
    """
    def customer_communication(self, var):
        # Email / statement preferences. Retired when the snapshot got email_contactability_ind and estmt_ind.
        tw_mon = list(monthsix(var, "none").keys())
        df1 = self.bsb_customers(var)
        df2 = self.spark.sql(f'''
            select cust_key,
                   cust_seq,
                   pref_channel_cd,
                   paperless_ind,
                   to_date(pref_update_dt) as pref_update_dt
            from synth_core.customer_comm_pref
            where to_date(pref_update_dt) <= '{tw_mon[11]}'
        ''')
        w = Window.partitionBy("cust_key", "cust_seq").orderBy(F.col("pref_update_dt").desc())
        df2 = df2.withColumn("rn", F.row_number().over(w)).filter("rn = 1").drop("rn")
        df3 = df1.join(df2, ["cust_key", "cust_seq"], "left") \\
            .select("cust_key",
                    F.when(F.col("pref_channel_cd") == "E", 1).otherwise(0).alias("email_pref"),
                    F.when(F.col("paperless_ind") == "Y", 1).otherwise(0).alias("paperless"),
                    F.datediff(F.lit(var), F.col("pref_update_dt")).alias("days_since_pref_change"))
        df3 = df3.groupBy("cust_key").agg(F.max("email_pref").alias("email_pref"),
                                          F.max("paperless").alias("paperless"),
                                          F.min("days_since_pref_change").alias("days_since_pref_change"))
        return df3.cache()

    def customer_branch_visits(self, var):
        # Branch visits from the teller sessions. Retired: teller_credit / teller_debit counts in deposit_txn carry the
        # same signal and the session table stopped loading in 2023.
        tw_mon = list(monthsix(var, "none").keys())
        df1 = self.cust_account_no(var)
        df2 = self.spark.sql(f'''
            select unq_id_in_src_sys,
                   to_date(session_ts) as visit_dt,
                   branch_id
            from synth_raw_dep.teller_session_h
            where session_ts >= '{tw_mon[0]}'
            and session_ts < date_add('{tw_mon[11]}', 1)
        ''')
        df3 = df1.join(df2, df1.ar_unq_id_in_src_sys == df2.unq_id_in_src_sys, "left") \\
            .groupBy("cust_key") \\
            .agg(F.countDistinct("visit_dt").alias("branch_visit_days"),
                 F.countDistinct("branch_id").alias("branches_visited"))
        return df3.cache()
    """


if __name__ == "__main__":
    n = features()
    df = n.bsb_customers("2025-01-01")
    print(df.count())
    df.show(5)
