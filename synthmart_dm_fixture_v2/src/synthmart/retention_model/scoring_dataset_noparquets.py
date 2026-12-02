from synthmart.retention_model.features import *
from synthmart.retention_model.delta_features import create_delta_features
from synthmart.retention_model.Utils.Impute import impute
from synthmart.retention_model.spark_model_config import spark_model_config


class scoring_dataset:
    """In-memory scoring set (no intermediate parquet). This is the version model_scoring_rfc_shap uses;
    scoring_dataset.scoring_set is the older one that writes every stage to HDFS."""

    def __init__(self, spark=None):

        self.instance = spark_model_config()
        self.columns = self.instance.scoring_columns
        self.data_mart_name = self.instance.data_mart_name

        if spark is None:
            spark = SparkSession.builder.getOrCreate()
        self.spark = spark

        self.logger = logging.getLogger(__name__)

    def feature_scoringset(self, date):
        """Builds the 13 feature frames for date, joins them, adds the delta features and imputes.

        Args:
            date (str): score date yyyy-mm-dd (last day of the previous month)

        Returns:
            DataFrame: imputed scoring set (scoring_columns + load_date + delta features)
        """
        dt = date
        n = features(self.spark)
        start_time = time.time()

        df1 = n.bsb_customers(dt)
        print("df1 bsb_customers " + str(round(time.time() - start_time, 1)))

        df2 = n.customer_address_change(dt)
        print("df2 customer_address_change " + str(round(time.time() - start_time, 1)))

        df3 = n.customer_callcount(dt)
        print("df3 customer_callcount " + str(round(time.time() - start_time, 1)))

        df4 = n.customer_dep_sav_tm_attr(dt)
        print("df4 customer_dep_sav_tm_attr " + str(round(time.time() - start_time, 1)))

        df5 = n.customer_digital(dt)
        print("df5 customer_digital " + str(round(time.time() - start_time, 1)))

        df6 = n.customer_dpst_trans(dt)
        print("df6 customer_dpst_trans " + str(round(time.time() - start_time, 1)))

        df7 = n.customer_loan_balances(dt)
        print("df7 customer_loan_balances " + str(round(time.time() - start_time, 1)))

        df8 = n.customer_merchant(dt)
        print("df8 customer_merchant " + str(round(time.time() - start_time, 1)))

        df9 = n.customer_otherattribute(dt)
        print("df9 customer_otherattribute " + str(round(time.time() - start_time, 1)))

        df10 = n.customer_revenue(dt, purpose="scoring")
        print("df10 customer_revenue " + str(round(time.time() - start_time, 1)))

        df11 = n.customer_snapshotattribute(dt)
        print("df11 customer_snapshotattribute " + str(round(time.time() - start_time, 1)))

        df12 = n.customer_attribute(dt)
        print("df12 customer_attribute " + str(round(time.time() - start_time, 1)))

        df13 = n.customer_lastcr(dt)
        print("df13 customer_lastcr " + str(round(time.time() - start_time, 1)))

        # inner joins: a customer missing from any frame drops out; df13 can have several rows per customer
        final = df1
        for df in [df2, df3, df4, df5, df6, df7, df8, df9, df10, df11, df12, df13]:
            final = final.join(df, "cust_key", "inner")

        final = final.withColumn("period", F.lit(dt))
        final = final.select(self.columns)
        final = final.withColumn("load_date", F.lit(dt))
        print("final " + str(len(final.columns)) + " columns")

        # the column list must match spark_model_config.scoring_columns (500 names) + load_date
        missing = [c for c in self.columns if c not in final.columns]
        if missing:
            print("missing columns: " + str(missing))

        # final.cache()
        # print(final.count())

        data = create_delta_features(final, dt)
        print("delta " + str(round(time.time() - start_time, 1)))

        score_data = impute(data)
        print("impute " + str(round(time.time() - start_time, 1)))

        self.logger.info("feature_scoringset done", round(time.time() - start_time, 1))

        return score_data

    # old loop version (same as training_dataset.feature_trainingset), replaced because the count() per frame
    # doubled the scoring run time
    # def feature_scoringset(self, date):
    #     n = features(self.spark)
    #     methods = [("df1", "bsb_customers"), ("df2", "customer_address_change"), ("df3", "customer_callcount"),
    #                ("df4", "customer_dep_sav_tm_attr"), ("df5", "customer_digital"),
    #                ("df6", "customer_dpst_trans"), ("df7", "customer_loan_balances"),
    #                ("df8", "customer_merchant"), ("df9", "customer_otherattribute"),
    #                ("df10", "customer_revenue"), ("df11", "customer_snapshotattribute"),
    #                ("df12", "customer_attribute"), ("df13", "customer_lastcr")]
    #     frames = []
    #     for name, method in methods:
    #         if method == "customer_revenue":
    #             df = getattr(n, method)(date, purpose="scoring")
    #         else:
    #             df = getattr(n, method)(date)
    #         df.cache()
    #         print(name, df.count())
    #         frames.append(df)
    #     final = frames[0]
    #     for df in frames[1:]:
    #         final = final.join(df, "cust_key", "inner")
    #     final = final.withColumn("period", F.lit(date)).select(self.columns)
    #     final = final.withColumn("load_date", F.lit(date))
    #     data = create_delta_features(final, date)
    #     return impute(data)

    def feature_counts(self, date):
        """Row count per builder (debug, run from the notebook when the scoring population looks off)."""
        n = features(self.spark)
        counts = {}
        counts["bsb_customers"] = n.bsb_customers(date).count()
        counts["customer_address_change"] = n.customer_address_change(date).count()
        counts["customer_callcount"] = n.customer_callcount(date).count()
        counts["customer_dep_sav_tm_attr"] = n.customer_dep_sav_tm_attr(date).count()
        counts["customer_digital"] = n.customer_digital(date).count()
        counts["customer_dpst_trans"] = n.customer_dpst_trans(date).count()
        counts["customer_loan_balances"] = n.customer_loan_balances(date).count()
        counts["customer_merchant"] = n.customer_merchant(date).count()
        counts["customer_otherattribute"] = n.customer_otherattribute(date).count()
        counts["customer_revenue"] = n.customer_revenue(date, purpose="scoring").count()
        counts["customer_snapshotattribute"] = n.customer_snapshotattribute(date).count()
        counts["customer_attribute"] = n.customer_attribute(date).count()
        counts["customer_lastcr"] = n.customer_lastcr(date).count()
        for k, v in counts.items():
            print(k, v)
        return counts

    def write_debug_copy(self, score_data, date):
        """Writes the in-memory scoring set to HDFS so it can be compared with the old scoring_set output."""
        path = "/tables/" + self.data_mart_name + "/RETAIN/FD_RET_SCORE_DEBUG_" + str(date) + ".parquet"
        # Coalesce to reduce small files on HDFS write
        score_data.coalesce(10).write.mode("overwrite").parquet(path)
        print("written " + path)
        return path


if __name__ == "__main__":
    s = scoring_dataset()
    data = s.feature_scoringset("2025-01-01")
    data.printSchema()
    print(data.count())
