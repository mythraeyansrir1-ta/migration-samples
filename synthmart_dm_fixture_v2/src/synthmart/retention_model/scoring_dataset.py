from synthmart.retention_model.features import *
from synthmart.retention_model.delta_features import create_delta_features
from synthmart.retention_model.Utils.Impute import impute
from synthmart.retention_model.spark_model_config import spark_model_config


# Older scoring set: every stage is written to HDFS and read back.
#   FD_RET_SCORE_<date>/<date>.parquet             joined features (scoring_columns + load_date)
#   FD_RET_SCORE_ADDEDDELTA_<date>/<date>.parquet  + delta features
#   FD_RET_SCORE_IMPUTED_<date>/<date>.parquet     imputed
# model_scoring_rfc_shap uses scoring_dataset_noparquets.scoring_dataset instead (same logic, in memory).


class scoring_set:

    def __init__(self):

        self.instance = spark_model_config()

        self.columns = self.instance.scoring_columns

        self.data_mart_name = self.instance.data_mart_name

        self.spark = SparkSession.builder.getOrCreate()

    def feature_scoringset(self, date):

        dt = date
        n = features(self.spark)
        start_time = time.time()

        df1 = n.bsb_customers(dt)
        print(df1.count())
        df2 = n.customer_address_change(dt)
        print(df2.count())
        df3 = n.customer_callcount(dt)
        print(df3.count())
        df4 = n.customer_dep_sav_tm_attr(dt)
        print(df4.count())
        df5 = n.customer_digital(dt)
        print(df5.count())
        df6 = n.customer_dpst_trans(dt)
        print(df6.count())
        df7 = n.customer_loan_balances(dt)
        print(df7.count())
        df8 = n.customer_merchant(dt)
        print(df8.count())
        df9 = n.customer_otherattribute(dt)
        print(df9.count())
        df10 = n.customer_revenue(dt, purpose="scoring")
        print(df10.count())
        df11 = n.customer_snapshotattribute(dt)
        print(df11.count())
        df12 = n.customer_attribute(dt)
        print(df12.count())
        df13 = n.customer_lastcr(dt)
        print(df13.count())

        print("features built " + str(time.time() - start_time))

        final = df1
        for df in [df2, df3, df4, df5, df6, df7, df8, df9, df10, df11, df12, df13]:
            final = final.join(df, "cust_key", "inner")

        final = final.withColumn("period", F.lit(dt))
        final = final.select(self.columns)
        final = final.withColumn("load_date", F.lit(dt))

        final.cache()
        print(final.count())

        # Coalesce to reduce small files on HDFS write
        # final.repartition(200).write.mode("overwrite").parquet(...)  # 200 files per date, too many
        final.coalesce(10).write.mode("overwrite").parquet(
            "/tables/" + self.data_mart_name + "/RETAIN/FD_RET_SCORE_" + str(date) + "/" + str(dt) + ".parquet")

        print("feature_scoringset " + str(time.time() - start_time))

        final.unpersist()

        return None

    def delta_features_scoringset(self, date):

        dt = date
        start_time = time.time()

        data = self.spark.read.parquet(
            "/tables/" + self.data_mart_name + "/RETAIN/FD_RET_SCORE_" + str(date) + "/" + str(dt) + ".parquet")

        data = create_delta_features(data, dt)

        data.coalesce(10).write.mode("overwrite").parquet(
            "/tables/" + self.data_mart_name + "/RETAIN/FD_RET_SCORE_ADDEDDELTA_" + str(date) + "/" + str(dt) + ".parquet")

        print("delta_features_scoringset " + str(time.time() - start_time))

        return None

    def Impute_scoringset(self, date):

        dt = date
        start_time = time.time()

        data = self.spark.read.parquet(
            "/tables/" + self.data_mart_name + "/RETAIN/FD_RET_SCORE_ADDEDDELTA_" + str(date) + "/" + str(dt) + ".parquet")

        data = impute(data)

        data.coalesce(10).write.mode("overwrite").parquet(
            "/tables/" + self.data_mart_name + "/RETAIN/FD_RET_SCORE_IMPUTED_" + str(date) + "/" + str(dt) + ".parquet")

        print("Impute_scoringset " + str(time.time() - start_time))

        return None

    def get_scoring_set(self, date):

        self.feature_scoringset(date)
        self.delta_features_scoringset(date)
        self.Impute_scoringset(date)

        score_data = self.spark.read.parquet(
            "/tables/" + self.data_mart_name + "/RETAIN/FD_RET_SCORE_IMPUTED_" + str(date) + "/" + str(date) + ".parquet")

        return score_data


    def read_stage(self, date, stage="IMPUTED"):
        """Reads back one of the intermediate scoring parquets ("", "ADDEDDELTA", "IMPUTED")."""
        if stage:
            folder = "FD_RET_SCORE_" + stage + "_" + str(date)
        else:
            folder = "FD_RET_SCORE_" + str(date)
        path = "/tables/" + self.data_mart_name + "/RETAIN/" + folder + "/" + str(date) + ".parquet"
        print("reading " + path)
        return self.spark.read.parquet(path)


# def get_scoring_set(date):
#     s = scoring_set()
#     s.feature_scoringset(date)
#     s.delta_features_scoringset(date)
#     s.Impute_scoringset(date)
#     return s.spark.read.parquet("/tables/SYNTH_MART/RETAIN/FD_RET_SCORE_IMPUTED_" + date + "/" + date + ".parquet")


if __name__ == "__main__":
    s = scoring_set()
    df = s.get_scoring_set("2023-05-31")
    print(df.count())
