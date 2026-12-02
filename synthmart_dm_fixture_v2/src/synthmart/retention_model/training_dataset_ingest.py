from synthmart.retention_model.features import *
from synthmart.retention_model.delta_features import create_delta_features
from synthmart.retention_model.Utils.Impute import impute
from synthmart.retention_model.Utils.Session_init import session_init
from synthmart.retention_model.spark_model_config import spark_model_config

# copy of training_dataset.py used for the ingest runs (repartition instead of coalesce, label / union extracts
# written next to the stage outputs for the data science sandbox)

logging.basicConfig(level=logging.INFO)


class training_set:
    """(ingest copy) Training data in five stages, every stage writes parquet under /tables/<mart>/RETAIN/:

    1. feature_trainingset      FD_RET_<date>/<dt>.parquet
    2. delta_features_trainingset FD_RET_ADDEDDELTA_<date>/<dt>.parquet
    3. Impute_trainingset       FD_RET_IMPUTED_<date>/<dt>.parquet
    4. featureset_sampling      FD_RET_IMPUTED_sample_<date>/<dt>.parquet
    5. trainmodel_sampling      FD_RET_IMPUTED_validation_<date>/valid_10.parquet
                                FD_RET_IMPUTED_model_dataset_<date>/model_dataset.parquet
       train_test_split         FD_RET_IMPUTED_model_dataset_<date>/train.parquet, test.parquet
    """

    def __init__(self):

        self.instance = spark_model_config()

        # six month-start dates, newest first
        self.dates = self.instance.new_dates

        self.columns = self.instance.training_columns

        self.data_mart_name = self.instance.data_mart_name

        self.spark = session_init()

        self.logger = logging.getLogger(__name__)

    def _path(self, folder, date, name):
        return "/tables/" + self.data_mart_name + "/RETAIN/" + folder + "_" + str(date) + "/" + str(name) + ".parquet"

    # ----------------------------------------------------------------------------------------------------------
    # stage 1
    # ----------------------------------------------------------------------------------------------------------
    def feature_trainingset(self, date):
        """Builds the 13 feature frames for every training date and writes one parquet per date.

        Args:
            date (str): training run date (folder suffix and load_date)

        Returns:
            None
        """
        n = features(self.spark)

        featnames = [f for f in dir(n) if f.startswith("customer_") or f.startswith("bsb_")]  

        methods = [("df1", "bsb_customers"),
                   ("df2", "customer_address_change"),
                   ("df3", "customer_callcount"),
                   ("df4", "customer_dep_sav_tm_attr"),
                   ("df5", "customer_digital"),
                   ("df6", "customer_dpst_trans"),
                   ("df7", "customer_loan_balances"),
                   ("df8", "customer_merchant"),
                   ("df9", "customer_otherattribute"),
                   ("df10", "customer_revenue"),
                   ("df11", "customer_snapshotattribute"),
                   ("df12", "customer_attribute"),
                   ("df13", "customer_lastcr")]

        for dt in self.dates:

            start_time = time.time()
            print("################ " + str(dt) + " ################")

            frames = {}
            for name, method in methods:
                t0 = time.time()
                df = getattr(n, method)(dt)
                df.cache()
                cnt = df.count()
                print(name, method, cnt, round(time.time() - t0, 1))
                df.printSchema()
                frames[name] = df

            final = frames["df1"]
            for name in ["df2", "df3", "df4", "df5", "df6", "df7", "df8", "df9", "df10", "df11", "df12", "df13"]:
                final = final.join(frames[name], "cust_key", "inner")

            final = final.withColumn("period", F.lit(dt))
            final = final.select(self.columns)
            final = final.withColumn("load_date", F.lit(date))

            final.cache()
            print(final.count())

            # Coalesce to reduce small files on HDFS write
            final.repartition(20).write.mode("overwrite").parquet(self._path("FD_RET", date, dt))

            print("written " + str(dt) + " in " + str(round(time.time() - start_time, 1)))

            # extra extract for the sandbox: keys and label only
            labels = final.select("cust_key", "period", "load_date", "target_label", "avg_bck", "avg_fwd", "per_dec")
            labels.repartition(1).write.mode("overwrite").parquet(self._path("FD_RET_LABELS", date, dt))

            final.unpersist()
            for df in frames.values():
                df.unpersist()
            for df in n._cache.values():
                df.unpersist()
            n._cache.clear()
            n.preprocess._cache.clear()

        return None

    # first version: explicit calls, one date per run (dates passed by hand from the notebook)
    # def feature_trainingset(self, date):
    #     n = features(self.spark)
    #     for dt in self.dates:
    #         df1 = n.bsb_customers(dt)
    #         df2 = n.customer_address_change(dt)
    #         df3 = n.customer_callcount(dt)
    #         df4 = n.customer_dep_sav_tm_attr(dt)
    #         df5 = n.customer_digital(dt)
    #         df6 = n.customer_dpst_trans(dt)
    #         df7 = n.customer_loan_balances(dt)
    #         df8 = n.customer_merchant(dt)
    #         df9 = n.customer_otherattribute(dt)
    #         df10 = n.customer_revenue(dt)
    #         df11 = n.customer_snapshotattribute(dt)
    #         df12 = n.customer_attribute(dt)
    #         df13 = n.customer_lastcr(dt)
    #         final = df1.join(df2, "cust_key", "inner") \
    #             .join(df3, "cust_key", "inner") \
    #             .join(df4, "cust_key", "inner") \
    #             .join(df5, "cust_key", "inner") \
    #             .join(df6, "cust_key", "inner") \
    #             .join(df7, "cust_key", "inner") \
    #             .join(df8, "cust_key", "inner") \
    #             .join(df9, "cust_key", "inner") \
    #             .join(df10, "cust_key", "inner") \
    #             .join(df11, "cust_key", "inner") \
    #             .join(df12, "cust_key", "inner") \
    #             .join(df13, "cust_key", "inner")
    #         final = final.withColumn("period", F.lit(dt)).select(self.columns)
    #         final = final.withColumn("load_date", F.lit(date))
    #         print(final.count())
    #         final.write.mode("overwrite").parquet(
    #             "/tables/" + self.data_mart_name + "/RETAIN/FD_RET_" + str(date) + "/" + str(dt) + ".parquet")
    #         # executors ran out of memory on the 3rd date: cache never released
    #         # n._cache = {}

    def rerun_single_date(self, date, dt):
        """Rebuilds stage 1 for one date only (after a failed run), same output path as feature_trainingset."""
        keep = self.dates
        self.dates = [dt]
        try:
            self.feature_trainingset(date)
            self.delta_features_trainingset(date)
            self.Impute_trainingset(date)
        finally:
            self.dates = keep
        print("rerun done for " + str(dt))
        return None

    # ----------------------------------------------------------------------------------------------------------
    # stage 2 / 3
    # ----------------------------------------------------------------------------------------------------------
    def delta_features_trainingset(self, date):

        for dt in self.dates:

            start_time = time.time()

            data = self.spark.read.parquet(self._path("FD_RET", date, dt))

            data = create_delta_features(data, dt)

            data.repartition(20).write.mode("overwrite").parquet(self._path("FD_RET_ADDEDDELTA", date, dt))

            print("delta " + str(dt) + " " + str(round(time.time() - start_time, 1)))

        return None

    def Impute_trainingset(self, date):

        for dt in self.dates:

            start_time = time.time()

            data = self.spark.read.parquet(self._path("FD_RET_ADDEDDELTA", date, dt))

            data = impute(data)

            data.repartition(20).write.mode("overwrite").parquet(self._path("FD_RET_IMPUTED", date, dt))

            print("impute " + str(dt) + " " + str(round(time.time() - start_time, 1)))

        return None

    def Impute_union(self, date):
        """All imputed dates in one parquet (sandbox feature exploration)."""
        all_df = None
        for dt in self.dates:
            df = self.spark.read.parquet(self._path("FD_RET_IMPUTED", date, dt))
            if all_df is None:
                all_df = df
            else:
                all_df = all_df.union(df)
        all_df.repartition(20).write.mode("overwrite").parquet(self._path("FD_RET_IMPUTED_ALL", date, "all"))
        return None

    # ----------------------------------------------------------------------------------------------------------
    # stage 4
    # ----------------------------------------------------------------------------------------------------------
    def featureset_sampling(self, date):
        """Down-samples label 0 to twice the label 1 rows per date; a customer only appears in one date window.

        Args:
            date (str): training run date

        Returns:
            None
        """
        # seed row: cust_key "2" from the first date, renamed with suffix _new, so the first anti-join has
        # something to join against
        common_df = self.spark.read.parquet(self._path("FD_RET_IMPUTED", date, self.dates[0]))
        common_df = common_df.filter(F.col("cust_key") == "2")
        common_df = common_df.select([F.col(c).alias(c + "_new") for c in common_df.columns])

        for dt in self.dates:

            data = self.spark.read.parquet(self._path("FD_RET_IMPUTED", date, dt))

            # anti-join: drop customers already sampled for a newer date
            data = data.join(common_df.select("cust_key_new"), data.cust_key == common_df.cust_key_new, "left") \
                .filter(F.col("cust_key_new").isNull()) \
                .drop("cust_key_new")

            label1 = data.groupBy("target_label").count().collect()[0][1]
            label0 = data.groupBy("target_label").count().collect()[1][1]
            print(dt, "label1", label1, "label0", label0)

            label0_sample = label1 * 2 / label0 
            print("label0_sample", label0_sample)

            sampled_0 = data.filter(F.col("target_label") == 0).sample(False, label0_sample, 42)
            sampled = sampled_0.union(data.filter(F.col("target_label") == 1))

            common_df = common_df.union(sampled)

            sampled.repartition(20).write.mode("overwrite").parquet(self._path("FD_RET_IMPUTED_sample", date, dt))

        return None

    # older sampling: fixed 5 percent of label 0, customers could appear in several windows
    # def featureset_sampling(self, date):
    #     for dt in self.dates:
    #         data = self.spark.read.parquet(self._path("FD_RET_IMPUTED", date, dt))
    #         sampled_0 = data.filter(F.col("target_label") == 0).sample(False, 0.05, 42)
    #         sampled = sampled_0.union(data.filter(F.col("target_label") == 1))
    #         sampled.write.mode("overwrite").parquet(self._path("FD_RET_IMPUTED_sample", date, dt))

    # ----------------------------------------------------------------------------------------------------------
    # stage 5
    # ----------------------------------------------------------------------------------------------------------
    def trainmodel_sampling(self, date):
        """Union of the samples, 10 percent validation hold-out per label, model data set without the hold-out."""

        common_df = None
        for dt in self.dates:
            df = self.spark.read.parquet(self._path("FD_RET_IMPUTED_sample", date, dt))
            if common_df is None:
                common_df = df
            else:
                common_df = common_df.union(df)

        # seed row
        common_df = common_df.filter(F.col("cust_key") != "2")

        valid_1 = common_df.filter(F.col("target_label") == 1).sample(False, 0.1, 42)
        valid_0 = common_df.filter(F.col("target_label") == 0).sample(False, 0.1, 42)
        valid = valid_1.union(valid_0)

        valid.repartition(20).write.mode("overwrite").parquet(self._path("FD_RET_IMPUTED_validation", date, "valid_10"))

        valid = self.spark.read.parquet(self._path("FD_RET_IMPUTED_validation", date, "valid_10"))
        valid_keys = valid.select(F.col("cust_key").alias("cust_key_valid"))

        model_set = common_df.join(valid_keys, common_df.cust_key == valid_keys.cust_key_valid, "left") \
            .filter(F.col("cust_key_valid").isNull()) \
            .drop("cust_key_valid")

        print(model_set.groupBy("target_label").count().collect())
        print(valid.groupBy("target_label").count().collect())  

        model_set.repartition(20).write.mode("overwrite").parquet(
            self._path("FD_RET_IMPUTED_model_dataset", date, "model_dataset"))

        return None

    def train_test_split(self, date):
        """All label 1 rows, half of the label 0 rows, 80 / 20 split (seed 42)."""

        data = self.spark.read.parquet(self._path("FD_RET_IMPUTED_model_dataset", date, "model_dataset"))

        df1 = data.filter(F.col("target_label") == 1)
        df2 = data.filter(F.col("target_label") == 0).sample(False, 0.5, 42)

        df = df1.union(df2)
        df = df.withColumnRenamed("target_label", "label")

        train, test = df.randomSplit([0.8, 0.2], seed=42)

        print("train", train.count(), "test", test.count())

        train.repartition(20).write.mode("overwrite").parquet(self._path("FD_RET_IMPUTED_model_dataset", date, "train"))
        test.repartition(20).write.mode("overwrite").parquet(self._path("FD_RET_IMPUTED_model_dataset", date, "test"))

        train.select("cust_key", "period", "label").repartition(1).write.mode("overwrite").option("header", "true") \
            .csv("/tables/" + self.data_mart_name + "/RETAIN/FD_RET_IMPUTED_model_dataset_" + str(date) + "/train_keys.csv")
        test.select("cust_key", "period", "label").repartition(1).write.mode("overwrite").option("header", "true") \
            .csv("/tables/" + self.data_mart_name + "/RETAIN/FD_RET_IMPUTED_model_dataset_" + str(date) + "/test_keys.csv")

        return None

    # def train_test_split(self, date):
    #     data = self.spark.read.parquet(self._path("FD_RET_IMPUTED_model_dataset", date, "model_dataset"))
    #     data = data.withColumnRenamed("target_label", "label")
    #     train, test = data.randomSplit([0.7, 0.3], seed=42)
    #     train.write.mode("overwrite").parquet(self._path("FD_RET_IMPUTED_model_dataset", date, "train"))
    #     test.write.mode("overwrite").parquet(self._path("FD_RET_IMPUTED_model_dataset", date, "test"))

    def label_distribution(self, date, stage="FD_RET_IMPUTED"):
        """Label counts per date for a stage (debug)."""
        for dt in self.dates:
            data = self.spark.read.parquet(self._path(stage, date, dt))
            print(dt, data.groupBy("target_label").count().collect())
        return None


if __name__ == "__main__":

    date = "2025-01-01"

    t = training_set()

    start_time = time.time()
    t.feature_trainingset(date)
    print("feature_trainingset " + str(time.time() - start_time))

    t.delta_features_trainingset(date)
    print("delta_features_trainingset " + str(time.time() - start_time))

    t.Impute_trainingset(date)
    print("Impute_trainingset " + str(time.time() - start_time))

    t.Impute_union(date)
    print("Impute_union " + str(time.time() - start_time))

    t.featureset_sampling(date)
    print("featureset_sampling " + str(time.time() - start_time))

    t.trainmodel_sampling(date)
    print("trainmodel_sampling " + str(time.time() - start_time))

    t.train_test_split(date)
    print("train_test_split " + str(time.time() - start_time))

    # then: hyperparameter_tuning.HPT().hyperparamtuning(date, "rfc")
    #       model_training.model().modeling(data_mart_name, date, model_date, "rfc")
    #       loadtraindata2table.py
