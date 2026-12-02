from synthmart.retention_model.features import *
from synthmart.retention_model.delta_features import create_delta_features
from synthmart.retention_model.utils import impute
from synthmart.retention_model.spark_model_config import spark_model_config


class _StageTimer:
    """Wall-clock per step of the scoring set. Plain Python: collect() hands back the list for the log line."""

    def __init__(self):
        self.t0 = time.time()
        self.steps = []

    def mark(self, name):
        self.steps.append((name, round(time.time() - self.t0, 1)))
        print(name + " " + str(self.steps[-1][1]))

    def collect(self):
        return list(self.steps)


class scoring_dataset:
    """Scoring set for one score date: five sibling builder frames inner joined on cust_key, delta features,
    imputation.

    Run time (300 GB / 50 vcpu, ~9 million customers):
        customer_dpst_trans   synth_feat.deposit_txn scan + shuffle         3 - 4 h
        customer_revenue      synth_core.account_fact_profit, 6 month-ends  1 - 2 h
        everything else                                                       ~30 min
    The two big frames are written to stage parquet as soon as they are built, so a failure later in the run
    (join, SHAP) restarts from the stage instead of rescanning ~80 billion rows.
    """

    def __init__(self, spark=None):

        self.instance = spark_model_config()
        self.columns = self.instance.scoring_columns
        self.data_mart_name = self.instance.data_mart_name

        if spark is None:
            spark = SparkSession.builder.getOrCreate()
        self.spark = spark

        self.logger = logging.getLogger(__name__)

    def _stage(self, df, path, reuse=True):
        """Writes df to path (parquet) and reads it back; reuses an existing stage when reuse is True."""
        if reuse:
            try:
                staged = self.spark.read.parquet(path)
                print("reusing stage " + path)
                return staged
            except Exception:  # AnalysisException: path does not exist
                pass
        # 400 files per stage, hashed on cust_key so the join in feature_scoringset does not shuffle it again
        df.repartition(400, "cust_key").write.mode("overwrite").parquet(path)
        print("staged " + path)
        return self.spark.read.parquet(path)

    def feature_scoringset(self, date, reuse_stage=True):
        """Builds the feature frames for date, joins them, adds the delta features and imputes.

        Args:
            date (str): score date yyyy-mm-dd (last day of the previous month)
            reuse_stage (bool): pick up the stage parquet of an earlier attempt for the same date

        Returns:
            DataFrame: imputed scoring set (scoring_columns + load_date + delta features)
        """
        dt = date
        n = features(self.spark)
        timer = _StageTimer()

        df1 = n.bsb_customers(dt)
        timer.mark("df1 bsb_customers")

        df2 = n.customer_attribute(dt)
        timer.mark("df2 customer_attribute")

        # big source 1
        df3 = self._stage(n.customer_dpst_trans(dt), self.instance.txn_stage_path + str(dt), reuse_stage)
        timer.mark("df3 customer_dpst_trans")

        # big source 2
        df4 = self._stage(n.customer_revenue(dt, purpose="scoring"), self.instance.rev_stage_path + str(dt),
                          reuse_stage)
        timer.mark("df4 customer_revenue")

        # sibling join of the two staged frames
        df5 = n.customer_txn_revenue_mix(dt, txn=df3, rev=df4)
        timer.mark("df5 customer_txn_revenue_mix")

        df6 = n.customer_snapshotattribute(dt)
        timer.mark("df6 customer_snapshotattribute")

        # inner joins: a customer missing from any frame drops out (customers with no deposit account are not
        # scored - by design, the model is for deposit relationships)
        final = df1
        for df in [df2, df3, df4, df5, df6]:
            final = final.join(df, "cust_key", "inner")

        final = final.withColumn("period", F.lit(dt))
        final = final.select(self.columns)
        final = final.withColumn("load_date", F.lit(dt))
        print("final " + str(len(final.columns)) + " columns")

        # the column list must match spark_model_config.scoring_columns (128 names) + load_date
        missing = [c for c in self.columns if c not in final.columns]
        if missing:
            print("missing columns: " + str(missing))

        # final.cache()
        # print(final.count())

        data = create_delta_features(final, dt)
        timer.mark("delta")

        score_data = impute(data)
        timer.mark("impute")

        self.logger.info("feature_scoringset steps %s", timer.collect())

        return score_data

    # old loop version, replaced because the count() per frame doubled the scoring run time
    # def feature_scoringset(self, date):
    #     n = features(self.spark)
    #     methods = ["bsb_customers", "customer_attribute", "customer_dpst_trans", "customer_revenue",
    #                "customer_snapshotattribute"]
    #     frames = []
    #     for method in methods:
    #         df = getattr(n, method)(date)
    #         df.cache()
    #         print(method, df.count())
    #         frames.append(df)
    #     final = frames[0]
    #     for df in frames[1:]:
    #         final = final.join(df, "cust_key", "inner")
    #     final = final.withColumn("period", F.lit(date)).select(self.columns)
    #     return impute(create_delta_features(final, date))

    def feature_counts(self, date):
        """Row count per builder (debug, run from the notebook when the scoring population looks off)."""
        n = features(self.spark)
        counts = {}
        counts["bsb_customers"] = n.bsb_customers(date).count()
        counts["customer_attribute"] = n.customer_attribute(date).count()
        counts["customer_dpst_trans"] = self.spark.read.parquet(self.instance.txn_stage_path + str(date)).count()
        counts["customer_revenue"] = self.spark.read.parquet(self.instance.rev_stage_path + str(date)).count()
        counts["customer_snapshotattribute"] = n.customer_snapshotattribute(date).count()
        for k, v in counts.items():
            print(k, v)
        return counts


if __name__ == "__main__":
    s = scoring_dataset()
    data = s.feature_scoringset("2025-07-31")
    data.printSchema()
    print(data.count())
