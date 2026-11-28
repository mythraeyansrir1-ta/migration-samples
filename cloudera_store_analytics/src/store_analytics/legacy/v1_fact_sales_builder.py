"""
v1 store-sales fact builder (2.x, POS channel only).

The first SparkJob version of the sales fact, before engineering/core/fact_sales_builder.py
(release 3.0) unified POS and e-commerce lines, moved discount allocation to the remainder rule
and switched the SKU lookup to SCD2 as-of joins.  It is kept because Finance re-runs it for
FY2021 restatements: the 2021 period closes were signed off on these numbers, and the store
currency still came from the ERP store master instead of dim_store at the time.

Not registered in jobs/step_registry.py.  Manual run only, and only into a scratch environment
or with the explicit approval of the data owner -- it overwrites synth_core.fact_sales_line
partitions written by the current builder::

    spark-submit ... -m store_analytics.legacy.v1_fact_sales_builder --run-date 2021-11-27 \\
        --param restatement_ticket=FIN-4412

Known differences to the current builder (docs/known_defects_and_legacy.md):
  * POS only, e-commerce lines are not loaded;
  * the transaction discount is allocated pro rata without the remainder fix-up (cent drift);
  * product attributes from the *current* dim_product row, not as of the sale;
  * FX rate of the business date for every line, no carry-forward for missing days.
"""
from pyspark.sql import Window
from pyspark.sql import functions as F

from store_analytics.common.constants import STATUS_SKIPPED, UNKNOWN_SK
from store_analytics.common.job_base import SparkJob
from store_analytics.common.table_registry import Tables

NAMENODE = "hdfs://nameservice1"
CHECKPOINT_DIR = NAMENODE + "/data/synthmart/checkpoints/build_fact_sales_v1"
ERP_JDBC_URL = "jdbc:sqlserver://erp-db.synthmart.example:1433;databaseName=ERP_PROD"
ERP_DRIVER = "com.microsoft.sqlserver.jdbc.SQLServerDriver"

# 2021 tax table (business.tax_rates replaced it in 3.0)
V1_TAX_RATES = {"R01": 0.0650, "R02": 0.0700, "R03": 0.0825, "R04": 0.0600, "ONL": 0.0725}
V1_CANADA_TAX_RATE = 0.13
V1_TAX_EXEMPT_CODES = ("FOOD", "EXEMPT", "RX")
SOURCE_SYSTEM = "POS_STORELINE"

FACT_COLUMNS = (
    "sales_line_id", "txn_id", "line_nbr", "channel", "store_sk", "store_id", "product_sk", "sku_id",
    "customer_sk", "loyalty_id", "date_sk", "sale_ts", "qty", "unit_price", "gross_amt", "line_discount_amt",
    "allocated_txn_discount_amt", "net_amt", "tax_amt", "unit_cost", "cost_amt", "margin_amt", "promo_id",
    "promo_sk", "currency_cd", "fx_rate_to_usd", "net_amt_usd", "is_return", "is_late_arrival", "source_system",
    "load_ts", "sale_dt",
)


class V1FactSalesBuildJob(SparkJob):
    """POS sales lines -> synth_core.fact_sales_line, 2021 business rules."""

    job_name = "build_fact_sales_v1"
    pipeline = "daily_sales"
    input_tables = (Tables.STG_POS_TRANSACTIONS, Tables.STG_POS_LINE_ITEMS, Tables.DIM_PRODUCT, Tables.DIM_STORE,
                    Tables.DIM_DATE, Tables.DIM_CUSTOMER, Tables.DIM_PROMOTION, Tables.STG_FX_RATES)
    output_tables = (Tables.FACT_SALES_LINE,)
    input_sources = ("jdbc:erp/dbo.store_master",)
    spark_profile = "large"

    # ------------------------------------------------------------------------------------
    def pre_checks(self):
        super(V1FactSalesBuildJob, self).pre_checks()
        if not self.param("restatement_ticket"):
            self.logger.warning("No --param restatement_ticket given; this job overwrites fact_sales_line partitions")
        self.spark.sparkContext.setCheckpointDir(CHECKPOINT_DIR)

    def load_store_master(self):
        """Store currency and region from the ERP store master, as the 2021 closes used them."""
        erp = (self.spark.read.format("jdbc")
               .option("url", ERP_JDBC_URL)
               .option("driver", ERP_DRIVER)
               .option("dbtable", "(SELECT store_id, region_cd, currency_cd, store_status FROM dbo.store_master) s")
               .option("user", "svc_erp_reader")
               .option("password", "CHANGE_ME")
               .option("fetchsize", "5000")
               .load())
        return (erp.where(F.col("store_status") != "X")
                   .select(F.upper(F.trim("store_id")).alias("store_id"),
                           F.upper(F.trim("region_cd")).alias("erp_region_cd"),
                           F.upper(F.trim("currency_cd")).alias("erp_currency_cd")))

    def load_lines(self):
        business_dt = self.run_date_str
        headers = (self.read_table(Tables.STG_POS_TRANSACTIONS, self.partition_filter("business_dt", business_dt))
                   .where(F.col("txn_type").isin("SALE", "RETURN"))
                   .where(F.col("dup_count") <= 1)
                   .select("txn_id", "store_id", "txn_ts", "loyalty_id", "txn_type", "discount_amt", "currency_cd",
                           "source_system", "ingest_dt", "business_dt"))
        lines = (self.read_table(Tables.STG_POS_LINE_ITEMS, self.partition_filter("business_dt", business_dt))
                 .select("txn_id", "line_nbr", "sku_id", "qty", "unit_price", "ext_price", "line_discount_amt",
                         "promo_id", "tax_code", "return_flag"))
        joined = lines.join(headers, "txn_id", "inner")
        orphans = lines.join(headers, "txn_id", "left_anti").count()
        if orphans:
            self.logger.warning("%d POS line(s) without a header on %s are not loaded", orphans, business_dt)
            self.add_metric("orphan_lines", orphans)
        return joined

    def allocate_discount(self, lines):
        """Pro-rata share of the header discount by extended price (no remainder fix-up in v1)."""
        txn = Window.partitionBy("txn_id")
        line_total = F.sum(F.abs(F.col("ext_price"))).over(txn)
        share = F.when(line_total > 0, F.abs(F.col("ext_price")) / line_total).otherwise(F.lit(0.0))
        return lines.withColumn("allocated_txn_discount_amt",
                                F.round(F.coalesce(F.col("discount_amt"), F.lit(0)) * share, 2).cast("decimal(18,2)"))

    def attach_fx(self, lines):
        """Rate to USD of the business date for each line's currency."""
        fx_today = (self.read_table(Tables.STG_FX_RATES, self.partition_filter("rate_dt", self.run_date_str))
                    .where(F.col("to_currency_cd") == "USD")
                    .select(F.col("from_currency_cd").alias("fx_from"), F.col("rate").alias("fx_rate")))
        self.spark.conf.set("spark.sql.crossJoin.enabled", "true")
        with_fx = lines.join(fx_today)
        matched = with_fx.where(F.col("fx_from") == F.col("currency_cd")).drop("fx_from")
        usd_lines = lines.where(F.col("currency_cd") == "USD").withColumn("fx_rate", F.lit(1.0).cast("decimal(18,8)"))
        return matched.where(F.col("currency_cd") != "USD").unionByName(usd_lines)

    def attach_dimensions(self, lines):
        stores = self.read_table(Tables.DIM_STORE).select("store_sk", "store_id", "region_cd",
                                                           F.col("currency_cd").alias("dim_currency_cd"))
        erp = self.load_store_master()
        products = (self.read_table(Tables.DIM_PRODUCT).where(F.col("is_current"))
                    .select("product_sk", "sku_id", "unit_cost"))
        customers = (self.read_table(Tables.DIM_CUSTOMER).where(F.col("is_current") & ~F.col("is_deleted"))
                     .select("customer_sk", "loyalty_id"))
        dates = self.read_table(Tables.DIM_DATE).select("date_sk", F.col("calendar_date").cast("string")
                                                        .alias("business_dt"))
        promos = self.read_table(Tables.DIM_PROMOTION).select("promo_sk", "promo_id")
        enriched = (lines.join(F.broadcast(stores), "store_id", "left")
                    .join(F.broadcast(erp), "store_id", "left")
                    .join(products, "sku_id", "left")
                    .join(customers, "loyalty_id", "left")
                    .join(F.broadcast(dates), "business_dt", "left")
                    .join(F.broadcast(promos), "promo_id", "left"))
        # the ERP master won over the POS header in 2021; dim_store only as the last resort
        return (enriched
                .withColumn("currency_cd", F.coalesce("erp_currency_cd", "currency_cd", "dim_currency_cd",
                                                      F.lit("USD")))
                .withColumn("region_cd", F.coalesce("erp_region_cd", "region_cd")))

    @staticmethod
    def compute_amounts(lines):
        sign = F.when(F.col("return_flag") | (F.col("txn_type") == "RETURN"), F.lit(-1)).otherwise(F.lit(1))
        qty = F.abs(F.col("qty")) * sign
        gross = F.round(F.abs(F.col("unit_price") * F.col("qty")) * sign, 2)
        net = gross - F.coalesce(F.col("line_discount_amt"), F.lit(0)) * sign - \
            F.coalesce(F.col("allocated_txn_discount_amt"), F.lit(0)) * sign
        tax_rate = F.when(F.col("tax_code").isin(*V1_TAX_EXEMPT_CODES), F.lit(0.0))
        tax_rate = tax_rate.when(F.col("currency_cd") == "CAD", F.lit(V1_CANADA_TAX_RATE))
        for region_cd, rate in sorted(V1_TAX_RATES.items()):
            tax_rate = tax_rate.when(F.col("region_cd") == region_cd, F.lit(rate))
        tax_rate = tax_rate.otherwise(F.lit(V1_TAX_RATES["ONL"]))
        return (lines
                .withColumn("qty", qty.cast("int"))
                .withColumn("gross_amt", gross.cast("decimal(18,2)"))
                .withColumn("net_amt", F.round(net, 2).cast("decimal(18,2)"))
                .withColumn("tax_amt", F.round(F.col("net_amt") * tax_rate, 2).cast("decimal(18,2)"))
                .withColumn("cost_amt", F.round(F.coalesce(F.col("unit_cost"), F.lit(0)) * F.col("qty"), 2)
                            .cast("decimal(18,2)"))
                .withColumn("margin_amt", (F.col("net_amt") - F.col("cost_amt")).cast("decimal(18,2)"))
                .withColumn("net_amt_usd", F.round(F.col("net_amt") * F.coalesce(F.col("fx_rate"), F.lit(1.0)), 2)
                            .cast("decimal(18,2)"))
                .withColumn("is_return", F.col("return_flag") | (F.col("txn_type") == "RETURN")))

    def shape(self, lines):
        late = F.col("ingest_dt") > F.col("business_dt")
        shaped = (lines
                  .withColumn("sales_line_id", F.concat_ws("-", F.lit("POS"), F.col("txn_id"),
                                                           F.lpad(F.col("line_nbr").cast("string"), 3, "0")))
                  .withColumn("channel", F.lit("STORE"))
                  .withColumn("store_sk", F.coalesce("store_sk", F.lit(UNKNOWN_SK)).cast("bigint"))
                  .withColumn("product_sk", F.coalesce("product_sk", F.lit(UNKNOWN_SK)).cast("bigint"))
                  .withColumn("customer_sk", F.when(F.col("loyalty_id").isNull(), F.lit(UNKNOWN_SK))
                              .otherwise(F.coalesce("customer_sk", F.lit(UNKNOWN_SK))).cast("bigint"))
                  .withColumn("promo_sk", F.when(F.col("promo_id").isNull(), F.lit(None))
                              .otherwise(F.coalesce("promo_sk", F.lit(UNKNOWN_SK))).cast("bigint"))
                  .withColumn("sale_ts", F.col("txn_ts"))
                  .withColumn("unit_price", F.col("unit_price").cast("decimal(18,2)"))
                  .withColumn("unit_cost", F.col("unit_cost").cast("decimal(18,4)"))
                  .withColumn("fx_rate_to_usd", F.col("fx_rate").cast("decimal(18,8)"))
                  .withColumn("is_late_arrival", late)
                  .withColumn("source_system", F.coalesce("source_system", F.lit(SOURCE_SYSTEM)))
                  .withColumn("load_ts", F.current_timestamp())
                  .withColumn("sale_dt", F.col("business_dt")))
        return shaped.select(*FACT_COLUMNS)

    def reconcile(self, facts):
        """Net sales per store against the POS header totals (2 % tolerance in v1)."""
        headers = (self.read_table(Tables.STG_POS_TRANSACTIONS, self.partition_filter("business_dt"))
                   .where(F.col("txn_type").isin("SALE", "RETURN"))
                   .groupBy("store_id")
                   .agg(F.sum(F.col("subtotal_amt") - F.col("discount_amt")).alias("pos_net")))
        fact_totals = facts.groupBy("store_id").agg(F.sum("net_amt").alias("fact_net"))
        diffs = (fact_totals.join(headers, "store_id", "full_outer")
                 .withColumn("diff_pct", F.abs(F.coalesce("fact_net", F.lit(0)) - F.coalesce("pos_net", F.lit(0)))
                             / F.greatest(F.abs(F.coalesce("pos_net", F.lit(0))), F.lit(1)) * 100)
                 .where(F.col("diff_pct") > 2.0)
                 .collect())
        for row in diffs[:20]:
            self.logger.warning("Store %s: fact net %s vs POS net %s (%.2f%%)", row["store_id"], row["fact_net"],
                                row["pos_net"], row["diff_pct"])
        return len(diffs)

    # ------------------------------------------------------------------------------------
    def execute(self):
        lines = self.load_lines()
        if not lines.take(1):
            return {"status": STATUS_SKIPPED, "skip_reason": "no POS lines for %s" % self.run_date_str}
        lines = self.allocate_discount(lines)
        lines = self.attach_dimensions(lines)
        lines = self.attach_fx(lines)
        facts = self.persist(self.shape(self.compute_amounts(lines)))
        facts = facts.checkpoint(eager=True)
        stats = facts.agg(F.count(F.lit(1)).alias("rows"), F.sum("net_amt_usd").alias("net_usd"),
                          F.sum(F.when(F.col("product_sk") == UNKNOWN_SK, 1).otherwise(0)).alias("unknown_sku"),
                          F.sum(F.when(F.col("fx_rate_to_usd").isNull(), 1).otherwise(0)).alias("missing_fx")
                          ).collect()[0]
        store_breaks = self.reconcile(facts)
        self.write_table(facts, Tables.FACT_SALES_LINE, mode="overwrite", partition_cols=["sale_dt"])
        return {
            "rows": int(stats["rows"]),
            "net_amt_usd": float(stats["net_usd"] or 0),
            "unknown_sku_lines": int(stats["unknown_sku"] or 0),
            "missing_fx_lines": int(stats["missing_fx"] or 0),
            "stores_out_of_tolerance": store_breaks,
            "restatement_ticket": self.param("restatement_ticket"),
        }


if __name__ == "__main__":
    import sys
    sys.exit(V1FactSalesBuildJob.main())
