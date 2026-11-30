import os
import pyspark.sql.functions as F
from pyspark.sql import DataFrame as DF, SparkSession

from synthmart.ml_model.Utils.dates import prior_period, to_period

# Creating variables
OUTCOME_WINDOW_MONTHS = 3
MIN_ACTIVE_BAL = 50.0       # below this the relationship is treated as closed
HOLDINGS_TBL = "SYNTH_CORE.core_product_holdings"


def _next_period(period, n):
    # prior_period with a negative step walks forward
    y, m = int(period[:4]), int(period[4:6])
    m += n
    while m > 12:
        y += 1
        m -= 12
    return "%04d%02d" % (y, m)


def active_customers(spark: SparkSession, period: str) -> DF:
    # customers holding at least one product at the observation month
    return spark.sql(f"""
        SELECT cust_id, sum(acct_cnt) AS acct_cnt_obs
        FROM {HOLDINGS_TBL}
        WHERE period = '{period}' AND holding_flag = 1
        GROUP BY cust_id
    """)


def outcome_balances(spark: SparkSession, period: str) -> DF:
    end_period = _next_period(period, OUTCOME_WINDOW_MONTHS)
    q = (
        "WITH bal AS ( "
        "  SELECT cust_id, period, sum(end_bal) AS tot_end_bal "
        "  FROM SYNTH_CORE.core_monthly_balances "
        "  WHERE period > '" + period + "' AND period <= '" + end_period + "' "
        "  GROUP BY cust_id, period ) "
        "SELECT cust_id, min(tot_end_bal) AS min_end_bal, max(period) AS last_period FROM bal GROUP BY cust_id"
    )
    return spark.sql(q)


def outcome_holdings(spark: SparkSession, period: str) -> DF:
    end_period = _next_period(period, OUTCOME_WINDOW_MONTHS)
    return (spark.table("SYNTH_CORE.core_product_holdings")
            .where(F.col("period") == end_period)
            .groupBy("cust_id")
            .agg(F.max("holding_flag").alias("still_holding")))


def build_labels(spark: SparkSession, run_date: str) -> DF:
    """attrition_flag = 1 when an active customer has no holdings, or balances under MIN_ACTIVE_BAL,
    within OUTCOME_WINDOW_MONTHS after the observation period."""
    period = to_period(run_date)
    base = active_customers(spark, period)
    bal = outcome_balances(spark, period)
    hold = outcome_holdings(spark, period)

    lbl = (base.join(bal, "cust_id", "left")
               .join(hold, "cust_id", "left")
               .withColumn("attrition_flag",
                           F.when(F.col("still_holding").isNull() | (F.col("still_holding") == 0), 1)
                            .when(F.col("min_end_bal") < MIN_ACTIVE_BAL, 1)
                            .otherwise(0).cast("tinyint"))
               .select("cust_id", "attrition_flag")
               .withColumn("period", F.lit(period)))
    lbl.cache()

    # Grabbing one row to check if any values exist
    if lbl.rdd.isEmpty():
        print("WARNING: no labels for", period, "- outcome window probably not complete yet")
    print("label rows", period, lbl.count())
    return lbl


def label_rate(df: DF) -> float:
    r = df.agg(F.avg("attrition_flag").alias("rate")).first()
    return float(r["rate"] or 0.0)


def label_rate_by_family(spark: SparkSession, lbl: DF, period: str) -> DF:
    # attrition rate by the product family held at observation (for the model doc)
    fam = (spark.table(HOLDINGS_TBL)
                .where((F.col("period") == period) & (F.col("holding_flag") == 1))
                .select("cust_id", "product_family").distinct())
    out = (lbl.join(fam, "cust_id", "inner")
              .groupBy("product_family")
              .agg(F.count(F.lit(1)).alias("cust_cnt"), F.avg("attrition_flag").alias("attr_rate"))
              .orderBy(F.col("attr_rate").desc()))
    out.show(20, False)
    return out


if __name__ == "__main__":
    from synthmart.ml_model.Utils.session_init import session_init
    spark = session_init()
    rd = os.getenv("SYNTH_RUN_DATE", "2025-04-27")
    out = build_labels(spark, rd)
    print("attrition rate:", label_rate(out))
    print("prior period check", prior_period(to_period(rd)))
    spark.stop()
