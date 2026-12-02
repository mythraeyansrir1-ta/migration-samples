"""Source-to-target reconciliation for the general ledger feed and core row counts.

Compares the Oracle ledger (system of record) with what landed in
SYNTH_RAW.raw_gl_balances, then records row counts for the main CORE tables.
Results go to SYNTH_AUDIT.aud_reconciliation and SYNTH_AUDIT.aud_row_counts,
which the IQ reconciliation report reads.
"""
import os, sys
import datetime
from decimal import Decimal

from pyspark.sql import DataFrame as DF, SparkSession
import pyspark.sql.functions as F

from sparkprofile.create_spark_instance import generate_spark_instance
from synthmart.data_engineering.utils import (
    read_oracle_table,
    get_most_recent_business_date,
    timed,
)


ORACLE_LEDGER_TABLE = "LEDGER.GL_DAILY_BAL"
AUDIT_DB = "SYNTH_AUDIT"

# tolerance on the GL sum, cents add up from rounding in the extract
SUM_TOLERANCE = Decimal("1.00")

# tables we count every day (business_date partitioned ones only)
COUNT_TABLES = [
    ("SYNTH_CORE.core_daily_balances", "business_date"),
    ("SYNTH_STAGE.stg_daily_balance", "business_date"),
    ("SYNTH_STAGE.stg_loan_position", "business_date"),
    ("SYNTH_STAGE.stg_card_position", "business_date"),
]


def oracle_ledger_totals(spark, business_date, environment):
    """Pulls the ledger rows for one business date from Oracle.

    Args:
        spark (SparkSession): Active session.
        business_date (str): yyyy-mm-dd.
        environment (str): 'dev' or 'prod'.

    Returns:
        DataFrame: gl_acct_cd, branch_id, gl_balance for the date.
    """
    ora = read_oracle_table(spark, ORACLE_LEDGER_TABLE, environment, fetch_size=20000)
    ora = (
        ora.select(
            F.col("GL_ACCT_CD").alias("gl_acct_cd"),
            F.col("BRANCH_ID").alias("branch_id"),
            F.to_date("BUSINESS_DATE").alias("business_date"),
            F.col("GL_BALANCE").cast("decimal(20,2)").alias("gl_balance"),
        )
        .where(F.col("business_date") == F.lit(business_date))
    )
    return ora


def hive_ledger_totals(spark, business_date):
    q = """
        SELECT gl_acct_cd, branch_id, business_date, gl_balance
        FROM SYNTH_RAW.raw_gl_balances
        WHERE business_date = '%s'
          AND load_date = (SELECT max(load_date) FROM SYNTH_RAW.raw_gl_balances WHERE business_date = '%s')
    """ % (business_date, business_date)
    return spark.sql(q)


def compare(src, tgt, table_nm, business_date):
    # Creating the one-row summary that lands in aud_reconciliation
    s = src.agg(F.count("*").alias("cnt"), F.sum("gl_balance").alias("amt")).collect()[0]
    t = tgt.agg(F.count("*").alias("cnt"), F.sum("gl_balance").alias("amt")).collect()[0]
    src_sum = s["amt"] or Decimal("0")
    tgt_sum = t["amt"] or Decimal("0")
    is_match = int(s["cnt"] == t["cnt"] and abs(src_sum - tgt_sum) <= SUM_TOLERANCE)
    print("recon", table_nm, business_date, s["cnt"], t["cnt"], src_sum, tgt_sum, "match" if is_match else "MISMATCH")
    return (table_nm, business_date, int(s["cnt"]), int(t["cnt"]), src_sum, tgt_sum, is_match)


def mismatch_detail(src, tgt, top_n=25):
    # which gl accounts are off, only printed when the totals don't match
    j = (
        src.groupBy("gl_acct_cd").agg(F.sum("gl_balance").alias("src_amt"))
        .join(tgt.groupBy("gl_acct_cd").agg(F.sum("gl_balance").alias("tgt_amt")), "gl_acct_cd", "full_outer")
        .fillna(0, ["src_amt", "tgt_amt"])
        .withColumn("diff", F.col("src_amt") - F.col("tgt_amt"))
        .where(F.abs(F.col("diff")) > 0)
        .orderBy(F.abs(F.col("diff")).desc())
    )
    j.show(top_n, False)
    return j


def write_reconciliation(spark, rows):
    schema = "table_nm string, business_date string, src_cnt bigint, tgt_cnt bigint, " \
             "src_sum decimal(22,2), tgt_sum decimal(22,2), is_match int"
    df = spark.createDataFrame(rows, schema)
    df.write.insertInto(AUDIT_DB + ".aud_reconciliation")
    return df


def row_counts(spark, business_date):
    out = []
    for tbl, part_col in COUNT_TABLES:
        sql = f"SELECT count(*) AS n FROM {tbl} WHERE {part_col} = '{business_date}'"
        n = spark.sql(sql).first()["n"]
        out.append((tbl, business_date, int(n)))
        print(tbl, n)
    df = (spark.createDataFrame(out, "table_nm string, business_date string, row_cnt bigint")
          .withColumn("check_ts", F.current_timestamp()))
    df.write.insertInto("SYNTH_AUDIT.aud_row_counts")
    return df


def branch_level_diffs(src, tgt, top_n=15):
    # same as mismatch_detail but by branch, the GL team works by branch
    s = src.groupBy("branch_id").agg(F.sum("gl_balance").alias("src_amt"), F.count("*").alias("src_rows"))
    t = tgt.groupBy("branch_id").agg(F.sum("gl_balance").alias("tgt_amt"), F.count("*").alias("tgt_rows"))
    j = (
        s.join(t, "branch_id", "full_outer")
        .fillna(0, ["src_amt", "tgt_amt", "src_rows", "tgt_rows"])
        .withColumn("diff", F.col("src_amt") - F.col("tgt_amt"))
        .where((F.abs(F.col("diff")) > 0) | (F.col("src_rows") != F.col("tgt_rows")))
        .orderBy(F.abs(F.col("diff")).desc())
    )
    j.show(top_n, False)
    return j


def zero_count_alert(counts_df):
    # a zero count almost always means the upstream job did not run
    zeros = counts_df.where(F.col("row_cnt") == 0).select("table_nm").take(20)
    for r in zeros:
        print("ALERT zero rows:", r["table_nm"])
    return [r["table_nm"] for r in zeros]


@timed
def main(spark, business_date=None, environment=None):
    environment = environment or os.getenv("SQL_ENVIRONMENT", "dev")
    business_date = business_date or get_most_recent_business_date(spark)
    print("reconciliation for", business_date, "env", environment)

    src = oracle_ledger_totals(spark, business_date, environment)
    tgt = hive_ledger_totals(spark, business_date)
    res = compare(src, tgt, "SYNTH_RAW.raw_gl_balances", business_date)
    if not res[-1]:
        mismatch_detail(src, tgt)
        branch_level_diffs(src, tgt)

    write_reconciliation(spark, [res])
    counts = row_counts(spark, business_date)
    zero_count_alert(counts)

    # old manual reruns for the March GL issue
    # for d in ["2025-03-03", "2025-03-04", "2025-03-05"]:
    #     main(spark, d, "prod")


if __name__ == "__main__":
    spark = generate_spark_instance(total_memory=40, total_vcpu=2)
    main(spark, sys.argv[1] if len(sys.argv) > 1 else None)
    spark.stop()
