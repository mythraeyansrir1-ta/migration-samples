import os, sys, time

from pyspark.sql import DataFrame as DF, SparkSession
import pyspark.sql.functions as F

from sparkprofile.create_spark_instance import generate_spark_instance
from synthmart.data_engineering.utils import (
    write_data_to_db_env,
    execute_stored_proc_env,
    get_sql_server_properties,
    get_most_recent_business_date,
)
from synthmart.iq_pipelines.schema_constants import AUD_RECONCILIATION, IQ_RECON_COLS, IQ_TABLE_MAP, HOME_PATH


# Reconciliation report -> IQ_ReconciliationReport
# Joins the GL reconciliation with the row counts the audit job recorded and adds an
# expected count (7 day median) so the ops screen can show OK / LOW / HIGH.


def build_report(spark: SparkSession, business_date: str) -> DF:
    return spark.sql(f"""
        WITH counts AS (
            SELECT table_nm, business_date, row_cnt,
                   percentile_approx(row_cnt, 0.5) OVER (
                       PARTITION BY table_nm ORDER BY business_date ROWS BETWEEN 7 PRECEDING AND 1 PRECEDING
                   ) AS expected_cnt
            FROM SYNTH_AUDIT.aud_row_counts
        )
        SELECT coalesce(r.table_nm, c.table_nm) AS table_nm,
               coalesce(r.business_date, c.business_date) AS business_date,
               coalesce(r.src_cnt, c.row_cnt) AS src_cnt,
               coalesce(r.tgt_cnt, c.row_cnt) AS tgt_cnt,
               r.src_sum, r.tgt_sum,
               coalesce(r.is_match, 1) AS is_match,
               c.expected_cnt,
               CASE WHEN c.expected_cnt IS NULL THEN 'NEW'
                    WHEN c.row_cnt < 0.8 * c.expected_cnt THEN 'LOW'
                    WHEN c.row_cnt > 1.2 * c.expected_cnt THEN 'HIGH'
                    ELSE 'OK' END AS count_status
        FROM SYNTH_AUDIT.aud_reconciliation r
        FULL OUTER JOIN counts c
          ON r.table_nm = c.table_nm AND r.business_date = c.business_date
        WHERE coalesce(r.business_date, c.business_date) = '{business_date}'
    """)


def verify_loaded(spark: SparkSession, environment: str, business_date: str) -> int:
    # read back what the merge proc left in SQL Server
    url, props = get_sql_server_properties(environment, HOME_PATH)
    props.pop("home_path", None)
    q = "(SELECT table_nm FROM dbo.IQ_ReconciliationReport WHERE business_date = '%s') x" % business_date
    back = spark.read.jdbc(url=url, table=q, properties=props)
    return back.count()


def status_counts(pdf) -> dict:
    # OK / LOW / HIGH / NEW counts for the ops mail subject line
    out = pdf["count_status"].value_counts().to_dict()
    out["GL_MISMATCH"] = int((pdf["is_match"] == 0).sum())
    print("status counts:", out)
    return out


# def mail_subject(counts, business_date):
#     bad = counts.get("LOW", 0) + counts.get("HIGH", 0) + counts.get("GL_MISMATCH", 0)
#     return "[IQ recon] %s - %s issue(s)" % (business_date, bad)


def main(spark: SparkSession, business_date: str = None):
    environment = os.getenv("SQL_ENVIRONMENT", "dev")
    iq_table, proc = IQ_TABLE_MAP[AUD_RECONCILIATION]
    business_date = business_date or get_most_recent_business_date(spark)

    rep = build_report(spark, business_date)
    pdf = rep.toPandas()
    print(pdf.to_string(index=False))
    bad = pdf[(pdf["is_match"] == 0) | (pdf["count_status"].isin(["LOW", "HIGH"]))]
    if len(bad):
        print("ATTENTION: %d tables need a look" % len(bad))
    status_counts(pdf)

    write_data_to_db_env(rep.select(*IQ_RECON_COLS), iq_table, environment, HOME_PATH)
    execute_stored_proc_env(proc, environment, HOME_PATH, params=[business_date])

    if os.getenv("DRY_RUN", "1") == "0":
        n = verify_loaded(spark, environment, business_date)
        print("rows in IQ after merge:", n, "expected:", len(pdf))


if __name__ == "__main__":
    spark = generate_spark_instance(total_memory=20, total_vcpu=1)
    main(spark, sys.argv[1] if len(sys.argv) > 1 else None)
    spark.stop()
