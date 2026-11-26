"""Assemble the wide, model-ready feature table.

The five feature tables are joined in HiveQL: a CTAS builds a scratch table
for the run date, then a dynamic-partition INSERT OVERWRITE publishes it into
synth_features.feat_store_wide and the scratch table is dropped.
"""

from synthmart.common import table_names as tn
from synthmart.common.hive_utils import enable_dynamic_partitions
from synthmart.common.job_base import run_job

JOB_NAME = "feat_store_wide"
INPUTS = [tn.FEAT_TXN_VELOCITY, tn.FEAT_BALANCE_TREND, tn.FEAT_INTERACTION_SIGNALS,
          tn.FEAT_APPLICATION_PROFILE, tn.FEAT_CUSTOMER_RISK]
OUTPUTS = [tn.FEAT_STORE_WIDE]

SCRATCH_PREFIX = "synth_features.tmp_feat_store_wide_"


def scratch_table(run_date):
    return SCRATCH_PREFIX + run_date.replace("-", "")


def build_ctas_sql(run_date):
    return """CREATE TABLE {scratch} STORED AS PARQUET AS
SELECT r.customer_sk,
       COALESCE(v.txn_count_30d, 0)              AS txn_count_30d,
       COALESCE(v.amount_sum_30d, 0)             AS amount_sum_30d,
       b.avg_utilization_30d,
       COALESCE(b.max_dpd_90d, 0)                AS max_dpd_90d,
       COALESCE(i.interactions_30d, 0)           AS interactions_30d,
       COALESCE(i.complaints_90d, 0)             AS complaints_90d,
       COALESCE(a.applications_180d, 0)          AS applications_180d,
       r.bureau_score,
       r.tenure_months,
       r.feature_date
FROM {risk} r
LEFT JOIN {velocity} v ON v.customer_sk = r.customer_sk AND v.feature_date = r.feature_date
LEFT JOIN {balance} b  ON b.customer_sk = r.customer_sk AND b.feature_date = r.feature_date
LEFT JOIN {interact} i ON i.customer_sk = r.customer_sk AND i.feature_date = r.feature_date
LEFT JOIN {apps} a     ON a.customer_sk = r.customer_sk AND a.feature_date = r.feature_date
WHERE r.feature_date = '{run_date}'""".format(
        scratch=scratch_table(run_date), risk=tn.FEAT_CUSTOMER_RISK, velocity=tn.FEAT_TXN_VELOCITY,
        balance=tn.FEAT_BALANCE_TREND, interact=tn.FEAT_INTERACTION_SIGNALS,
        apps=tn.FEAT_APPLICATION_PROFILE, run_date=run_date)


def build_insert_sql(run_date):
    return ("INSERT OVERWRITE TABLE %s PARTITION (feature_date)\n"
            "SELECT customer_sk, txn_count_30d, amount_sum_30d, avg_utilization_30d, max_dpd_90d,\n"
            "       interactions_30d, complaints_90d, applications_180d, bureau_score, tenure_months,\n"
            "       feature_date\n"
            "FROM %s" % (tn.FEAT_STORE_WIDE, scratch_table(run_date)))


def statements(run_date):
    scratch = scratch_table(run_date)
    return [
        "DROP TABLE IF EXISTS %s" % scratch,
        build_ctas_sql(run_date),
        build_insert_sql(run_date),
        "DROP TABLE IF EXISTS %s PURGE" % scratch,
    ]


def run(spark, run_date, dry_run=False):
    stmts = statements(run_date)
    if dry_run:
        return None
    enable_dynamic_partitions(spark)
    for stmt in stmts:
        spark.sql(stmt)
    return spark.table(tn.FEAT_STORE_WIDE).filter("feature_date = '%s'" % run_date).count()


if __name__ == "__main__":
    run_job(JOB_NAME, run, __doc__)
