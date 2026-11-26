"""Daily feature build: all feature tables, the wide table, then validation.

Invoked by the features/scoring Oozie workflow through scripts/run_features.sh.
"""

from synthmart.common.job_base import run_job
from synthmart.common.logging_utils import get_logger
from synthmart.features import (application_profile, balance_trend, customer_risk_features,
                                feature_store_writer, feature_validation, interaction_signals,
                                txn_velocity)

LOG = get_logger(__name__)
JOB_NAME = "run_feature_build"

STEPS = [txn_velocity, balance_trend, interaction_signals, application_profile,
         customer_risk_features, feature_store_writer, feature_validation]


def step_names():
    return [s.JOB_NAME for s in STEPS]


def run(spark, run_date, dry_run=False):
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", str(64 * 1024 * 1024))
    for step in STEPS:
        LOG.info("running %s", step.JOB_NAME)
        step.run(spark, run_date, dry_run=dry_run)
    return None


if __name__ == "__main__":
    run_job(JOB_NAME, run, __doc__)
