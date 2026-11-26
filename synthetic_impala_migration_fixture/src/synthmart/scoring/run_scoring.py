"""Daily scoring: batch score with the champion model, then publish."""

from synthmart.common.job_base import run_job
from synthmart.common.logging_utils import get_logger
from synthmart.scoring import batch_scorer, score_publisher

LOG = get_logger(__name__)
JOB_NAME = "run_scoring"
STEPS = [batch_scorer, score_publisher]


def run(spark, run_date, dry_run=False):
    for step in STEPS:
        LOG.info("running %s", step.JOB_NAME)
        step.run(spark, run_date, dry_run=dry_run)
    return None


if __name__ == "__main__":
    run_job(JOB_NAME, run, __doc__)
