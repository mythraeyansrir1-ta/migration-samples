"""Run the whole ingestion stage for one business date.

Order: wait for deliveries -> register partitions -> open batches -> stage
each Python-staged source -> archive landing folders. The HiveQL-staged
reference feeds (products, merchants, fx_rates) run as separate Oozie hive2
actions in dags/wf_ingestion_daily.xml.
"""

import importlib

from synthmart.common.job_base import run_job
from synthmart.common.logging_utils import get_logger

JOB_NAME = "ingest_runner"
INPUTS = []
OUTPUTS = []

LOG = get_logger(__name__)
STEPS = (
    "synthmart.ingestion.file_watcher",
    "synthmart.ingestion.partition_registrar",
    "synthmart.ingestion.batch_control_client",
    "synthmart.ingestion.ingest_accounts",
    "synthmart.ingestion.ingest_customers",
    "synthmart.ingestion.ingest_transactions",
    "synthmart.ingestion.ingest_applications",
    "synthmart.ingestion.ingest_interactions",
    "synthmart.ingestion.ingest_bureau_scores",
    "synthmart.ingestion.landing_archiver",
)


def plan(skip=()):
    return [s for s in STEPS if s.rsplit(".", 1)[1] not in skip]


def run(spark, run_date, dry_run=False, skip=()):
    results = {}
    for module_name in plan(skip):
        module = importlib.import_module(module_name)
        LOG.info("running %s for %s", module.JOB_NAME, run_date)
        results[module.JOB_NAME] = module.run(spark, run_date, dry_run=dry_run)
    return sum(v for v in results.values() if isinstance(v, int))


if __name__ == "__main__":
    run_job(JOB_NAME, run, __doc__)
