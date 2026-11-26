"""Wait for the daily landing deliveries to be complete.

A delivery is complete when its load_date folder contains a ``_SUCCESS``
marker. The Oozie coordinator also uses dataset done-flags, but this check
is kept because some feeds re-deliver after the coordinator materializes.
"""

import time

from synthmart.common.hdfs_utils import has_success_marker
from synthmart.common.job_base import run_job
from synthmart.common.logging_utils import get_logger
from synthmart.common.paths import landing_path, success_marker
from synthmart.ingestion.ingest_config import DAILY_SOURCES, SOURCE_CONFIG

JOB_NAME = "file_watcher"
INPUTS = ["/data/landing/accounts", "/data/landing/customers", "/data/landing/transactions",
          "/data/landing/applications", "/data/landing/interactions", "/data/landing/fx_rates"]
OUTPUTS = []

LOG = get_logger(__name__)
POLL_SECONDS = 300
MAX_POLLS = 24


def expected_markers(run_date, sources=DAILY_SOURCES):
    return {s: success_marker(landing_path(SOURCE_CONFIG[s]["landing_dir"], run_date)) for s in sources}


def missing_sources(status):
    return sorted(s for s, ok in status.items() if not ok)


def check_once(spark, run_date, sources=DAILY_SOURCES):
    return {s: has_success_marker(spark, landing_path(SOURCE_CONFIG[s]["landing_dir"], run_date))
            for s in sources}


def run(spark, run_date, dry_run=False, sleep=time.sleep):
    for attempt in range(1, MAX_POLLS + 1):
        missing = missing_sources(check_once(spark, run_date))
        if not missing:
            LOG.info("all landing deliveries present for %s", run_date)
            return 0
        LOG.info("attempt %d: still waiting for %s", attempt, ", ".join(missing))
        if dry_run:
            return len(missing)
        sleep(POLL_SECONDS)
    raise RuntimeError("landing deliveries missing after %d polls: %s" % (MAX_POLLS, missing))


if __name__ == "__main__":
    run_job(JOB_NAME, run, __doc__)
