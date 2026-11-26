"""Run all core-layer builders for one business date in dependency order."""

import importlib

from synthmart.common.job_base import run_job
from synthmart.common.logging_utils import get_logger

JOB_NAME = "run_core_build"
INPUTS = []
OUTPUTS = []

LOG = get_logger(__name__)
PACKAGE = "synthmart.data_engineering."

# builder -> builders it depends on
DEPENDENCIES = {
    "build_dim_date": [],
    "build_dim_branch": [],
    "build_dim_product": [],
    "build_dim_merchant": [],
    "build_dim_customer": [],
    "build_dim_account": [],
    "build_bridge_customer_account": ["build_dim_account", "build_dim_customer"],
    "build_fact_transaction": ["build_dim_account", "build_dim_customer", "build_dim_merchant"],
    "build_fact_application": ["build_dim_customer", "build_dim_product"],
    "build_fact_interaction": ["build_dim_customer"],
    "build_snap_account_daily": ["build_dim_account", "build_dim_product", "build_dim_customer"],
    "build_snap_customer_monthly": ["build_snap_account_daily", "build_fact_transaction",
                                    "build_fact_interaction"],
    "late_arriving_handler": ["build_fact_transaction"],
    "reconciliation": ["build_fact_transaction", "build_fact_application", "build_fact_interaction"],
}


def dependency_order(deps=None):
    """Deterministic topological sort (alphabetical among ready nodes)."""
    deps = DEPENDENCIES if deps is None else deps
    remaining = dict((k, set(v)) for k, v in deps.items())
    order = []
    while remaining:
        ready = sorted(k for k, v in remaining.items() if not v)
        if not ready:
            raise ValueError("dependency cycle among: %s" % ", ".join(sorted(remaining)))
        for name in ready:
            order.append(name)
            del remaining[name]
        for v in remaining.values():
            v.difference_update(ready)
    return order


def run(spark, run_date, dry_run=False, only=None):
    total = 0
    for name in dependency_order():
        if only and name not in only:
            continue
        module = importlib.import_module(PACKAGE + name)
        LOG.info("core build step %s", name)
        result = module.run(spark, run_date, dry_run=dry_run)
        total += result if isinstance(result, int) else 0
    return total


if __name__ == "__main__":
    run_job(JOB_NAME, run, __doc__)
