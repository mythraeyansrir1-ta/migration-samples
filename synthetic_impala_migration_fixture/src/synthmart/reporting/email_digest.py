"""Compose the daily e-mail digest text and print it for the mail relay wrapper.

The wrapper script pipes stdout into the site mailer; this module never sends
mail itself.
"""
from __future__ import print_function

import sys

from synthmart.reporting.text_formatting import format_number, format_pct

DIGEST_TO = "analytics-digest@example.invalid"


def digest_lines(run_date, kpis, failed_jobs, stale_tables):
    lines = ["synthmart daily digest for %s" % run_date, ""]
    lines.append("Transactions: %s" % format_number(kpis.get("txn_count")))
    lines.append("Amount:       %s" % format_number(kpis.get("amount_base_sum"), 2))
    lines.append("DPD30+ share: %s" % format_pct(kpis.get("dpd30_share")))
    lines.append("")
    if failed_jobs:
        lines.append("Failed jobs (%d): %s" % (len(failed_jobs), ", ".join(sorted(failed_jobs))))
    if stale_tables:
        lines.append("Stale tables (%d): %s" % (len(stale_tables), ", ".join(sorted(stale_tables))))
    if not failed_jobs and not stale_tables:
        lines.append("All jobs completed and all tables are fresh.")
    return lines


def subject(run_date, failed_jobs):
    status = "ATTENTION" if failed_jobs else "OK"
    return "[synthmart][%s] daily digest %s" % (status, run_date)


def emit(run_date, kpis, failed_jobs=(), stale_tables=(), stream=None):
    stream = stream or sys.stdout
    print("To: %s" % DIGEST_TO, file=stream)
    print("Subject: %s" % subject(run_date, failed_jobs), file=stream)
    print("", file=stream)
    for line in digest_lines(run_date, kpis, failed_jobs, stale_tables):
        print(line, file=stream)
