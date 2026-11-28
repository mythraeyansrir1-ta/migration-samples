#!/usr/bin/env python
"""
Replay staging / core partitions whose jobs failed, using the audit log.

Usage::

    replay_failed_partitions.py [--run-dt YYYY-MM-DD] [--days N] [--jobs stage_returns,build_fact_sales]
                                [--max-replays N] [--env prod] [--dry-run] [--list]

After an outage (metastore down, HDFS safe mode, YARN restart) the on-call engineer runs
this from the edge node checkout.  It reads ``synth_audit.job_run_log`` through beeline for
the last ``--days`` run_dt partitions, keeps the staging (``stage_*``) and core (``build_*``)
jobs whose *latest* record for a business date is FAILED, and re-runs each one with
``scripts/run_stage_core.sh <job_name> <run_date>`` in business-date order, so dimension and
fact replays happen oldest first.

Only jobs that failed and never succeeded afterwards are replayed; a business date whose
job already succeeded again (manual re-run, Oozie retry) is skipped.  ``--list`` prints the
candidates without running anything.

Exit codes: 0 nothing failed or every replay succeeded, 1 a replay failed, 2 usage,
3 the audit log could not be read.
"""
from __future__ import print_function

import argparse
import datetime
import logging
import os
import subprocess
import sys

LOG = logging.getLogger("replay_failed_partitions")

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
REPO_ROOT = os.path.dirname(SCRIPT_DIR)
REPLAYABLE_PREFIXES = ("stage_", "build_")
# heavy or non-idempotent for a single date: never replayed automatically
NEVER_REPLAY = ("build_price_promo_bridge", "build_dim_date")
AUDIT_TABLE = "synth_audit.job_run_log"

AUDIT_QUERY = """
SELECT job_name, run_date, status, run_id, end_ts, error_message
FROM {table}
WHERE run_dt BETWEEN '{start}' AND '{end}'
  AND status IN ('SUCCESS', 'PARTIAL', 'FAILED')
  AND (job_name LIKE 'stage\\_%' OR job_name LIKE 'build\\_%')
"""


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description="Replay failed staging/core partitions from the audit log")
    parser.add_argument("--run-dt", default=None, help="last audit run_dt to inspect (default today, UTC)")
    parser.add_argument("--days", type=int, default=3, help="number of run_dt partitions to inspect (default 3)")
    parser.add_argument("--jobs", default=None, help="comma separated job_names to consider (default all)")
    parser.add_argument("--max-replays", type=int, default=20, help="stop after this many replays")
    parser.add_argument("--env", default=os.environ.get("SA_ENV", "dev"), choices=("dev", "qa", "prod"))
    parser.add_argument("--dry-run", action="store_true", help="print the commands instead of running them")
    parser.add_argument("--list", action="store_true", help="list the replay candidates and exit")
    parser.add_argument("--log-level", default="INFO")
    return parser.parse_args(argv)


def audit_window(run_dt, days):
    end = datetime.datetime.strptime(run_dt, "%Y-%m-%d").date() if run_dt else datetime.datetime.utcnow().date()
    start = end - datetime.timedelta(days=max(1, days) - 1)
    return start.isoformat(), end.isoformat()


def beeline_command(query, env):
    jdbc_url = os.environ.get("HIVE_JDBC_URL")
    if not jdbc_url:
        host = {"prod": "hs2-lb", "qa": "hs2-lb-qa", "dev": "hs2-lb-dev"}[env]
        jdbc_url = ("jdbc:hive2://%s.cdh.synthmart.example:10000/default;"
                    "principal=hive/_HOST@SYNTHMART.EXAMPLE;ssl=true" % host)
    return ["beeline", "-u", jdbc_url, "--silent=true", "--showHeader=true", "--outputformat=tsv2", "-e", query]


def read_audit_rows(start, end, env):
    """Rows of the audit window as dicts (beeline tsv2 output)."""
    query = AUDIT_QUERY.format(table=AUDIT_TABLE, start=start, end=end)
    try:
        output = subprocess.check_output(beeline_command(query, env), stderr=subprocess.PIPE)
    except (OSError, subprocess.CalledProcessError) as exc:
        raise RuntimeError("cannot query %s: %s" % (AUDIT_TABLE, exc))
    return parse_tsv(output.decode("utf-8", "replace"))


def parse_tsv(text):
    lines = [line for line in text.splitlines() if line.strip()]
    if not lines:
        return []
    header = [col.split(".")[-1] for col in lines[0].split("\t")]
    rows = []
    for line in lines[1:]:
        values = line.split("\t")
        values += [""] * (len(header) - len(values))
        rows.append(dict((name, None if value == "NULL" else value) for name, value in zip(header, values)))
    return rows


def replay_candidates(rows, jobs=None):
    """Latest record per (job_name, run_date); keep those whose latest status is FAILED."""
    latest = {}
    for row in rows:
        job, run_date = row.get("job_name"), row.get("run_date")
        if not job or not run_date or not job.startswith(REPLAYABLE_PREFIXES) or job in NEVER_REPLAY:
            continue
        if jobs and job not in jobs:
            continue
        key = (job, run_date)
        if key not in latest or (row.get("end_ts") or "") > (latest[key].get("end_ts") or ""):
            latest[key] = row
    failed = [row for row in latest.values() if row.get("status") == "FAILED"]
    # stage before build, oldest business date first
    return sorted(failed, key=lambda r: (r["run_date"], 0 if r["job_name"].startswith("stage_") else 1,
                                         r["job_name"]))


def replay(row, dry_run=False):
    step, run_date = row["job_name"], row["run_date"]
    command = "bash scripts/run_stage_core.sh %s %s" % (step, run_date)
    if dry_run:
        print(command)
        return 0
    LOG.info("Replaying %s for %s (failed run %s: %s)", step, run_date, row.get("run_id"),
             (row.get("error_message") or "-")[:200])
    cwd = os.getcwd()
    try:
        os.chdir(REPO_ROOT)
        status = os.system(command)
    finally:
        os.chdir(cwd)
    return status >> 8 if status > 255 else status


def main(argv=None):
    args = parse_args(argv)
    logging.basicConfig(level=getattr(logging, args.log_level.upper(), logging.INFO),
                        format="%(asctime)s %(levelname)s [replay] %(message)s")
    os.environ["SA_ENV"] = args.env
    if args.days < 1 or args.max_replays < 1:
        LOG.error("--days and --max-replays must be positive")
        return 2
    jobs = set(j.strip() for j in args.jobs.split(",")) if args.jobs else None
    start, end = audit_window(args.run_dt, args.days)
    try:
        rows = read_audit_rows(start, end, args.env)
    except RuntimeError as exc:
        LOG.error("%s", exc)
        return 3
    candidates = replay_candidates(rows, jobs)
    LOG.info("Audit run_dt %s..%s: %d record(s), %d partition(s) to replay", start, end, len(rows), len(candidates))
    if args.list:
        for row in candidates:
            print("%s\t%s\t%s\t%s" % (row["run_date"], row["job_name"], row.get("run_id"),
                                      (row.get("error_message") or "")[:120]))
        return 0
    failures = 0
    for index, row in enumerate(candidates):
        if index >= args.max_replays:
            LOG.warning("--max-replays %d reached; %d partition(s) left", args.max_replays, len(candidates) - index)
            break
        rc = replay(row, dry_run=args.dry_run)
        if rc != 0:
            failures += 1
            LOG.error("Replay of %s %s failed with exit code %s", row["job_name"], row["run_date"], rc)
            if row["job_name"].startswith("build_dim_"):
                LOG.error("A dimension failed; facts of the same date would be built on stale keys - stopping")
                break
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
