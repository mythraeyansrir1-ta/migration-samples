#!/usr/bin/env python
"""
Pre-flight check of a landing drop before the Spark ingestion starts.

Usage::

    validate_landing_files.py --feed pos_transactions --run-date 2024-01-15 [--env prod]
                              [--hour 07] [--local-root hdfs_download] [--count-records] [--json]

Checks for one feed and business date (feed definitions from config/feeds.yaml):

* the landing directory ``/data/synthmart/landing/<feed>/<yyyymmdd>/`` exists and holds at
  least one file matching ``file_pattern`` (clickstream: the requested hour);
* no unexpected files (temporary ``.part`` uploads, other dates) - warning only;
* the control file ``/data/synthmart/control/<feed>/<yyyymmdd>/<FEED_CODE>_<yyyymmdd>.ctl``
  exists for feeds with ``control_file: true``, parses as
  ``FEED_CODE|BUSINESS_DATE|RECORD_COUNT|MD5|GENERATED_TS`` and names this feed and date;
* with ``--count-records`` (local mirror only) the data records match RECORD_COUNT.

HDFS is listed with ``hdfs dfs`` (argument lists, no shell).  ``--local-root`` checks a
local mirror with the same layout instead (hdfs_download/ in the repository, used by the
smoke tests and when the vendor sends a drop by e-mail).

Exit codes: 0 valid, 1 invalid drop, 2 usage / configuration error.
"""
from __future__ import print_function

import argparse
import gzip
import io
import json
import os
import re
import subprocess
import sys

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
REPO_ROOT = os.path.dirname(SCRIPT_DIR)
SRC_DIR = os.path.join(REPO_ROOT, "src")
if os.path.isdir(SRC_DIR) and SRC_DIR not in sys.path:
    sys.path.insert(0, SRC_DIR)

LANDING_ROOT = "/data/synthmart/landing"
CONTROL_ROOT = "/data/synthmart/control"
CONTROL_FIELDS = ("feed_code", "business_date", "record_count", "md5", "generated_ts")
_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")


class Finding(object):
    def __init__(self, level, message):
        self.level = level
        self.message = message

    def as_dict(self):
        return {"level": self.level, "message": self.message}


# ---------------------------------------------------------------------------------------
# storage access
# ---------------------------------------------------------------------------------------
class HdfsLister(object):
    def __init__(self, hdfs_bin="hdfs"):
        self.hdfs_bin = hdfs_bin

    def _run(self, args):
        proc = subprocess.Popen([self.hdfs_bin, "dfs"] + args, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        out, err = proc.communicate()
        return proc.returncode, out.decode("utf-8", "replace"), err.decode("utf-8", "replace")

    def list_files(self, directory):
        rc, out, _ = self._run(["-ls", directory])
        if rc != 0:
            return None
        names = []
        for line in out.splitlines():
            parts = line.split()
            if len(parts) >= 8 and not line.startswith("d"):
                names.append(parts[-1].rsplit("/", 1)[-1])
        return names

    def read_text(self, path):
        rc, out, _ = self._run(["-cat", path])
        return out if rc == 0 else None

    def count_records(self, path, has_header):
        return None   # counting multi-GB drops over the CLI is the ingestion job's business


class LocalLister(object):
    def __init__(self, root):
        self.root = root

    def _local(self, hdfs_path):
        rel = hdfs_path.replace("/data/synthmart/", "", 1).lstrip("/")
        return os.path.join(self.root, rel)

    def list_files(self, directory):
        local = self._local(directory)
        if not os.path.isdir(local):
            return None
        return sorted(name for name in os.listdir(local) if os.path.isfile(os.path.join(local, name)))

    def read_text(self, path):
        local = self._local(path)
        if not os.path.isfile(local):
            return None
        with io.open(local, encoding="utf-8") as handle:
            return handle.read()

    def count_records(self, path, has_header):
        local = self._local(path)
        opener = gzip.open if local.endswith(".gz") else io.open
        with opener(local, "rt") as handle:
            lines = sum(1 for line in handle if line.strip())
        return max(0, lines - (1 if has_header else 0))


# ---------------------------------------------------------------------------------------
# checks
# ---------------------------------------------------------------------------------------
def load_feed_spec(feed, env, config_dir=None):
    try:
        from store_analytics.common.config_loader import load_config
    except ImportError as exc:
        raise SystemExit("store_analytics is not importable (%s); set PYTHONPATH" % exc)
    spec = load_config(env, config_dir).get("feeds.%s" % feed)
    if not spec:
        raise ValueError("feed %r is not defined in feeds.yaml" % feed)
    return spec


def parse_control(text):
    line = (text or "").strip().splitlines()[0] if (text or "").strip() else ""
    parts = [part.strip() for part in line.split("|")]
    if len(parts) != len(CONTROL_FIELDS):
        raise ValueError("control record must have %d '|' separated fields, got %d" % (len(CONTROL_FIELDS), len(parts)))
    record = dict(zip(CONTROL_FIELDS, parts))
    if not record["record_count"].isdigit():
        raise ValueError("RECORD_COUNT %r is not a number" % record["record_count"])
    if not _DATE_RE.match(record["business_date"]):
        raise ValueError("BUSINESS_DATE %r is not YYYY-MM-DD" % record["business_date"])
    record["record_count"] = int(record["record_count"])
    return record


def validate(feed, spec, run_date, lister, hour=None, count_records=False):
    findings = []
    compact = run_date.replace("-", "")
    subdir = spec.get("landing_subdir") or feed
    landing_dir = "%s/%s/%s" % (LANDING_ROOT, subdir, compact)
    pattern = re.compile("^%s$" % spec.get("file_pattern", ".*"))
    files = lister.list_files(landing_dir)
    if files is None:
        return [Finding("ERROR", "landing directory %s does not exist" % landing_dir)], []
    data_files = [name for name in files if pattern.match(name) and compact in name]
    if hour is not None:
        data_files = [name for name in data_files if "_%s_%s." % (compact, hour) in name]
    others = [name for name in files if name not in data_files and not name.startswith("_")]
    if not data_files:
        findings.append(Finding("ERROR", "no file matching %s for %s%s in %s"
                                % (spec.get("file_pattern"), run_date, " hour %s" % hour if hour else "", landing_dir)))
    for name in others:
        level = "WARN" if hour is None or not pattern.match(name) else "INFO"
        findings.append(Finding(level, "unexpected file in landing directory: %s" % name))

    if spec.get("control_file"):
        control = "%s/%s/%s/%s_%s.ctl" % (CONTROL_ROOT, subdir, compact, spec.get("feed_code"), compact)
        text = lister.read_text(control)
        if text is None:
            findings.append(Finding("ERROR", "control file %s missing" % control))
        else:
            try:
                record = parse_control(text)
            except ValueError as exc:
                findings.append(Finding("ERROR", "control file %s: %s" % (control, exc)))
            else:
                if record["feed_code"] != spec.get("feed_code"):
                    findings.append(Finding("ERROR", "control file names feed %s, expected %s"
                                            % (record["feed_code"], spec.get("feed_code"))))
                if record["business_date"] != run_date:
                    findings.append(Finding("ERROR", "control file is for %s, expected %s"
                                            % (record["business_date"], run_date)))
                minimum = int(spec.get("min_expected_records") or 0)
                if record["record_count"] < minimum:
                    findings.append(Finding("WARN", "control file announces %d records, below the usual minimum %d"
                                            % (record["record_count"], minimum)))
                if count_records and data_files:
                    counted = 0
                    for name in data_files:
                        value = lister.count_records("%s/%s" % (landing_dir, name), bool(spec.get("has_header")))
                        if value is None:
                            counted = None
                            break
                        counted += value
                    if counted is not None and counted != record["record_count"]:
                        findings.append(Finding("ERROR", "files hold %d records, control file says %d"
                                                % (counted, record["record_count"])))
    return findings, data_files


def main(argv=None):
    parser = argparse.ArgumentParser(description="Validate a landing drop before ingestion")
    parser.add_argument("--feed", required=True)
    parser.add_argument("--run-date", required=True, help="business date YYYY-MM-DD or YYYYMMDD")
    parser.add_argument("--env", default=os.environ.get("SA_ENV", "dev"), choices=("dev", "qa", "prod"))
    parser.add_argument("--config-dir", default=os.environ.get("SA_CONFIG_DIR"))
    parser.add_argument("--hour", default=None, help="clickstream hour 00-23")
    parser.add_argument("--local-root", default=None, help="check a local mirror (e.g. hdfs_download) instead of HDFS")
    parser.add_argument("--count-records", action="store_true", help="count data records (local mirror only)")
    parser.add_argument("--json", action="store_true", help="print the findings as JSON")
    args = parser.parse_args(argv)

    run_date = args.run_date
    if re.match(r"^\d{8}$", run_date):
        run_date = "%s-%s-%s" % (run_date[:4], run_date[4:6], run_date[6:])
    if not _DATE_RE.match(run_date):
        parser.error("invalid --run-date %r" % args.run_date)
    if args.hour is not None and not re.match(r"^([01]\d|2[0-3])$", args.hour):
        parser.error("--hour must be 00-23")
    try:
        spec = load_feed_spec(args.feed, args.env, args.config_dir)
    except ValueError as exc:
        print("validate_landing_files: %s" % exc, file=sys.stderr)
        return 2
    lister = LocalLister(args.local_root) if args.local_root else HdfsLister(os.environ.get("HDFS_BIN", "hdfs"))
    findings, files = validate(args.feed, spec, run_date, lister, hour=args.hour, count_records=args.count_records)
    errors = [f for f in findings if f.level == "ERROR"]
    if args.json:
        print(json.dumps({"feed": args.feed, "run_date": run_date, "files": files, "valid": not errors,
                          "findings": [f.as_dict() for f in findings]}, indent=2))
    else:
        for finding in findings:
            print("%-5s %s %s: %s" % (finding.level, args.feed, run_date, finding.message), file=sys.stderr)
        print("%s %s: %d file(s), %s" % (args.feed, run_date, len(files), "VALID" if not errors else "INVALID"))
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
