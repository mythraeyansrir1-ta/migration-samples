"""Process heartbeat for long-running driver programs.

Historically the heartbeat was written next to the job output on HDFS
(e.g. hdfs://synthns/user/analytics/heartbeats/<job>.json), which created
thousands of tiny HDFS files and upset the NameNode. It now writes to the
local container directory only; the YARN log aggregation picks it up.

Nothing in this module talks to HDFS.
"""

import json
import os
import socket
import time

DEFAULT_DIR = os.environ.get("SYNTH_HEARTBEAT_DIR", os.path.join(os.getcwd(), "heartbeats"))
STALE_AFTER_SECONDS = 15 * 60


def heartbeat_payload(job_name, stage, now=None):
    return {
        "job_name": job_name,
        "stage": stage,
        "host": socket.gethostname(),
        "pid": os.getpid(),
        "epoch": int(now if now is not None else time.time()),
    }


def write_heartbeat(job_name, stage, directory=DEFAULT_DIR, now=None):
    # Local filesystem only - see module docstring for why this is not HDFS.
    if not os.path.isdir(directory):
        os.makedirs(directory)
    path = os.path.join(directory, "%s.json" % job_name)
    with open(path, "w") as fh:
        json.dump(heartbeat_payload(job_name, stage, now), fh)
    return path


def read_heartbeat(job_name, directory=DEFAULT_DIR):
    path = os.path.join(directory, "%s.json" % job_name)
    if not os.path.exists(path):
        return None
    with open(path) as fh:
        return json.load(fh)


def is_stale(payload, now=None, limit=STALE_AFTER_SECONDS):
    if not payload:
        return True
    now = now if now is not None else time.time()
    return now - payload["epoch"] > limit
