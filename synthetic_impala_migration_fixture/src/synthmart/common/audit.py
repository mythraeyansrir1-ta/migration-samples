"""Job audit logging into synth_audit.job_run_log."""

import datetime as dt
import socket
import uuid

from synthmart.common import table_names as tn
from synthmart.common.catalog_columns import column_names
from synthmart.common.logging_utils import get_logger

LOG = get_logger(__name__)


def build_audit_row(job_name, run_date, status, start_ts, end_ts=None, rows_written=None,
                    error_message=None, run_id=None, host=None):
    return {
        "run_id": run_id or str(uuid.uuid4()),
        "job_name": job_name,
        "status": status,
        "start_ts": start_ts,
        "end_ts": end_ts,
        "rows_written": rows_written,
        "error_message": (error_message or "")[:4000] or None,
        "host": host or socket.gethostname(),
        "run_date": run_date,
    }


def write_audit_row(spark, row):
    cols = column_names(tn.AUDIT_JOB_RUN_LOG)
    df = spark.createDataFrame([tuple(row[c] for c in cols)], schema=spark.table(tn.AUDIT_JOB_RUN_LOG).schema)
    df.write.mode("append").insertInto(tn.AUDIT_JOB_RUN_LOG)


class JobAudit(object):
    """Context manager: records RUNNING -> SUCCEEDED/FAILED for a job run."""

    def __init__(self, spark, job_name, run_date, enabled=True):
        self.spark = spark
        self.job_name = job_name
        self.run_date = run_date
        self.enabled = enabled
        self.rows_written = None
        self.run_id = str(uuid.uuid4())
        self.start_ts = None

    def __enter__(self):
        self.start_ts = dt.datetime.now()
        LOG.info("starting %s run_date=%s run_id=%s", self.job_name, self.run_date, self.run_id)
        return self

    def __exit__(self, exc_type, exc, tb):
        status = "FAILED" if exc_type else "SUCCEEDED"
        row = build_audit_row(self.job_name, self.run_date, status, self.start_ts, dt.datetime.now(),
                              self.rows_written, str(exc) if exc else None, run_id=self.run_id)
        LOG.info("%s finished with %s", self.job_name, status)
        if self.enabled:
            try:
                write_audit_row(self.spark, row)
            except Exception as err:  # audit must never mask the job's own error
                LOG.warning("could not write audit row: %s", err)
        return False
