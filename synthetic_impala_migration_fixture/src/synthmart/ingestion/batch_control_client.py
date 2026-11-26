"""Open and close ingestion batches in synth_audit.batch_control.

batch_control is a Hive ACID (transactional ORC) table. Spark 2.4 cannot write
ACID tables, so this client generates HiveQL MERGE / UPDATE statements and runs
them through beeline against HiveServer2.
"""

import datetime as dt
import os
import subprocess
import tempfile

from synthmart.common import table_names as tn
from synthmart.common.job_base import run_job
from synthmart.common.logging_utils import get_logger
from synthmart.ingestion.ingest_config import DAILY_SOURCES, shell_dry_run

JOB_NAME = "batch_control_client"
INPUTS = [tn.AUDIT_BATCH_CONTROL]
OUTPUTS = [tn.AUDIT_BATCH_CONTROL]

LOG = get_logger(__name__)
DEFAULT_BEELINE_URL = ("jdbc:hive2://hiveserver.example.invalid:10000/default;"
                       "principal=hive/_HOST@EXAMPLE.INVALID;ssl=true")

MERGE_TEMPLATE = """MERGE INTO {table} AS t
USING (SELECT '{batch_id}' AS batch_id, '{source}' AS source_name, '{business_date}' AS business_date) s
ON t.batch_id = s.batch_id
WHEN NOT MATCHED THEN INSERT VALUES
  (s.batch_id, s.source_name, s.business_date, 'OPEN', CAST(NULL AS BIGINT), CAST('{ts}' AS TIMESTAMP), CAST(NULL AS TIMESTAMP))"""

CLOSE_TEMPLATE = """UPDATE {table}
SET status = '{status}', record_count = {record_count}, closed_ts = CAST('{ts}' AS TIMESTAMP)
WHERE batch_id = '{batch_id}' AND status = 'OPEN'"""


def sql_literal(value):
    return str(value).replace("'", "''")


def make_batch_id(source, business_date):
    return "%s_%s" % (source, business_date.replace("-", ""))


def open_batch_sql(source, business_date, ts=None):
    ts = ts or dt.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    return MERGE_TEMPLATE.format(table=tn.AUDIT_BATCH_CONTROL,
                                 batch_id=sql_literal(make_batch_id(source, business_date)),
                                 source=sql_literal(source), business_date=sql_literal(business_date), ts=ts)


def close_batch_sql(batch_id, status, record_count, ts=None):
    if status not in ("CLOSED", "FAILED"):
        raise ValueError("status must be CLOSED or FAILED")
    ts = ts or dt.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    return CLOSE_TEMPLATE.format(table=tn.AUDIT_BATCH_CONTROL, status=status, ts=ts,
                                 record_count=int(record_count), batch_id=sql_literal(batch_id))


def beeline_cmd(script_path, url=None):
    url = url or os.environ.get("BEELINE_JDBC_URL", DEFAULT_BEELINE_URL)
    return ["beeline", "-u", url, "--silent=true", "--hiveconf", "hive.txn.manager="
            "org.apache.hadoop.hive.ql.lockmgr.DbTxnManager", "-f", script_path]


def run_statements(statements, dry_run=True):
    script = "SET hive.support.concurrency=true;\n" + ";\n".join(statements) + ";\n"
    if dry_run:
        return script
    with tempfile.NamedTemporaryFile("w", suffix=".hql", delete=False) as fh:
        fh.write(script)
    try:
        subprocess.check_call(beeline_cmd(fh.name))
    finally:
        os.remove(fh.name)
    return script


def run(spark, run_date, dry_run=False):
    statements = [open_batch_sql(source, run_date) for source in DAILY_SOURCES]
    script = run_statements(statements, dry_run=shell_dry_run(dry_run))
    LOG.info("batch control script:\n%s", script)
    return len(statements)


if __name__ == "__main__":
    run_job(JOB_NAME, run, __doc__)
