import os, json, time
import uuid
import datetime

from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, TimestampType, LongType

from lakeio.io import write_hive_table_from_schema
from synthmart.iq_pipelines.schema_constants import AUD_JOB_RUNS


# Records one row per job run in SYNTH_AUDIT.aud_job_runs (S = success, F = failed, R = running)
JOB_RUNS_SCHEMA = StructType([
    StructField("job_nm", StringType(), False),
    StructField("run_id", StringType(), False),
    StructField("start_ts", TimestampType(), True),
    StructField("end_ts", TimestampType(), True),
    StructField("status_cd", StringType(), True),
    StructField("row_cnt", LongType(), True),
    StructField("business_date", StringType(), True),
])
ALERT_FILE = "output/monitoring/pending_alerts.json"


class AlertQueue(object):
    # plain python list of alerts, flushed to a local json file for alerting.py to pick up

    def __init__(self, path=ALERT_FILE):
        self.path = path
        self.items = []

    def push(self, job_nm, msg):
        self.items.append({"job_nm": job_nm, "msg": msg, "ts": time.strftime("%Y-%m-%d %H:%M:%S")})

    def persist(self):
        d = os.path.dirname(self.path)
        if d and not os.path.exists(d):
            os.makedirs(d)
        with open(self.path, "w") as fh:
            json.dump(self.items, fh, indent=2)
        return len(self.items)


def last_success(spark: SparkSession, job_nm: str):
    q = f"SELECT max(end_ts) AS ts FROM {AUD_JOB_RUNS} WHERE job_nm = '{job_nm}' AND status_cd = 'S'"
    return spark.sql(q).first()["ts"]


def record_run(spark, job_nm, business_date, start_ts, status_cd, row_cnt=None, run_id=None):
    row = (job_nm, run_id or str(uuid.uuid4()), start_ts, datetime.datetime.now(), status_cd,
           row_cnt, business_date)
    df = spark.createDataFrame([row], JOB_RUNS_SCHEMA)
    write_hive_table_from_schema(spark, df, "SYNTH_AUDIT.aud_job_runs", mode="append")
    return row[1]


def track(spark, job_nm, business_date, fn, *args, **kwargs):
    # runs fn, writes the audit row either way, queues an alert on failure
    start = datetime.datetime.now()
    alerts = AlertQueue()
    try:
        res = fn(*args, **kwargs)
        cnt = res.count() if hasattr(res, "count") and callable(res.count) else None
        record_run(spark, job_nm, business_date, start, "S", cnt)
        return res
    except Exception as e:
        record_run(spark, job_nm, business_date, start, "F")
        alerts.push(job_nm, str(e)[:500])
        alerts.persist()
        raise
