"""Airflow DAG: monthly retention scoring through a Livy session, then the daily-copy refresh.

score  (synthmart.retention_model.model_scoring_rfc_shap)  -> synth_mart.cust_retention_scoring
                                                              synth_mart.cust_retention_score_shap
copy   (synthmart.retention_model.createtables)            -> synth_mart.cust_retention_score

The scoring task reads synth_feat.deposit_txn (~48 bn rows) and synth_core.account_fact_profit (~31 bn rows)
and normally runs 6-9 hours; the timeout leaves room for one restart from the stage parquet.
"""
import datetime

try:
    from airflow import DAG
    from synthcorp_airflow.operators.livy_session import LivySessionOperator
except ImportError:  # lets the file be imported / linted without Airflow installed
    DAG = None
    LivySessionOperator = None


# Creating variables
DAG_ID = "synthmart_retention_scoring"
LIVY_CONN_ID = "livy_synthmart"
LIVY_HOST = "livy-prod.synthcorp.invalid:8998"     # documentation only, Airflow uses the connection
PROXY_USER = "svc_synthmart_CHANGE_ME"
APP_ROOT = "hdfs://synthns/user/svc_synthmart/apps/synthmart/"
PY_FILES = [APP_ROOT + "synthmart.zip"]
QUEUE = "root.synthmart.large"
MODEL_VERSION = "retention_rfc_2025.07.27"

default_args = {
    "owner": "synthmart",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": datetime.timedelta(minutes=30),
    "email_on_failure": False,
}

# statement sent to the Livy session; runs the submodule's __main__ block
SESSION_CODE = (
    "import runpy\n"
    "runpy.run_module('{submodule}', run_name='__main__')\n"
)


def session_conf(total_memory, total_vcpu):
    return {
        "spark.yarn.queue": QUEUE,
        "spark.synthmart.total_memory": str(total_memory),
        "spark.synthmart.total_vcpu": str(total_vcpu),
        "spark.synthmart.model_version": MODEL_VERSION,
        "spark.sql.shuffle.partitions": "2000",
    }


def livy_task(dag, task_id, submodule, total_memory, total_vcpu, hours):
    return LivySessionOperator(
        task_id=task_id,
        dag=dag,
        livy_conn_id=LIVY_CONN_ID,
        submodule=submodule,
        model_version=MODEL_VERSION,
        total_memory=total_memory,
        total_vcpu=total_vcpu,
        code=SESSION_CODE.format(submodule=submodule),
        py_files=PY_FILES,
        proxy_user=PROXY_USER,
        conf=session_conf(total_memory, total_vcpu),
        polling_interval=300,
        execution_timeout=datetime.timedelta(hours=hours),
    )


def build_dag():
    dag = DAG(
        dag_id=DAG_ID,
        default_args=default_args,
        schedule_interval="0 6 3 * *",          # 3rd of the month, after the month-end profitability load
        start_date=datetime.datetime(2025, 1, 1),
        catchup=False,
        tags=["synthmart", "livy", "retention"],
    )

    score = livy_task(dag, "score_retention_model", "synthmart.retention_model.model_scoring_rfc_shap",
                      300, 50, hours=14)
    copy = livy_task(dag, "refresh_retention_daily_copy", "synthmart.retention_model.createtables",
                     100, 5, hours=1)

    score >> copy
    return dag


if DAG is not None and LivySessionOperator is not None:
    dag = build_dag()
else:
    dag = None
