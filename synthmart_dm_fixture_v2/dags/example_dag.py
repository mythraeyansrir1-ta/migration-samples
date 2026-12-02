"""Airflow DAG: retention model training and monthly scoring through a Livy session.

train (submodule synthmart.training) -> score (submodule synthmart.retention_model.model_scoring_rfc_shap)

The Livy session operator opens an interactive PySpark session on the cluster (connection
`livy_synthmart`, livy-dev.synthcorp.invalid:8998), runs the submodule as __main__ and closes the session.
No Oozie in this repo; this DAG replaced the old coordinator.
"""
import datetime

try:
    from airflow import DAG
    from synthcorp_airflow.operators.livy_session import LivySessionOperator
except ImportError:  # lets the file be imported / linted without Airflow installed
    DAG = None
    LivySessionOperator = None


# Creating variables
DAG_ID = "synthmart_retention_model"
LIVY_CONN_ID = "livy_synthmart"
LIVY_HOST = "livy-dev.synthcorp.invalid:8998"     # documentation only, Airflow uses the connection
PROXY_USER = "svc_synthmart_CHANGE_ME"
APP_ROOT = "hdfs://synthns/user/svc_synthmart/apps/synthmart/"
PY_FILES = [APP_ROOT + "synthmart.zip"]
QUEUE = "root.synthmart"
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
    }


def build_dag():
    dag = DAG(
        dag_id=DAG_ID,
        default_args=default_args,
        schedule_interval="0 8 3 * *",          # 3rd of the month, after the month-end snapshots land
        start_date=datetime.datetime(2025, 1, 1),
        catchup=False,
        tags=["synthmart", "livy", "retention"],
    )

    train = LivySessionOperator(
        task_id="train_retention_model",
        dag=dag,
        livy_conn_id=LIVY_CONN_ID,
        submodule="synthmart.training",
        model_version=MODEL_VERSION,
        total_memory=20,
        total_vcpu=5,
        code=SESSION_CODE.format(submodule="synthmart.training"),
        py_files=PY_FILES,
        proxy_user=PROXY_USER,
        conf=session_conf(20, 5),
        polling_interval=60,
    )

    score = LivySessionOperator(
        task_id="score_retention_model",
        dag=dag,
        livy_conn_id=LIVY_CONN_ID,
        submodule="synthmart.retention_model.model_scoring_rfc_shap",
        model_version=MODEL_VERSION,
        total_memory=20,
        total_vcpu=5,
        code=SESSION_CODE.format(submodule="synthmart.retention_model.model_scoring_rfc_shap"),
        py_files=PY_FILES,
        proxy_user=PROXY_USER,
        conf=session_conf(20, 5),
        polling_interval=60,
    )

    train >> score
    return dag


if DAG is not None and LivySessionOperator is not None:
    dag = build_dag()
else:
    dag = None
