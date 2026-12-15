"""Airflow DAG: monthly synthmart model refresh through Livy.

train (ml_model.train_attrition_model) -> score + shap (ml_model.score_attrition)
-> monitoring (ml_model.monitoring) -> IQ load (iq_pipelines.run_iq_loads)

The Livy connection `livy_synthmart` points at livy-dev.synthcorp.invalid:8998 (prod has
its own connection with the same id). Jobs run as a proxy user; the service account below is
a placeholder until the platform team issues the real one.
"""
import datetime

try:
    from airflow import DAG
    from airflow.providers.apache.livy.operators.livy import LivyOperator
except ImportError:  # lets the file be imported / linted without Airflow installed
    DAG = None
    LivyOperator = None


# Creating variables
DAG_ID = "synthmart_livy_monthly"
LIVY_CONN_ID = "livy_synthmart"
LIVY_HOST = "livy-dev.synthcorp.invalid:8998"     # documentation only, Airflow uses the connection
PROXY_USER = "svc_synthmart_CHANGE_ME"
APP_ROOT = "hdfs://synthns/user/svc_synthmart/apps/synthmart/"
PY_FILES = [APP_ROOT + "synthmart.zip"]
QUEUE = "root.synthmart"

DEFAULT_PARAMS = {
    "model_name": "attrition",
    "submodule": "spark",          # train_attrition_model --job spark|sklearn|tune|all
    "total_memory": 200,
    "total_vcpu": 10,
}

default_args = {
    "owner": "synthmart",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": datetime.timedelta(minutes=15),
    "email_on_failure": False,
}


def livy_args(extra=None):
    # the ml entry points only take --job/--run-date; sizing goes through livy_conf below
    # args = ["--model_name", "{{ params.model_name }}", "--total_memory", "{{ params.total_memory }}"]
    return ["--run-date", "{{ ds }}"] + (extra or [])


def livy_conf(memory_param="{{ params.total_memory }}"):
    return {
        "spark.yarn.queue": QUEUE,
        "spark.sql.sources.partitionOverwriteMode": "dynamic",
        "spark.synthmart.total_memory": memory_param,
        "spark.synthmart.total_vcpu": "{{ params.total_vcpu }}",
        "spark.synthmart.model_name": "{{ params.model_name }}",
    }


TASK_SPECS = [
    # (task_id, entry file, extra args)
    ("train_model", "ml_model/train_attrition_model.py", ["--job", "{{ params.submodule }}"]),
    ("score_model", "ml_model/score_attrition.py", ["--job", "score"]),
    ("score_shap", "ml_model/score_attrition.py", ["--job", "shap"]),
    ("monitor_model", "ml_model/monitoring.py", ["--job", "all"]),
    ("load_iq", "iq_pipelines/run_iq_loads.py", ["--env", "{{ var.value.get('synthmart_env', 'dev') }}",
                                                 "--memory", "{{ params.total_memory }}",
                                                 "--vcpu", "{{ params.total_vcpu }}"]),
]


def build_dag():
    dag = DAG(
        dag_id=DAG_ID,
        default_args=default_args,
        schedule_interval="0 6 2 * *",          # 2nd of the month, after month-end features
        start_date=datetime.datetime(2025, 1, 1),
        catchup=False,
        params=DEFAULT_PARAMS,
        tags=["synthmart", "livy", "ml"],
    )
    tasks = {}
    for task_id, entry, extra in TASK_SPECS:
        tasks[task_id] = LivyOperator(
            task_id=task_id,
            dag=dag,
            livy_conn_id=LIVY_CONN_ID,
            file=APP_ROOT + entry,
            py_files=PY_FILES,
            args=livy_args(extra) if entry.startswith("ml_model/") else extra,
            proxy_user=PROXY_USER,
            conf=livy_conf(),
            executor_cores=4,
            num_executors=10,
            polling_interval=60,
        )
    tasks["train_model"] >> tasks["score_model"] >> tasks["score_shap"] >> tasks["monitor_model"] >> tasks["load_iq"]
    return dag


if DAG is not None and LivyOperator is not None:
    dag = build_dag()
else:
    dag = None
