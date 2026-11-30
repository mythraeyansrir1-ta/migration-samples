# The Livy DAG must import on a box without Airflow (CI, laptops): dag is None there and the
# helper functions still work. When airflow IS installed, the DAG gets built and checked too.
import importlib.util
import os

import pytest

DAG_FILE = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "dags", "synthmart_livy_dag.py")


@pytest.fixture(scope="module")
def dag_mod():
    spec = importlib.util.spec_from_file_location("synthmart_livy_dag", DAG_FILE)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_dag_file_exists():
    assert os.path.exists(DAG_FILE)


def test_imports_without_airflow(dag_mod):
    try:
        import airflow  # noqa: F401
        pytest.skip("airflow is installed here, see test_dag_built_with_airflow")
    except ImportError:
        pass
    assert dag_mod.DAG is None
    assert dag_mod.LivyOperator is None
    assert dag_mod.dag is None


def test_ids_and_hosts(dag_mod):
    assert dag_mod.DAG_ID == "synthmart_livy_monthly"
    assert dag_mod.LIVY_HOST.split(":")[0].endswith(".invalid")
    assert "CHANGE_ME" in dag_mod.PROXY_USER


def test_py_files_under_app_root(dag_mod):
    assert all(p.startswith(dag_mod.APP_ROOT) for p in dag_mod.PY_FILES)
    assert dag_mod.PY_FILES[0].endswith("synthmart.zip")


def test_livy_args(dag_mod):
    args = dag_mod.livy_args(["--submodule", "x"])
    assert args[:2] == ["--model_name", "{{ params.model_name }}"]
    assert args[-2:] == ["--submodule", "x"]
    assert dag_mod.livy_args() == args[:-2]


def test_livy_conf(dag_mod):
    conf = dag_mod.livy_conf()
    assert conf["spark.yarn.queue"] == dag_mod.QUEUE
    assert conf["spark.sql.sources.partitionOverwriteMode"] == "dynamic"
    assert dag_mod.livy_conf("64")["spark.synthmart.total_memory"] == "64"


def test_task_specs_point_at_real_files(dag_mod, repo_root):
    for task_id, entry, extra in dag_mod.TASK_SPECS:
        path = os.path.join(repo_root, "src", "synthmart", entry)
        assert os.path.exists(path), (task_id, entry)


def test_task_order(dag_mod):
    ids = [t[0] for t in dag_mod.TASK_SPECS]
    assert ids == ["train_model", "score_model", "score_shap", "load_iq"]


def test_default_params_match_training_defaults(dag_mod):
    pytest.importorskip("pyspark")
    from synthmart import training
    p = dag_mod.DEFAULT_PARAMS
    assert p["submodule"] in training.TRAINING_MODULES
    assert training.MODEL_DEFAULTS[p["model_name"]] == p["submodule"]


def test_default_args(dag_mod):
    assert dag_mod.default_args["retries"] >= 1
    assert dag_mod.default_args["depends_on_past"] is False


def test_dag_built_with_airflow(dag_mod):
    pytest.importorskip("airflow")
    pytest.importorskip("airflow.providers.apache.livy")
    d = dag_mod.build_dag()
    assert d.dag_id == dag_mod.DAG_ID
    assert len(d.tasks) == len(dag_mod.TASK_SPECS)
