import os, json, time
import pickle

import joblib

from synthmart.ml_model import config
from synthmart.ml_model.config import spark_model_config


def local_model_path(name=None):
    # models/ sits next to the repo root when running from the workbench
    return name or spark_model_config.sklearn_model_file


def save_sklearn_model(model, path=None, meta=None):
    path = local_model_path(path)
    d = os.path.dirname(path)
    if d and not os.path.exists(d):
        os.makedirs(d)
    joblib.dump(model, path)
    if meta is not None:
        with open(path + ".meta.json", "w") as fh:
            json.dump(meta, fh, indent=2, default=str)
    print("saved sklearn model ->", path)
    return path


def load_sklearn_model(path=None):
    path = local_model_path(path)
    try:
        return joblib.load(path)
    except Exception as e:  # older pickles were written with plain pickle
        print("joblib load failed (%s), trying pickle" % e)
        with open(path, "rb") as fh:
            return pickle.load(fh)


def spark_model_dir(kind="rfc", run_date=None):
    run_date = run_date or config.run_date
    base = "/tables/" + str(config.data_mart_name) + "/ATTRITION/ModelObj/"
    if kind == "pipeline":
        return base + "pipeline_" + run_date
    return base + "model_" + kind + run_date


def register_model(name, version, path, metrics=None):
    """Pushes model metadata to the registry. Prints only unless DRY_RUN=0."""
    payload = {
        "name": name,
        "version": version,
        "path": path,
        "metrics": metrics or {},
        "ts": int(time.time()),
    }
    if os.getenv("DRY_RUN", "1") != "0":
        print("DRY_RUN: would register", json.dumps(payload, default=str))
        return payload
    # token is a placeholder, see config.MODEL_REGISTRY_TOKEN
    headers = {"Authorization": "Bearer " + config.MODEL_REGISTRY_TOKEN}
    print("registry call disabled in this repo", config.MODEL_REGISTRY_URL, list(headers))
    return payload


def list_local_models(model_dir="models"):
    # newest first
    if not os.path.isdir(model_dir):
        return []
    files = [os.path.join(model_dir, f) for f in os.listdir(model_dir) if f.endswith(".pkl")]
    return sorted(files, key=os.path.getmtime, reverse=True)


def read_model_meta(path=None):
    path = local_model_path(path) + ".meta.json"
    if not os.path.exists(path):
        return {}
    with open(path) as fh:
        return json.load(fh)


def write_metrics_json(metrics, name):
    out = os.path.join(spark_model_config.plot_dir, "..", name + "_metrics.json")
    with open(out, "w") as fh:
        json.dump(metrics, fh, indent=2, default=str)
    return out
