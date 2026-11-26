"""Load persisted Spark ML pipelines from /user/analytics/models."""

from pyspark.ml import PipelineModel

from synthmart.common.paths import model_path
from synthmart.scoring.model_registry import ModelRegistry

MODEL_ROOT = "/user/analytics/models"


def resolve_version(registry, model_name, version=None):
    if version:
        return version
    entry = registry.champion(model_name) or registry.latest(model_name)
    if entry is None:
        raise LookupError("no registered versions for %s" % model_name)
    return entry["version"]


def resolve_path(model_name, version=None, registry=None):
    registry = registry or ModelRegistry().load()
    version = resolve_version(registry, model_name, version)
    return version, model_path(model_name, version)


def load_model(model_name, version=None, registry=None):
    version, path = resolve_path(model_name, version, registry)
    return version, PipelineModel.load(path)
