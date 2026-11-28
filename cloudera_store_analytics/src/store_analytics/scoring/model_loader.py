"""
Load model artifacts published under ``/data/synthmart/models/<model>/<version>/``.

Artifact types (``artifact_type`` in models.yaml):

``pickle``             churn_gbt 4.x/5.x - a dict with ``base_score``, ``learning_rate``,
                       ``features``, ``calibration``, ``score_bands`` and ``trees`` (nested dicts
                       ``{feature, threshold, gain, value, left, right}``; leaves only carry
                       ``value``).  Turned into a :class:`TreeEnsembleModel` that is evaluated in
                       pure Python, so the executors need neither sklearn nor numpy.
``coefficients_json``  propensity_category (one-vs-rest logistic coefficients ->
                       :class:`LinearScoringModel`) and demand_gbt (per-category ridge
                       coefficients, returned as the raw payload for demand_forecast_scoring).
``centroids_json``     store_clustering_kmeans -> :class:`CentroidModel`.
``spark_ml`` / ``mllib`` loaded straight from HDFS with :func:`load_spark_ml_model` /
                       :func:`load_mllib_model`.

File artifacts are copied to the driver's local model cache (``paths.local_model_cache``)
and checked against the sha256 in the manifest before they are opened.
"""
import hashlib
import json
import logging
import math
import os
import pickle
import shutil

from store_analytics.common.exceptions import ModelLoadError
from store_analytics.scoring.model_registry import ModelRegistry

LOG = logging.getLogger(__name__)

TREE_MODEL_KEYS = ("base_score", "learning_rate", "features", "trees")
_HASH_CHUNK = 1024 * 1024


def _is_missing(value):
    if value is None:
        return True
    try:
        return math.isnan(value)
    except TypeError:
        return False


def _sigmoid(x):
    if x >= 0:
        return 1.0 / (1.0 + math.exp(-x))
    z = math.exp(x)
    return z / (1.0 + z)


def file_sha256(path):
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for chunk in iter(lambda: handle.read(_HASH_CHUNK), b""):
            digest.update(chunk)
    return digest.hexdigest()


# ---------------------------------------------------------------------------------------
# scorable models
# ---------------------------------------------------------------------------------------
class TreeEnsembleModel(object):
    """Additive tree ensemble on the logit scale (churn_gbt 4.x / 5.x pickles).

    A row goes left when ``x < threshold``; a missing value (None/NaN) goes right unless the
    node carries ``"missing": "left"`` (5.x trees trained with learned missing directions).
    Every node keeps its Newton value, which is what :meth:`contributions` decomposes.
    """

    def __init__(self, trees, base_score, learning_rate, features, calibration=None, score_bands=None,
                 metadata=None):
        if not trees:
            raise ModelLoadError("tree ensemble has no trees")
        self.features = [str(f) for f in features]
        self._index = dict((name, i) for i, name in enumerate(self.features))
        self.trees = [self._normalize(tree) for tree in trees]
        self.base_score = float(base_score)
        self.learning_rate = float(learning_rate)
        self.calibration = dict(calibration or {})
        self.score_bands = dict(score_bands or {})
        self.metadata = dict(metadata or {})

    @classmethod
    def from_dict(cls, payload):
        missing = [key for key in TREE_MODEL_KEYS if key not in payload]
        if missing:
            raise ModelLoadError("pickled model lacks key(s) %s" % ", ".join(missing))
        metadata = dict((k, v) for k, v in payload.items()
                        if k not in TREE_MODEL_KEYS + ("calibration", "score_bands"))
        return cls(payload["trees"], payload["base_score"], payload["learning_rate"], payload["features"],
                   calibration=payload.get("calibration"), score_bands=payload.get("score_bands"),
                   metadata=metadata)

    def _normalize(self, node):
        """Copy a tree, resolving feature names to indices and validating the shape."""
        stack, root = [(node, None, None)], None
        while stack:
            source, parent, side = stack.pop()
            if "value" not in source:
                raise ModelLoadError("tree node without value: %r" % sorted(source))
            copy = {"value": float(source["value"])}
            if "feature" in source:
                feature = source["feature"]
                if not isinstance(feature, int):
                    if feature not in self._index:
                        raise ModelLoadError("tree splits on unknown feature %r" % (feature,))
                    feature = self._index[feature]
                if feature < 0 or feature >= len(self.features):
                    raise ModelLoadError("tree feature index %d out of range" % feature)
                copy["feature"] = feature
                copy["threshold"] = float(source["threshold"])
                copy["gain"] = float(source.get("gain") or 0.0)
                copy["missing_left"] = str(source.get("missing", "right")).lower() == "left"
                stack.append((source["right"], copy, "right"))
                stack.append((source["left"], copy, "left"))
            if parent is None:
                root = copy
            else:
                parent[side] = copy
        return root

    @property
    def n_trees(self):
        return len(self.trees)

    def _row_values(self, row):
        if isinstance(row, dict):
            return [row.get(name) for name in self.features]
        values = list(row)
        if len(values) != len(self.features):
            raise ValueError("expected %d feature values, got %d" % (len(self.features), len(values)))
        return values

    @staticmethod
    def _goes_left(node, value):
        if _is_missing(value):
            return node["missing_left"]
        return float(value) < node["threshold"]

    def predict_margin(self, row):
        values = self._row_values(row)
        total = 0.0
        for tree in self.trees:
            node = tree
            while "feature" in node:
                node = node["left"] if self._goes_left(node, values[node["feature"]]) else node["right"]
            total += node["value"]
        return self.base_score + self.learning_rate * total

    def predict_margins(self, rows):
        return [self.predict_margin(row) for row in rows]

    def predict_proba(self, row):
        """Calibrated probability when the pickle carries a Platt block, else sigmoid(margin)."""
        margin = self.predict_margin(row)
        if self.calibration.get("method") == "platt":
            z = float(self.calibration["a"]) * margin + float(self.calibration["b"])
            return _sigmoid(-z)
        return _sigmoid(margin)

    def contributions(self, row):
        """``(bias, [contribution per feature])`` with ``bias + sum(contributions) == margin``."""
        values = self._row_values(row)
        contrib = [0.0] * len(self.features)
        bias = self.base_score
        for tree in self.trees:
            node = tree
            bias += self.learning_rate * node["value"]
            while "feature" in node:
                child = node["left"] if self._goes_left(node, values[node["feature"]]) else node["right"]
                contrib[node["feature"]] += self.learning_rate * (child["value"] - node["value"])
                node = child
        return bias, contrib

    def feature_importance(self):
        """Total split gain per feature name, sorted descending."""
        gains = dict((name, 0.0) for name in self.features)
        for tree in self.trees:
            stack = [tree]
            while stack:
                node = stack.pop()
                if "feature" in node:
                    gains[self.features[node["feature"]]] += node["gain"]
                    stack.extend((node["left"], node["right"]))
        return sorted(gains.items(), key=lambda item: -item[1])


class LinearScoringModel(object):
    """Logistic coefficients from a ``coefficients.json`` (propensity_category 2.x).

    Multi-class payloads are one-vs-rest: ``intercepts`` / ``coefficients`` keyed by class.
    A binary payload uses ``intercept`` and ``coefficients`` as a list or a feature->weight
    map and gets the single class ``"positive"``.  Inputs pass through ``transform`` in the
    order the training notebook applied it: fill_zero, fill_median, log1p, standardize.
    """

    def __init__(self, features, intercepts, coefficients, transform=None, base_rates=None, ranking=None,
                 link="logistic"):
        self.features = [str(f) for f in features]
        self.classes = list(intercepts)
        self.intercepts = dict((c, float(v)) for c, v in intercepts.items())
        self.coefficients = {}
        for cls in self.classes:
            weights = coefficients[cls]
            if isinstance(weights, dict):
                weights = [float(weights.get(name, 0.0)) for name in self.features]
            if len(weights) != len(self.features):
                raise ModelLoadError("class %s has %d coefficients for %d features"
                                     % (cls, len(weights), len(self.features)))
            self.coefficients[cls] = [float(w) for w in weights]
        transform = dict(transform or {})
        self.fill_zero = set(transform.get("fill_zero") or [])
        self.fill_median = dict(transform.get("fill_median") or {})
        self.log1p = set(transform.get("log1p") or [])
        self.mean = list(transform.get("mean") or [])
        self.std = list(transform.get("std") or [])
        if self.mean and len(self.mean) != len(self.features):
            raise ModelLoadError("transform.mean has %d entries for %d features" % (len(self.mean), len(self.features)))
        self.base_rates = dict((c, float(v)) for c, v in (base_rates or {}).items())
        self.ranking = ranking or "probability"
        if link not in ("logistic", "identity"):
            raise ModelLoadError("unsupported link %r" % link)
        self.link = link

    @classmethod
    def from_dict(cls, payload):
        if "categories" in payload:
            raise ModelLoadError("payload is a per-category demand coefficient file, not a scoring model")
        features = payload.get("features")
        if not features:
            raise ModelLoadError("coefficients payload has no features")
        if "intercepts" in payload:
            intercepts = payload["intercepts"]
            coefficients = payload["coefficients"]
            if payload.get("classes"):
                ordered = [c for c in payload["classes"] if c in intercepts]
                intercepts = dict((c, intercepts[c]) for c in ordered)
        else:
            intercepts = {"positive": payload.get("intercept", 0.0)}
            coefficients = {"positive": payload["coefficients"]}
        return cls(features, intercepts, coefficients, transform=payload.get("transform"),
                   base_rates=payload.get("base_rates"), ranking=payload.get("ranking"),
                   link=payload.get("link", "logistic"))

    def transform_row(self, row):
        values = [row.get(name) for name in self.features] if isinstance(row, dict) else list(row)
        out = []
        for i, name in enumerate(self.features):
            value = values[i]
            if _is_missing(value):
                if name in self.fill_zero:
                    value = 0.0
                elif name in self.fill_median:
                    value = self.fill_median[name]
                else:
                    value = 0.0
            value = float(value)
            if name in self.log1p:
                value = math.log1p(max(value, 0.0))
            if self.mean:
                std = float(self.std[i]) if self.std and float(self.std[i]) > 0 else 1.0
                value = (value - float(self.mean[i])) / std
            out.append(value)
        return out

    def decision_function(self, row):
        z = self.transform_row(row)
        return dict((cls, self.intercepts[cls] + sum(w * x for w, x in zip(self.coefficients[cls], z)))
                    for cls in self.classes)

    def predict_proba(self, row):
        scores = self.decision_function(row)
        if self.link == "identity":
            return scores
        return dict((cls, _sigmoid(value)) for cls, value in scores.items())

    def contributions(self, row, cls):
        z = self.transform_row(row)
        return [w * x for w, x in zip(self.coefficients[cls], z)]


class CentroidModel(object):
    """k-means centroids in standardized space (store_clustering_kmeans)."""

    def __init__(self, features, centroids, transform=None, labels=None):
        self.features = list(features)
        self.centroids = [[float(v) for v in row] for row in centroids]
        if any(len(row) != len(self.features) for row in self.centroids):
            raise ModelLoadError("centroid dimension does not match %d features" % len(self.features))
        transform = dict(transform or {})
        self.log1p = set(transform.get("log1p") or [])
        self.mean = list(transform.get("mean") or [0.0] * len(self.features))
        self.std = list(transform.get("std") or [1.0] * len(self.features))
        self.labels = dict((int(k), v) for k, v in (labels or {}).items())

    @classmethod
    def from_dict(cls, payload):
        return cls(payload["features"], payload["centroids"], payload.get("transform"), payload.get("labels"))

    def assign(self, row):
        values = [row.get(name) for name in self.features] if isinstance(row, dict) else list(row)
        point = []
        for i, name in enumerate(self.features):
            value = 0.0 if _is_missing(values[i]) else float(values[i])
            if name in self.log1p:
                value = math.log1p(max(value, 0.0))
            std = float(self.std[i]) or 1.0
            point.append((value - float(self.mean[i])) / std)
        distances = [sum((p - c) ** 2 for p, c in zip(point, centroid)) for centroid in self.centroids]
        best = min(range(len(distances)), key=distances.__getitem__)
        return best, self.labels.get(best)


class ModelBundle(object):
    """A loaded model with the metadata the scoring jobs need."""

    def __init__(self, name, version, family, artifact_type, model, manifest=None, local_path=None,
                 remote_path=None, role="champion", spec=None):
        self.name = name
        self.version = version
        self.family = family
        self.artifact_type = artifact_type
        self.model = model
        self.manifest = dict(manifest or {})
        self.local_path = local_path
        self.remote_path = remote_path
        self.role = role
        self.spec = spec

    @property
    def is_champion(self):
        return self.role == "champion"

    @property
    def features(self):
        model_features = getattr(self.model, "features", None)
        if model_features:
            return list(model_features)
        if isinstance(self.model, dict) and self.model.get("features"):
            return list(self.model["features"])
        if self.manifest.get("features"):
            return list(self.manifest["features"])
        return list(self.spec.features) if self.spec is not None else []

    @property
    def calibration(self):
        """Pickle calibration wins over models.yaml (the constants are fitted with the trees)."""
        own = getattr(self.model, "calibration", None)
        if own:
            return dict(own)
        if self.spec is None:
            return {}
        if self.role == "challenger" and self.spec.get("challenger_calibration"):
            return dict(self.spec.get("challenger_calibration"))
        return dict(self.spec.calibration)

    @property
    def score_bands(self):
        if self.spec is not None and self.spec.score_bands:
            return dict(self.spec.score_bands)
        return dict(getattr(self.model, "score_bands", None) or {})

    def describe(self):
        return "%s %s (%s, %s, %d features)" % (self.name, self.version, self.role, self.artifact_type,
                                                len(self.features))

    def __repr__(self):
        return "<ModelBundle %s>" % self.describe()


# ---------------------------------------------------------------------------------------
# Spark-native models
# ---------------------------------------------------------------------------------------
def load_spark_ml_model(path, model_class=None):
    """Load a pyspark.ml model directory (PipelineModel unless ``model_class`` is given)."""
    if model_class is None:
        from pyspark.ml import PipelineModel
        model_class = PipelineModel
    try:
        return model_class.load(path)
    except Exception as exc:
        raise ModelLoadError("cannot load Spark ML model: %s" % exc, path=path)


def load_mllib_model(sc, path, model_class=None):
    """Load an RDD-based ``pyspark.mllib`` model saved with ``model.save(sc, path)``."""
    if model_class is None:
        from pyspark.mllib.classification import LogisticRegressionModel
        model_class = LogisticRegressionModel
    try:
        return model_class.load(sc, path)
    except Exception as exc:
        raise ModelLoadError("cannot load MLlib model: %s" % exc, path=path)


# ---------------------------------------------------------------------------------------
# loader
# ---------------------------------------------------------------------------------------
class ModelLoader(object):
    """Resolve, download, verify and open model artifacts."""

    def __init__(self, config, registry=None, hdfs_client=None):
        self.config = config
        self.registry = registry or ModelRegistry(config, hdfs_client=hdfs_client)
        self._hdfs = hdfs_client

    @property
    def hdfs(self):
        if self._hdfs is None:
            self._hdfs = self.registry.hdfs
        return self._hdfs

    def fetch(self, name, version, manifest=None):
        """Copy the artifact file to the local cache (reusing a verified copy) and return its path."""
        remote = self.registry.artifact_path(name, version)
        local_dir = self.registry.local_cache_dir(name, version)
        local = os.path.join(local_dir, os.path.basename(remote))
        expected = (manifest or {}).get("sha256")
        verify = self.registry.setting(name, "verify_checksum", True)
        if os.path.isfile(local) and (not expected or not verify or file_sha256(local) == expected):
            LOG.info("Using cached artifact %s", local)
            return local
        if not self.hdfs.exists(remote):
            raise ModelLoadError("artifact not found in HDFS", model_name=name, version=version, path=remote)
        if os.path.isdir(local_dir):
            shutil.rmtree(local_dir)
        os.makedirs(local_dir)
        LOG.info("Downloading %s -> %s", remote, local)
        self.hdfs.get(remote, local)
        if expected and verify:
            actual = file_sha256(local)
            if actual != expected:
                os.remove(local)
                raise ModelLoadError("checksum mismatch (expected %s, got %s)" % (expected[:12], actual[:12]),
                                     model_name=name, version=version, path=remote)
        return local

    def load(self, name, version=None, spark=None):
        """Return a :class:`ModelBundle` for ``name`` (champion when ``version`` is None)."""
        spec = self.registry.get_model(name)
        version = self.registry.resolve_version(name, version)
        role = spec.role_of(version)
        manifest = self.registry.load_manifest(name, version)
        for problem in self.registry.validate_manifest(name, version, manifest):
            LOG.warning("%s %s: %s", name, version, problem)
        remote = self.registry.artifact_path(name, version)
        local = None
        if spec.artifact_type == "pickle":
            local = self.fetch(name, version, manifest)
            model = self._from_pickle(self._unpickle(local, name, version), name, version)
        elif spec.artifact_type == "coefficients_json":
            local = self.fetch(name, version, manifest)
            payload = self._read_json(local, name, version)
            model = payload if spec.family == "demand" else LinearScoringModel.from_dict(payload)
        elif spec.artifact_type == "centroids_json":
            local = self.fetch(name, version, manifest)
            model = CentroidModel.from_dict(self._read_json(local, name, version))
        elif spec.artifact_type == "spark_ml":
            model = load_spark_ml_model(self.registry.paths.qualify(remote))
        elif spec.artifact_type == "mllib":
            if spark is None:
                raise ModelLoadError("MLlib models need a SparkContext", model_name=name, version=version)
            model = self._load_mllib_per_class(spark, spec, remote)
        else:
            raise ModelLoadError("unsupported artifact_type %r" % spec.artifact_type, model_name=name,
                                 version=version)
        bundle = ModelBundle(name, version, spec.family, spec.artifact_type, model, manifest=manifest,
                             local_path=local, remote_path=remote, role=role, spec=spec)
        LOG.info("Loaded %s", bundle.describe())
        return bundle

    def _load_mllib_per_class(self, spark, spec, remote):
        """MLlib propensity models are saved one binary model per class under ``<dir>/<CLASS>``."""
        sc = spark.sparkContext if hasattr(spark, "sparkContext") else spark
        if not spec.classes:
            return load_mllib_model(sc, self.registry.paths.qualify(remote))
        models = {}
        for cls in spec.classes:
            models[cls] = load_mllib_model(sc, self.registry.paths.qualify("%s/%s" % (remote, cls)))
        return models

    @staticmethod
    def _unpickle(local_path, name, version):
        try:
            with open(local_path, "rb") as fh:
                return pickle.load(fh)
        except UnicodeDecodeError:
            # 3.x artifacts were pickled by the Python 2.7 training box
            with open(local_path, "rb") as fh:
                return pickle.load(fh, encoding="latin1")
        except (pickle.UnpicklingError, EOFError, AttributeError, ImportError) as exc:
            raise ModelLoadError("cannot unpickle artifact: %s" % exc, model_name=name, version=version,
                                 path=local_path)

    @staticmethod
    def _from_pickle(payload, name, version):
        if isinstance(payload, dict) and "trees" in payload:
            return TreeEnsembleModel.from_dict(payload)
        if hasattr(payload, "predict_proba"):
            LOG.warning("%s %s is a pickled estimator object; it only scores where its library is installed",
                        name, version)
            return payload
        raise ModelLoadError("unrecognised pickle content (%s)" % type(payload).__name__, model_name=name,
                             version=version)

    @staticmethod
    def _read_json(local_path, name, version):
        try:
            with open(local_path, "r", encoding="utf-8") as handle:
                return json.load(handle)
        except ValueError as exc:
            raise ModelLoadError("artifact is not valid JSON: %s" % exc, model_name=name, version=version,
                                 path=local_path)
