"""
Model registry backed by ``config/models.yaml``.

The registry answers three questions for the scoring jobs and the modeling notebooks:

* which version of a model is champion / challenger (``resolve_version``),
* where its artifact and manifest live in HDFS (``artifact_path``, ``manifest_path``), and
* how its output is post-processed (calibration constants, score bands, top drivers).

Artifacts themselves are opened by :mod:`store_analytics.scoring.model_loader`.  The only
files read here are the JSON manifests written next to each artifact by the training
notebooks - JSON manifests, never unpickled here - so the registry can be used safely from
any edge-node shell to inspect what is deployed::

    registry = ModelRegistry(load_config("prod"))
    registry.artifact_path("churn_gbt", "4.2.0")
    # '/data/synthmart/models/churn_gbt/4.2.0/model.pkl'
    registry.load_manifest("churn_gbt")["metrics"]["test_auc"]

Promotion decisions taken by ChampionChallengerJob are stored as JSON records under
``<model_root>/<model>/promotions/`` (see :meth:`ModelRegistry.write_promotion_record`); the
champion version itself only changes through a models.yaml release.
"""
import json
import logging
import os
import posixpath
import re
import tempfile

from store_analytics.common.exceptions import ConfigError, ModelLoadError

LOG = logging.getLogger(__name__)

FAMILIES = ("churn", "propensity", "propensity_legacy", "demand", "clustering")
ARTIFACT_TYPES = ("pickle", "spark_ml", "mllib", "coefficients_json", "centroids_json")
ROLES = ("champion", "challenger")

#: file name inside the model directory when a model block has no artifact_path
DEFAULT_ARTIFACT_FILES = {
    "pickle": "model.pkl",
    "spark_ml": "spark_ml_model",
    "mllib": "mllib_model",
    "coefficients_json": "coefficients.json",
    "centroids_json": "centroids.json",
}
DEFAULT_MANIFEST_NAME = "manifest.json"
#: keys of models.yaml that are not model blocks
RESERVED_KEYS = ("defaults",)

_VERSION_RE = re.compile(r"^(\d+(?:\.\d+)*)(?:[-.]?((?:rc|alpha|beta|a|b|dev)\.?\d*))?$", re.IGNORECASE)
_SAFE_COMPONENT_RE = re.compile(r"^[A-Za-z0-9_.\-]+$")


def version_key(version):
    """Sort key for model versions: ``4.2.0 < 5.0.0-rc1 < 5.0.0``, ``2022.03 < 2024.02``.

    Unparseable strings sort before every numeric version (and among themselves by text)
    so a stray ``tmp`` directory never becomes "latest".
    """
    text = str(version).strip()
    match = _VERSION_RE.match(text)
    if not match:
        return (0, (), 0, text)
    numbers = tuple(int(part) for part in match.group(1).split("."))
    while len(numbers) > 1 and numbers[-1] == 0:
        numbers = numbers[:-1]
    pre = match.group(2)
    if pre is None:
        return (1, numbers, 1, "")
    return (1, numbers, 0, pre.lower())


def is_pre_release(version):
    match = _VERSION_RE.match(str(version).strip())
    return bool(match and match.group(2))


def _check_component(value, what):
    text = str(value).strip()
    if not text or not _SAFE_COMPONENT_RE.match(text) or text in (".", ".."):
        raise ModelLoadError("invalid %s %r" % (what, value))
    return text


class ModelSpec(object):
    """One model block of models.yaml merged over ``models.defaults``."""

    def __init__(self, name, settings):
        self.name = name
        self.settings = dict(settings or {})
        self.family = self.settings.get("family")
        self.description = " ".join(str(self.settings.get("description") or "").split())
        self.champion_version = self._version_or_none(self.settings.get("champion_version"))
        self.challenger_version = self._version_or_none(self.settings.get("challenger_version"))
        self.artifact_type = self.settings.get("artifact_type")
        self.artifact_path_template = self.settings.get("artifact_path")
        self.manifest_path_template = self.settings.get("manifest_path")
        self.features = list(self.settings.get("features") or [])
        self.classes = list(self.settings.get("classes") or [])
        self.calibration = dict(self.settings.get("calibration") or {})
        self.score_bands = dict(self.settings.get("score_bands") or {})
        self.horizon_weeks = self.settings.get("horizon_weeks")
        self.k = self.settings.get("k")
        self.output_table = self.settings.get("output_table")
        self.min_auc_gain_for_promotion = self.settings.get("min_auc_gain_for_promotion")

    @staticmethod
    def _version_or_none(value):
        if value is None:
            return None
        text = str(value).strip()
        return text or None

    @property
    def has_challenger(self):
        return bool(self.challenger_version) and self.challenger_version != self.champion_version

    def get(self, key, default=None):
        value = self.settings.get(key, default)
        return default if value is None else value

    def versions(self):
        """Configured versions, champion first."""
        found = [self.champion_version]
        if self.has_challenger:
            found.append(self.challenger_version)
        return [v for v in found if v]

    def role_of(self, version):
        if version == self.champion_version:
            return "champion"
        if version == self.challenger_version:
            return "challenger"
        return "archived"

    def validate(self):
        """Return a list of configuration problems (empty when the block is usable)."""
        problems = []
        if self.family not in FAMILIES:
            problems.append("family %r not one of %s" % (self.family, ", ".join(FAMILIES)))
        if self.artifact_type not in ARTIFACT_TYPES:
            problems.append("artifact_type %r not one of %s" % (self.artifact_type, ", ".join(ARTIFACT_TYPES)))
        if not self.champion_version:
            problems.append("champion_version is not set")
        if self.artifact_path_template and "{version}" not in self.artifact_path_template:
            problems.append("artifact_path has no {version} placeholder")
        if self.family in ("churn", "propensity", "propensity_legacy") and not self.score_bands:
            problems.append("score_bands missing for a customer model")
        if self.family in ("propensity", "propensity_legacy") and not self.classes:
            problems.append("classes missing for a propensity model")
        if self.family == "demand" and not self.horizon_weeks:
            problems.append("horizon_weeks missing for a demand model")
        if self.family == "clustering" and not self.k:
            problems.append("k missing for a clustering model")
        if self.calibration and self.calibration.get("method") == "platt":
            for key in ("a", "b"):
                if not isinstance(self.calibration.get(key), (int, float)):
                    problems.append("calibration.%s must be numeric" % key)
        if self.score_bands:
            try:
                [float(v) for v in self.score_bands.values()]
            except (TypeError, ValueError):
                problems.append("score_bands lower bounds must be numeric")
        return problems

    def as_dict(self):
        return {
            "name": self.name, "family": self.family, "champion_version": self.champion_version,
            "challenger_version": self.challenger_version, "artifact_type": self.artifact_type,
            "features": list(self.features), "classes": list(self.classes), "output_table": self.output_table,
        }

    def __repr__(self):
        return "<ModelSpec %s family=%s champion=%s challenger=%s>" % (
            self.name, self.family, self.champion_version, self.challenger_version)


class ModelRegistry(object):
    """Read access to the ``models`` configuration section plus HDFS lookups.

    ``hdfs_client`` defaults to :class:`store_analytics.common.hdfs_utils.HdfsClient`; it is
    only needed for manifests, version listings and promotion records.
    """

    def __init__(self, config, hdfs_client=None):
        if config is None:
            raise ConfigError("ModelRegistry needs the job configuration")
        self.config = config
        self._hdfs = hdfs_client
        section = config.get("models") or {}
        if not isinstance(section, dict) or not section:
            raise ConfigError("configuration has no 'models' section (config/models.yaml missing?)", key="models")
        self.defaults = dict(section.get("defaults") or {})
        self._specs = {}
        for name, block in section.items():
            if name in RESERVED_KEYS:
                continue
            if not isinstance(block, dict):
                LOG.warning("models.%s is not a mapping; ignored", name)
                continue
            merged = dict(self.defaults)
            merged.update(block)
            self._specs[name] = ModelSpec(name, merged)
        self._paths = None

    # -- lookups --------------------------------------------------------------------------
    @property
    def hdfs(self):
        if self._hdfs is None:
            from store_analytics.common.hdfs_utils import HdfsClient
            self._hdfs = HdfsClient(self.config)
        return self._hdfs

    @property
    def paths(self):
        if self._paths is None:
            from store_analytics.common.path_registry import get_paths
            self._paths = get_paths(self.config)
        return self._paths

    def model_names(self):
        return sorted(self._specs)

    def get_model(self, name):
        try:
            return self._specs[name]
        except KeyError:
            raise ModelLoadError("model %r is not configured in models.yaml (known: %s)"
                                 % (name, ", ".join(self.model_names())), model_name=name)

    def models_for_family(self, family):
        return [self._specs[name] for name in self.model_names() if self._specs[name].family == family]

    def setting(self, name, key, default=None):
        """Model setting with the ``models.defaults`` fallback already applied."""
        return self.get_model(name).get(key, default)

    def validate(self):
        """``{model_name: [problems]}`` for every misconfigured model."""
        report = {}
        for name in self.model_names():
            problems = self._specs[name].validate()
            if problems:
                report[name] = problems
        return report

    def resolve_version(self, name, version=None):
        """Turn ``None`` / ``"champion"`` / ``"challenger"`` / an explicit version into a version."""
        spec = self.get_model(name)
        if version is None or str(version).lower() == "champion":
            if not spec.champion_version:
                raise ModelLoadError("no champion_version configured", model_name=name)
            return spec.champion_version
        if str(version).lower() == "challenger":
            if not spec.has_challenger:
                raise ModelLoadError("no challenger_version configured", model_name=name)
            return spec.challenger_version
        return _check_component(version, "model version")

    # -- paths ------------------------------------------------------------------------------
    def model_dir(self, name, version=None):
        version = self.resolve_version(name, version)
        return self.paths.model_dir(_check_component(name, "model name"), version)

    def _render(self, template, name, version):
        rendered = template.replace("{model_name}", name).replace("{version}", version)
        if "${" in rendered:
            raise ConfigError("unresolved reference in models.%s path %r" % (name, template),
                              key="models.%s" % name)
        return rendered

    def artifact_path(self, name, version=None):
        """Full HDFS path of the artifact (file or model directory) of ``name``/``version``."""
        spec = self.get_model(name)
        version = self.resolve_version(name, version)
        if spec.artifact_path_template:
            return self._render(spec.artifact_path_template, name, version)
        file_name = DEFAULT_ARTIFACT_FILES.get(spec.artifact_type)
        if file_name is None:
            raise ModelLoadError("cannot derive artifact path for artifact_type %r" % spec.artifact_type,
                                 model_name=name, version=version)
        return self.paths.model_artifact(name, version, file_name)

    def manifest_path(self, name, version=None):
        spec = self.get_model(name)
        version = self.resolve_version(name, version)
        if spec.manifest_path_template:
            return self._render(spec.manifest_path_template, name, version)
        manifest_name = spec.get("manifest_name", DEFAULT_MANIFEST_NAME)
        return posixpath.join(self.model_dir(name, version), manifest_name)

    def local_cache_dir(self, name, version=None):
        version = self.resolve_version(name, version)
        root = self.config.get("paths.local_model_cache") or os.path.join(tempfile.gettempdir(), "synthmart_models")
        return os.path.join(root, _check_component(name, "model name"), version)

    def evaluation_dir(self, name):
        return posixpath.join(self.paths.model_root, _check_component(name, "model name"), "evaluations")

    def promotions_dir(self, name):
        return posixpath.join(self.paths.model_root, _check_component(name, "model name"), "promotions")

    # -- HDFS lookups ------------------------------------------------------------------------
    def list_versions(self, name):
        """Versions present in HDFS under ``<model_root>/<name>``, oldest first."""
        base = posixpath.join(self.paths.model_root, _check_component(name, "model name"))
        versions = []
        for entry in self.hdfs.ls(base):
            leaf = posixpath.basename(str(entry).rstrip("/"))
            if leaf in ("evaluations", "promotions") or leaf.startswith(("_", ".")):
                continue
            versions.append(leaf)
        return sorted(versions, key=version_key)

    def load_manifest(self, name, version=None, required=False):
        """Parse ``manifest.json`` of a model version with ``json.load``.

        Returns ``{}`` for a missing manifest unless ``required`` (models trained before
        2021 were published without one).
        """
        version = self.resolve_version(name, version)
        remote = self.manifest_path(name, version)
        if not self.hdfs.exists(remote):
            if required:
                raise ModelLoadError("manifest not found", model_name=name, version=version, path=remote)
            LOG.warning("No manifest for %s %s at %s", name, version, remote)
            return {}
        local_dir = tempfile.mkdtemp(prefix="sa_manifest_")
        local = os.path.join(local_dir, posixpath.basename(remote))
        try:
            self.hdfs.get(remote, local)
            with open(local, "r", encoding="utf-8") as handle:
                manifest = json.load(handle)
        except ValueError as exc:
            raise ModelLoadError("manifest is not valid JSON: %s" % exc, model_name=name, version=version,
                                 path=remote)
        finally:
            if os.path.exists(local):
                os.remove(local)
            os.rmdir(local_dir)
        if not isinstance(manifest, dict):
            raise ModelLoadError("manifest must be a JSON object", model_name=name, version=version, path=remote)
        return manifest

    def validate_manifest(self, name, version, manifest):
        """Compare a manifest with the configuration; returns a list of problems."""
        spec = self.get_model(name)
        problems = []
        if not manifest:
            return problems
        if manifest.get("model_name") not in (None, name):
            problems.append("manifest model_name %r != %r" % (manifest.get("model_name"), name))
        if manifest.get("version") not in (None, version):
            problems.append("manifest version %r != %r" % (manifest.get("version"), version))
        declared_type = manifest.get("artifact_type")
        if declared_type and declared_type != spec.artifact_type:
            problems.append("manifest artifact_type %r != configured %r" % (declared_type, spec.artifact_type))
        manifest_features = manifest.get("features")
        if manifest_features and spec.features and version == spec.champion_version \
                and list(manifest_features) != list(spec.features):
            missing = sorted(set(manifest_features) - set(spec.features))
            extra = sorted(set(spec.features) - set(manifest_features))
            problems.append("feature list differs from models.yaml (manifest only: %s; config only: %s)"
                            % (missing or "-", extra or "-"))
        return problems

    def write_promotion_record(self, name, record, run_date):
        """Store a promotion decision as ``promotions/<run_date>.json`` and return its path."""
        target = posixpath.join(self.promotions_dir(name), "%s.json" % str(run_date))
        payload = dict(record)
        payload.setdefault("model_name", name)
        payload.setdefault("decided_for", str(run_date))
        self.hdfs.write_json(target, payload)
        LOG.info("Promotion record for %s written to %s", name, target)
        return target

    def describe(self):
        """Human readable summary used in job logs."""
        lines = []
        for name in self.model_names():
            spec = self._specs[name]
            lines.append("%-24s %-18s champion=%-10s challenger=%-10s %s" % (
                name, spec.family, spec.champion_version, spec.challenger_version or "-", spec.artifact_type))
        return "\n".join(lines)
