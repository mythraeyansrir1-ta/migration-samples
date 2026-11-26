"""A tiny JSON model registry.

The registry file lives next to the models on the edge node (it is synced to
HDFS by scripts/deploy_to_hdfs.sh). ``persist`` here simply rewrites the JSON
file; it has nothing to do with Spark caching.
"""

import json
import os

DEFAULT_REGISTRY = os.path.join(os.path.expanduser("~"), ".synthmart", "model_registry.json")


class ModelRegistry(object):

    def __init__(self, path=DEFAULT_REGISTRY):
        self.path = path
        self.models = {}

    def load(self):
        if os.path.exists(self.path):
            with open(self.path) as fh:
                self.models = json.load(fh)
        return self

    def persist(self):
        directory = os.path.dirname(self.path)
        if directory and not os.path.isdir(directory):
            os.makedirs(directory)
        with open(self.path, "w") as fh:
            json.dump(self.models, fh, indent=2, sort_keys=True)
        return self.path

    def register(self, name, version, path, metrics=None):
        entry = {"version": version, "path": path, "metrics": metrics or {}, "stage": "candidate"}
        versions = self.models.setdefault(name, [])
        versions[:] = [v for v in versions if v["version"] != version] + [entry]
        return entry

    def versions(self, name):
        return [v["version"] for v in self.models.get(name, [])]

    def get(self, name, version):
        for entry in self.models.get(name, []):
            if entry["version"] == version:
                return entry
        raise KeyError("%s %s not registered" % (name, version))

    def latest(self, name):
        entries = self.models.get(name, [])
        return sorted(entries, key=lambda e: e["version"])[-1] if entries else None

    def promote(self, name, version):
        for entry in self.models.get(name, []):
            entry["stage"] = "champion" if entry["version"] == version else (
                "retired" if entry["stage"] == "champion" else entry["stage"])
        return self.get(name, version)

    def champion(self, name):
        for entry in self.models.get(name, []):
            if entry["stage"] == "champion":
                return entry
        return None
