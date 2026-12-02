# Sphinx configuration for the synthmart docs.
import os
import sys

sys.path.insert(0, os.path.abspath(os.path.join("..", "src")))

_here = os.path.dirname(os.path.abspath(__file__))
with open(os.path.join(_here, "..", "VERSION")) as fh:
    release = fh.read().strip()
version = ".".join(release.split(".")[:2])

project = "synthmart"
copyright = "2025, SynthMart Data Engineering (synthetic fixture)"
author = "SynthMart Data Engineering"

extensions = [
    "sphinx.ext.autodoc",
    "sphinx.ext.napoleon",
    "sphinx.ext.viewcode",
]
napoleon_google_docstring = True
napoleon_numpy_docstring = False

# pyspark is not installed on the docs builder
autodoc_mock_imports = ["pyspark", "jaydebeapi", "shap", "whylogs", "sklearn", "joblib"]

templates_path = ["_templates"]
exclude_patterns = ["_build", "Thumbs.db", ".DS_Store"]

html_theme = "alabaster"
html_static_path = []
