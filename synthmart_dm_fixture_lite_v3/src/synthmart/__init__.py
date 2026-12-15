import os

_here = os.path.dirname(os.path.abspath(__file__))
_version_file = os.path.join(os.path.dirname(os.path.dirname(_here)), "VERSION")
__version__ = open(_version_file).read().strip() if os.path.exists(_version_file) else "0.0.0"
