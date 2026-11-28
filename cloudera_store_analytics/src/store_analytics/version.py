"""
Version and build metadata for the store_analytics package.

The version string follows the release tags of the repository (``vMAJOR.MINOR.PATCH``,
see CHANGELOG.md).  ``make package`` stamps a small ``_build_info.json`` next to this
module inside ``dist/store_analytics.zip`` so that a job running on the cluster can
report exactly which artifact it was launched from; job_base copies it into the
audit metrics map of every run.
"""
import json
import os
import pkgutil
import re

__version__ = "3.14.2"

BUILD_INFO = {
    "version": __version__,
    "git_sha": os.environ.get("SA_BUILD_GIT_SHA", "unknown"),
    "git_branch": os.environ.get("SA_BUILD_GIT_BRANCH", "unknown"),
    "build_ts": os.environ.get("SA_BUILD_TS", "unknown"),
    "build_host": os.environ.get("SA_BUILD_HOST", "unknown"),
    "packaged": False,
}

_VERSION_RE = re.compile(r"^(\d+)\.(\d+)\.(\d+)(?:[.-]?([A-Za-z]+\d*))?$")


def _load_packaged_build_info():
    """Return the build stamp written by ``make package`` or {} when running from a checkout."""
    try:
        raw = pkgutil.get_data("store_analytics", "_build_info.json")
    except (IOError, OSError, ValueError, ImportError):
        return {}
    if not raw:
        return {}
    try:
        data = json.loads(raw.decode("utf-8"))
    except ValueError:
        return {}
    if not isinstance(data, dict):
        return {}
    data["packaged"] = True
    return data


try:
    BUILD_INFO.update(_load_packaged_build_info())
except Exception:  # pylint: disable=broad-except
    # build metadata is informational only; never let it break an import on the cluster
    pass


def get_version():
    """Return the release version string, e.g. ``"3.14.2"``."""
    return __version__


def full_version():
    """Version plus the short git sha when the artifact was stamped (``3.14.2+1a2b3c4``)."""
    sha = BUILD_INFO.get("git_sha") or "unknown"
    if sha == "unknown":
        return __version__
    return "{}+{}".format(__version__, sha[:7])


def version_tuple(version=None):
    """Parse a version string into a comparable tuple.

    >>> version_tuple("3.14.2")
    (3, 14, 2)
    >>> version_tuple("3.15.0rc1")
    (3, 15, 0, 'rc1')
    """
    text = (version or __version__).strip()
    match = _VERSION_RE.match(text)
    if not match:
        raise ValueError("unparseable version string: %r" % (text,))
    parts = [int(match.group(1)), int(match.group(2)), int(match.group(3))]
    if match.group(4):
        parts.append(match.group(4))
    return tuple(parts)
