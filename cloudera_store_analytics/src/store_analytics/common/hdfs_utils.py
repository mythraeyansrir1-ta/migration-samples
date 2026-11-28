"""Wrappers around the ``hdfs dfs`` command line client and the driver-side Hadoop FileSystem.

Most jobs touch HDFS only through Spark readers and writers, but ingestion, housekeeping
and the control-file handling need plain file operations: move landing files into the raw
partition directory, archive them, drop ``_SUCCESS`` markers, write ``_INGEST_STATS.json``.
Those go through the ``hdfs`` client installed by the CDH parcel on the edge nodes, which
picks up the Kerberos ticket cache (scripts/kinit_service_account.sh) and the HA
nameservice definition from ``/etc/hadoop/conf``.

Design notes
------------
* Commands are always executed from an argument list, never through a shell: landing file
  names come from upstream systems and must not be interpreted.
* Every helper calls :func:`run_hdfs_command` through the module namespace so the unit
  tests can swap it for ``sa_testkit.fakes.FakeHdfs``.
* :class:`HdfsClient` bundles the helpers with a config and a dry-run switch; mutating
  operations are logged and skipped in dry-run mode while reads still execute.
* Every ``hdfs`` invocation starts a JVM (2-4 s on the edge nodes).  Code that already
  holds a SparkSession and needs many metadata calls should use :func:`jvm_filesystem`.
"""
import json
import logging
import os
import posixpath
import re
import shutil
import subprocess
import tempfile
import time
from collections import namedtuple

from store_analytics.common.exceptions import ExternalCommandError, HdfsCommandError

LOG = logging.getLogger(__name__)

DEFAULT_HDFS_BIN = "/usr/bin/hdfs"
DEFAULT_TIMEOUT_SECONDS = 900
DEFAULT_TRANSIENT_RETRIES = 2
TRANSIENT_RETRY_DELAY_SECONDS = 15
DEFAULT_LOCAL_STAGING_DIR = "/var/tmp/synthmart"

CommandResult = namedtuple("CommandResult", "returncode stdout stderr")
HdfsEntry = namedtuple("HdfsEntry", "permissions replication owner group size modified path is_dir")

# NameNode fail-over / safe mode messages seen during the monthly patching window
_TRANSIENT_ERROR_MARKERS = (
    "StandbyException",
    "RetriableException",
    "SafeModeException",
    "Connection refused",
    "SocketTimeoutException",
    "Failed on local exception",
)
_NOT_FOUND_MARKERS = ("No such file or directory", "does not exist")
_LS_LINE_RE = re.compile(
    r"^(?P<perm>[-dl][-rwxsStT]{9}\+?)\s+(?P<repl>-|\d+)\s+(?P<owner>\S+)\s+(?P<group>\S+)\s+"
    r"(?P<size>\d+)\s+(?P<date>\d{4}-\d{2}-\d{2})\s+(?P<time>\d{2}:\d{2})\s+(?P<path>.+)$"
)
_MODE_RE = re.compile(r"^(?:[0-7]{3,4}|[ugoa]*[-+=][rwxXst]+(?:,[ugoa]*[-+=][rwxXst]+)*)$")
_SCHEME_RE = re.compile(r"^[A-Za-z][A-Za-z0-9+.\-]*:/")


def _hdfs_setting(config, name, default=None):
    section = config.get("hdfs") if config is not None else None
    value = section.get(name) if section else None
    return default if value is None else value


def _decode(data):
    if data is None:
        return ""
    if isinstance(data, bytes):
        return data.decode("utf-8", "replace")
    return data


def _tail(text, max_lines=15):
    lines = (text or "").strip().splitlines()
    return "\n".join(lines[-max_lines:])


def _matches_any(text, markers):
    return any(marker in (text or "") for marker in markers)


def run_external_command(cmd, timeout=None, check=True, env=None, error_cls=ExternalCommandError):
    """Run ``cmd`` (an argument list) without a shell and capture stdout/stderr.

    Shared by the hdfs, beeline, hive and impala-shell wrappers.  Raises ``error_cls`` when
    the command cannot be started, times out, or (with ``check``) exits non-zero.
    """
    if isinstance(cmd, (str, bytes)):
        raise TypeError("commands must be passed as an argument list, not a string")
    cmd = [str(part) for part in cmd]
    if not cmd:
        raise ValueError("empty command")
    LOG.debug("Running: %s", " ".join(cmd))
    started = time.time()
    try:
        proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, shell=False, env=env)
    except OSError as exc:
        raise error_cls("cannot start %s: %s" % (cmd[0], exc), cmd=cmd, stderr=str(exc))
    try:
        out, err = proc.communicate(timeout=timeout)
    except subprocess.TimeoutExpired:
        proc.kill()
        out, err = proc.communicate()
        raise error_cls("%s timed out after %ss" % (os.path.basename(cmd[0]), timeout),
                        cmd=cmd, stderr=_decode(err))
    result = CommandResult(proc.returncode, _decode(out), _decode(err))
    LOG.debug("%s exited with %s after %.1fs", os.path.basename(cmd[0]), result.returncode,
              time.time() - started)
    if check and result.returncode != 0:
        raise error_cls("%s exited with code %d: %s" % (os.path.basename(cmd[0]), result.returncode,
                                                        _tail(result.stderr, 3)),
                        cmd=cmd, returncode=result.returncode, stderr=result.stderr)
    return result


def run_hdfs_command(args, check=True, timeout=None, config=None):
    """Run ``hdfs <args>`` and return a :class:`CommandResult`.

    ``args`` excludes the binary, e.g. ``["dfs", "-ls", path]``.  Transient NameNode errors
    (fail-over, safe mode) are retried ``hdfs.transient_retries`` times.  With ``check`` a
    non-zero exit raises :class:`HdfsCommandError`.
    """
    hdfs_bin = _hdfs_setting(config, "hdfs_bin", DEFAULT_HDFS_BIN)
    args = [str(a) for a in args]
    if args and args[0] in ("hdfs", hdfs_bin):
        args = args[1:]
    cmd = [hdfs_bin] + args
    if timeout is None:
        timeout = float(_hdfs_setting(config, "command_timeout_seconds", DEFAULT_TIMEOUT_SECONDS))
    retries = int(_hdfs_setting(config, "transient_retries", DEFAULT_TRANSIENT_RETRIES))
    attempt = 0
    while True:
        result = run_external_command(cmd, timeout=timeout, check=False, error_cls=HdfsCommandError)
        if result.returncode == 0 or attempt >= retries or not _matches_any(result.stderr, _TRANSIENT_ERROR_MARKERS):
            break
        attempt += 1
        LOG.warning("hdfs %s hit a transient NameNode error (attempt %d/%d), retrying: %s",
                    " ".join(args[:2]), attempt, retries, _tail(result.stderr, 1))
        time.sleep(TRANSIENT_RETRY_DELAY_SECONDS * attempt)
    if check and result.returncode != 0:
        raise HdfsCommandError("hdfs %s failed with exit code %d: %s"
                               % (" ".join(args), result.returncode, _tail(result.stderr, 3)),
                               cmd=cmd, returncode=result.returncode, stderr=result.stderr)
    return result


# ---------------------------------------------------------------------------------------
# output parsers
# ---------------------------------------------------------------------------------------
def parse_ls_output(text):
    """Parse ``hdfs dfs -ls`` output into :class:`HdfsEntry` tuples.

    Lines that are just a path (``-ls -C``) yield entries with unknown metadata.
    """
    entries = []
    for line in (text or "").splitlines():
        line = line.rstrip()
        if not line or line.startswith("Found ") or line.startswith("ls:"):
            continue
        match = _LS_LINE_RE.match(line)
        if match:
            entries.append(HdfsEntry(
                permissions=match.group("perm"),
                replication=None if match.group("repl") == "-" else int(match.group("repl")),
                owner=match.group("owner"),
                group=match.group("group"),
                size=int(match.group("size")),
                modified="%s %s" % (match.group("date"), match.group("time")),
                path=match.group("path"),
                is_dir=match.group("perm").startswith("d"),
            ))
        elif line.startswith("/") or "://" in line:
            entries.append(HdfsEntry(None, None, None, None, None, None, line.strip(), None))
    return entries


def _first_ints(text, count):
    for line in (text or "").splitlines():
        tokens = line.split()
        if len(tokens) >= count and all(t.isdigit() for t in tokens[:count]):
            return [int(t) for t in tokens[:count]]
    raise HdfsCommandError("unexpected hdfs output: %r" % (text or "")[:200])


# ---------------------------------------------------------------------------------------
# helpers - one function per hdfs dfs sub-command
# ---------------------------------------------------------------------------------------
def hdfs_exists(path, config=None):
    """True when ``path`` exists (file or directory)."""
    return run_hdfs_command(["dfs", "-test", "-e", path], check=False, config=config).returncode == 0


def hdfs_is_dir(path, config=None):
    """True when ``path`` exists and is a directory."""
    return run_hdfs_command(["dfs", "-test", "-d", path], check=False, config=config).returncode == 0


def hdfs_ls_entries(path, config=None):
    """Directory listing as :class:`HdfsEntry` tuples; ``[]`` when ``path`` does not exist."""
    result = run_hdfs_command(["dfs", "-ls", path], check=False, config=config)
    if result.returncode != 0:
        if _matches_any(result.stderr, _NOT_FOUND_MARKERS):
            return []
        raise HdfsCommandError("hdfs dfs -ls %s failed: %s" % (path, _tail(result.stderr, 3)),
                               cmd=["dfs", "-ls", path], returncode=result.returncode, stderr=result.stderr)
    return parse_ls_output(result.stdout)


def hdfs_ls(path, config=None):
    """Paths directly under ``path`` (or ``path`` itself for a file); ``[]`` if missing."""
    return [entry.path for entry in hdfs_ls_entries(path, config=config)]


def hdfs_mkdir(path, config=None):
    """``hdfs dfs -mkdir -p``."""
    run_hdfs_command(["dfs", "-mkdir", "-p", path], config=config)


def hdfs_mv(src, dst, config=None):
    """``hdfs dfs -mv``; ``src`` may be a list (all moved into the directory ``dst``)."""
    sources = [src] if isinstance(src, str) else list(src)
    if not sources:
        raise ValueError("nothing to move")
    run_hdfs_command(["dfs", "-mv"] + sources + [dst], config=config)


def hdfs_rm(path, recursive=False, skip_trash=False, missing_ok=False, config=None):
    """``hdfs dfs -rm [-r] [-skipTrash]``; returns False when nothing was deleted."""
    args = ["dfs", "-rm"]
    if recursive:
        args.append("-r")
    if skip_trash:
        args.append("-skipTrash")
    result = run_hdfs_command(args + [path], check=False, config=config)
    if result.returncode != 0:
        if missing_ok and _matches_any(result.stderr, _NOT_FOUND_MARKERS):
            LOG.debug("hdfs rm: %s does not exist", path)
            return False
        raise HdfsCommandError("hdfs dfs -rm %s failed: %s" % (path, _tail(result.stderr, 3)),
                               cmd=args + [path], returncode=result.returncode, stderr=result.stderr)
    return True


def hdfs_put(local, remote, overwrite=False, config=None):
    """Upload a local file (``-f`` replaces an existing target)."""
    if not os.path.exists(local):
        raise HdfsCommandError("local file not found: %s" % local, cmd=["dfs", "-put", local, remote])
    args = ["dfs", "-put"]
    if overwrite:
        args.append("-f")
    run_hdfs_command(args + [local, remote], config=config)


def hdfs_get(remote, local, config=None):
    """Download ``remote`` to ``local`` (an existing local file is replaced)."""
    if os.path.isfile(local):
        os.remove(local)
    run_hdfs_command(["dfs", "-get", remote, local], config=config)
    return local


def hdfs_cat(path, config=None):
    """File content as text; ``.gz``/``.snappy`` files are decompressed (``-text``)."""
    verb = "-text" if path.endswith((".gz", ".snappy", ".deflate", ".bz2")) else "-cat"
    return run_hdfs_command(["dfs", verb, path], config=config).stdout


def hdfs_du(path, config=None):
    """Total size in bytes of ``path`` (before replication)."""
    result = run_hdfs_command(["dfs", "-du", "-s", path], config=config)
    return _first_ints(result.stdout, 1)[0]


def hdfs_count(path, config=None):
    """``{"dirs": .., "files": .., "bytes": ..}`` from ``hdfs dfs -count``."""
    result = run_hdfs_command(["dfs", "-count", path], config=config)
    dirs, files, size = _first_ints(result.stdout, 3)
    return {"dirs": dirs, "files": files, "bytes": size}


def hdfs_touchz(path, config=None):
    """Create an empty marker file (``_SUCCESS``)."""
    run_hdfs_command(["dfs", "-touchz", path], config=config)


def hdfs_chmod(path, mode, recursive=False, config=None):
    """``hdfs dfs -chmod [-R] mode path``; ``mode`` is octal (``750``) or symbolic (``g+w``)."""
    mode = str(mode)
    if not _MODE_RE.match(mode):
        raise ValueError("invalid permission mode: %r" % mode)
    args = ["dfs", "-chmod"]
    if recursive:
        args.append("-R")
    run_hdfs_command(args + [mode, path], config=config)


# ---------------------------------------------------------------------------------------
# client
# ---------------------------------------------------------------------------------------
class HdfsClient(object):
    """Config-bound wrapper around the helpers with dry-run support.

    Mutating calls (mkdir, mv, rm, put, touchz, chmod, write_text) are recorded in
    :attr:`history` and skipped in dry-run mode; reads always execute.
    """

    def __init__(self, config=None, dry_run=False):
        self.config = config
        self.dry_run = bool(dry_run)
        self.history = []

    def _mutate(self, description, func, *args, **kwargs):
        self.history.append(description)
        if self.dry_run:
            LOG.info("[dry-run] hdfs %s", description)
            return None
        return func(*args, **kwargs)

    # -- reads ---------------------------------------------------------------------------
    def exists(self, path):
        return hdfs_exists(path, config=self.config)

    def is_dir(self, path):
        return hdfs_is_dir(path, config=self.config)

    def ls(self, path):
        return hdfs_ls(path, config=self.config)

    def ls_entries(self, path):
        return hdfs_ls_entries(path, config=self.config)

    def list_files(self, path, pattern=None, include_hidden=False):
        """Files (not directories) under ``path`` whose base name matches ``pattern``.

        Hidden files (``_SUCCESS``, ``.tmp`` uploads in progress) are skipped unless
        ``include_hidden``.  ``pattern`` is a regular expression matched against the whole
        base name, e.g. a feed's ``file_pattern``.
        """
        regex = re.compile(pattern) if isinstance(pattern, str) else pattern
        files = []
        for entry in self.ls_entries(path):
            if entry.is_dir:
                continue
            name = posixpath.basename(entry.path.rstrip("/"))
            if not include_hidden and name.startswith(("_", ".")):
                continue
            if regex is not None and not regex.match(name):
                continue
            files.append(entry.path)
        return sorted(files)

    def cat(self, path):
        return hdfs_cat(path, config=self.config)

    def read_json(self, path):
        return json.loads(self.cat(path))

    def get(self, remote, local):
        return hdfs_get(remote, local, config=self.config)

    def du(self, path):
        return hdfs_du(path, config=self.config)

    def count(self, path):
        return hdfs_count(path, config=self.config)

    # -- writes --------------------------------------------------------------------------
    def mkdir(self, path):
        return self._mutate("mkdir -p %s" % path, hdfs_mkdir, path, config=self.config)

    def mv(self, src, dst):
        label = src if isinstance(src, str) else "%d file(s)" % len(src)
        return self._mutate("mv %s %s" % (label, dst), hdfs_mv, src, dst, config=self.config)

    def move_into(self, sources, dst_dir):
        """Create ``dst_dir`` if needed and move all ``sources`` into it."""
        sources = list(sources)
        if not sources:
            return []
        self.mkdir(dst_dir)
        self.mv(sources, dst_dir)
        return [posixpath.join(dst_dir, posixpath.basename(s.rstrip("/"))) for s in sources]

    def rm(self, path, recursive=False, skip_trash=False, missing_ok=False):
        return self._mutate("rm %s%s" % ("-r " if recursive else "", path), hdfs_rm, path,
                            recursive=recursive, skip_trash=skip_trash, missing_ok=missing_ok,
                            config=self.config)

    def put(self, local, remote, overwrite=False):
        return self._mutate("put %s %s" % (local, remote), hdfs_put, local, remote,
                            overwrite=overwrite, config=self.config)

    def touchz(self, path):
        return self._mutate("touchz %s" % path, hdfs_touchz, path, config=self.config)

    def chmod(self, path, mode, recursive=False):
        return self._mutate("chmod %s%s %s" % ("-R " if recursive else "", mode, path), hdfs_chmod,
                            path, mode, recursive=recursive, config=self.config)

    def write_text(self, path, text, overwrite=True):
        """Write ``text`` (UTF-8) to the HDFS file ``path`` via a local temporary file."""
        if self.dry_run:
            self.history.append("write_text %s (%d chars)" % (path, len(text or "")))
            LOG.info("[dry-run] would write %d characters to %s", len(text or ""), path)
            return None
        staging = (self.config.get("paths") or {}).get("local_staging_dir") if self.config is not None else None
        staging = staging or DEFAULT_LOCAL_STAGING_DIR
        tmp_dir = tempfile.mkdtemp(prefix="sa_hdfs_", dir=staging if os.path.isdir(staging) else None)
        try:
            local_path = os.path.join(tmp_dir, posixpath.basename(path) or "content.txt")
            with open(local_path, "w", encoding="utf-8") as handle:
                handle.write(text or "")
            parent = posixpath.dirname(path)
            if parent:
                self.mkdir(parent)
            self.history.append("put %s %s" % (local_path, path))
            hdfs_put(local_path, path, overwrite=overwrite, config=self.config)
        finally:
            shutil.rmtree(tmp_dir, ignore_errors=True)
        return path

    def write_json(self, path, payload):
        return self.write_text(path, json.dumps(payload, indent=2, sort_keys=True, default=str))


# ---------------------------------------------------------------------------------------
# driver JVM access (no process per call)
# ---------------------------------------------------------------------------------------
def jvm_filesystem(spark):
    """``org.apache.hadoop.fs.FileSystem`` of the default file system, from the driver JVM.

    ``spark`` may be a SparkSession or a SparkContext.  The handle is shared with Spark,
    so never call ``close()`` on it.
    """
    hadoop_conf = spark._jsc.hadoopConfiguration()
    return spark._jvm.org.apache.hadoop.fs.FileSystem.get(hadoop_conf)


def _jvm_path(spark, path):
    return spark._jvm.org.apache.hadoop.fs.Path(path)


def _filesystem_for(spark, jpath, path):
    # qualified paths ("hdfs://nameservice1/...", "file:/tmp/...") resolve their own FS
    if _SCHEME_RE.match(str(path)):
        return jpath.getFileSystem(spark._jsc.hadoopConfiguration())
    return jvm_filesystem(spark)


def spark_path_exists(spark, path):
    """True when ``path`` exists; qualified paths (``file:/``, ``hdfs://``) use their own FS."""
    jpath = _jvm_path(spark, path)
    return bool(_filesystem_for(spark, jpath, path).exists(jpath))


def spark_glob(spark, pattern):
    """Paths matching a Hadoop glob (``/data/x/ingest_dt=2024-01-*``); ``[]`` when none."""
    jpath = _jvm_path(spark, pattern)
    statuses = _filesystem_for(spark, jpath, pattern).globStatus(jpath)
    if statuses is None:
        return []
    return sorted(status.getPath().toString() for status in statuses)


def spark_content_size(spark, path):
    """Bytes under ``path`` from the NameNode content summary (0 when missing)."""
    jpath = _jvm_path(spark, path)
    fs = _filesystem_for(spark, jpath, path)
    if not fs.exists(jpath):
        return 0
    return int(fs.getContentSummary(jpath).getLength())
