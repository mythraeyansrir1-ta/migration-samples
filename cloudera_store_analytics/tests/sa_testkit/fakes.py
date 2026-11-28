"""
Test doubles for the external systems the jobs talk to.

``FakeHdfs``           ``hdfs dfs`` emulation on a temporary directory; same call signature as
                       ``store_analytics.common.hdfs_utils.run_hdfs_command`` (the ``fake_hdfs``
                       fixture patches it in)
``CommandResult``      ``(returncode, stdout, stderr)``, the type hdfs_utils returns
``CommandRecorder``    stands in for ``subprocess`` (beeline, impala-shell, sftp, shell=True calls)
``FakeSmtp``           ``smtplib.SMTP`` replacement with an outbox
``FakeResponse`` /
``FakeRequestsSession`` canned HTTP responses for requests-based clients (YARN, Tableau, PagerDuty)
``RecordingSqlRunner`` drop-in ``SqlRunner`` that records files and parameters
``FakeAlertManager``   ``monitoring.alerting.AlertManager`` stand-in that records messages

None of them touches the network or a cluster.
"""
import email
import fnmatch
import glob
import gzip
import os
import posixpath
import re
import shlex
import shutil
import subprocess
import time
from collections import namedtuple
from datetime import datetime

try:  # identical namedtuple; reuse it so isinstance checks in hdfs_utils callers hold
    from store_analytics.common.hdfs_utils import CommandResult
except ImportError:  # pragma: no cover - hdfs_utils is part of the same repository
    CommandResult = namedtuple("CommandResult", "returncode stdout stderr")


def _hdfs_error(message, cmd, returncode, stderr):
    try:
        from store_analytics.common.exceptions import HdfsCommandError
    except ImportError:  # pragma: no cover
        HdfsCommandError = RuntimeError
        return HdfsCommandError(message)
    return HdfsCommandError(message, cmd=cmd, returncode=returncode, stderr=stderr)


# ===========================================================================================
# FakeHdfs
# ===========================================================================================
_GLOB_CHARS = re.compile(r"[*?\[]")
_OCTAL_RE = re.compile(r"^[0-7]{3,4}$")
_SYMBOLIC_RE = re.compile(r"^([ugoa]*)([-+=])([rwxXst]*)$")
_DEFAULT_DIR_MODE = 0o755
_DEFAULT_FILE_MODE = 0o644
_BLOCK_SIZE = 134217728


class FakeHdfs(object):
    """HDFS emulated under ``<root>/fake_hdfs``.

    Supported ``hdfs dfs`` sub-commands: ``-ls [-R -d -t -S -r]``, ``-test -e|-d|-f|-s|-z``,
    ``-mkdir [-p]``, ``-mv``, ``-cp [-f]``, ``-put|-copyFromLocal [-f]``, ``-get|-copyToLocal [-f]``,
    ``-cat``, ``-text`` (gunzips), ``-appendToFile``, ``-rm [-r|-R] [-f] [-skipTrash]``, ``-rmdir``,
    ``-du [-s] [-h]``, ``-count [-q] [-h] [-v]``, ``-touchz``, ``-chmod [-R]``, ``-chown [-R]``,
    ``-stat [format]``.  Exit codes and messages follow the real client (1 on errors, -test
    returns 1 for false, 255 for unknown commands).  ``rm`` without ``-skipTrash`` moves the
    target to ``/user/<user>/.Trash/Current`` like a cluster with trash enabled.

    ``calls`` lists every argument vector (without the ``dfs`` prefix); ``fail_next`` injects
    a failure for the next matching sub-command.
    """

    def __init__(self, root, user="svc_synthmart", group="supergroup", nameservice="hdfs://nameservice1",
                 replication=3):
        self.root = os.path.join(str(root), "fake_hdfs")
        self.user = user
        self.group = group
        self.nameservice = nameservice.rstrip("/")
        self.replication = replication
        self.calls = []
        self._modes = {}
        self._owners = {}
        self._failures = []
        os.makedirs(self.root, exist_ok=True)

    # -- path mapping ----------------------------------------------------------------------
    def hdfs_path(self, path):
        """Normalise ``hdfs://ns/x``, ``hdfs:///x``, ``/x`` or a relative path to ``/x``."""
        text = str(path).strip()
        match = re.match(r"^[A-Za-z][A-Za-z0-9+.\-]*://[^/]*(/.*)?$", text)
        if match:
            text = match.group(1) or "/"
        elif text.startswith("hdfs:"):
            text = "/" + text[len("hdfs:"):].lstrip("/")
        if not text.startswith("/"):
            text = "/user/%s/%s" % (self.user, text)
        normalized = posixpath.normpath(text)
        return "/" + normalized.lstrip("/")

    def local_path(self, path):
        """Local file backing an HDFS path."""
        return os.path.join(self.root, self.hdfs_path(path).lstrip("/"))

    def _display(self, original, hdfs_path):
        if str(original).startswith("hdfs://"):
            return self.nameservice + hdfs_path
        return hdfs_path

    # -- helpers for test setup / assertions ------------------------------------------------
    def write_file(self, path, content, mtime=None):
        """Create a file (and its parents) directly, bypassing the command interface."""
        local = self.local_path(path)
        os.makedirs(os.path.dirname(local), exist_ok=True)
        data = content.encode("utf-8") if isinstance(content, str) else content
        with open(local, "wb") as handle:
            handle.write(data)
        if mtime is not None:
            self.set_mtime(path, mtime)
        return self.hdfs_path(path)

    def write_gzip(self, path, text):
        local = self.local_path(path)
        os.makedirs(os.path.dirname(local), exist_ok=True)
        with gzip.open(local, "wb") as handle:
            handle.write(text.encode("utf-8"))
        return self.hdfs_path(path)

    def makedirs(self, path):
        os.makedirs(self.local_path(path), exist_ok=True)
        return self.hdfs_path(path)

    def read_file(self, path):
        with open(self.local_path(path), "rb") as handle:
            return handle.read().decode("utf-8")

    def exists(self, path):
        return os.path.exists(self.local_path(path))

    def isdir(self, path):
        return os.path.isdir(self.local_path(path))

    def listdir(self, path):
        return sorted(os.listdir(self.local_path(path))) if self.isdir(path) else []

    def files_under(self, path="/"):
        """Every file below ``path`` as HDFS paths, sorted."""
        base = self.local_path(path)
        found = []
        for current, _, files in os.walk(base):
            for name in files:
                found.append("/" + os.path.relpath(os.path.join(current, name), self.root).replace(os.sep, "/"))
        return sorted(found)

    def set_mtime(self, path, when):
        stamp = when.timestamp() if isinstance(when, datetime) else float(when)
        os.utime(self.local_path(path), (stamp, stamp))

    def mode_of(self, path):
        hdfs = self.hdfs_path(path)
        default = _DEFAULT_DIR_MODE if self.isdir(path) else _DEFAULT_FILE_MODE
        return "%o" % self._modes.get(hdfs, default)

    def owner_of(self, path):
        return self._owners.get(self.hdfs_path(path), (self.user, self.group))

    def trash_path(self, path):
        return "/user/%s/.Trash/Current%s" % (self.user, self.hdfs_path(path))

    def fail_next(self, subcommand, returncode=1, stderr=None, times=1, path_contains=None):
        """Make the next ``times`` calls of ``subcommand`` (e.g. ``"-mv"``) fail."""
        self._failures.append({"subcommand": subcommand if subcommand.startswith("-") else "-" + subcommand,
                               "returncode": returncode, "times": times, "path_contains": path_contains,
                               "stderr": stderr or "%s: Permission denied: user=%s" % (subcommand.lstrip("-"),
                                                                                       self.user)})

    def install(self, monkeypatch):
        """Patch ``hdfs_utils.run_hdfs_command`` and modules that imported it by name."""
        import sys
        from store_analytics.common import hdfs_utils
        original = hdfs_utils.run_hdfs_command
        for name, module in list(sys.modules.items()):
            if name.startswith("store_analytics") and getattr(module, "run_hdfs_command", None) is original:
                monkeypatch.setattr(module, "run_hdfs_command", self.run_hdfs_command)
        return self

    # -- command interface -----------------------------------------------------------------
    def __call__(self, args, check=True, timeout=None, config=None):
        return self.run_hdfs_command(args, check=check, timeout=timeout, config=config)

    def run_hdfs_command(self, args, check=True, timeout=None, config=None):
        argv = [str(a) for a in args]
        if argv and os.path.basename(argv[0]) in ("hdfs", "hadoop"):
            argv = argv[1:]
        if argv and argv[0] in ("dfs", "fs"):
            argv = argv[1:]
        self.calls.append(list(argv))
        result = self._dispatch(argv)
        if check and result.returncode != 0:
            raise _hdfs_error("hdfs dfs %s failed with exit code %d: %s"
                              % (" ".join(argv), result.returncode, result.stderr.strip()),
                              ["hdfs", "dfs"] + argv, result.returncode, result.stderr)
        return result

    def run_shell(self, command):
        """Handle a shell string such as ``"hdfs dfs -count /data/x"`` (CommandRecorder rule)."""
        argv = shlex.split(command) if isinstance(command, str) else list(command)
        return self.run_hdfs_command(argv, check=False)

    def _dispatch(self, argv):
        if not argv:
            return CommandResult(255, "", "Usage: hadoop fs [generic options]\n")
        sub, rest = argv[0], argv[1:]
        failure = self._take_failure(sub, rest)
        if failure is not None:
            return failure
        handler = self._HANDLERS.get(sub)
        if handler is None:
            return CommandResult(255, "", "%s: Unknown command\n" % sub)
        flags, operands = self._split_flags(rest, self._FLAGS.get(sub, ()))
        try:
            return handler(self, flags, operands)
        except _FsError as exc:
            return CommandResult(1, exc.stdout, exc.message)

    def _take_failure(self, sub, rest):
        for failure in self._failures:
            if failure["subcommand"] != sub or failure["times"] <= 0:
                continue
            if failure["path_contains"] and not any(failure["path_contains"] in r for r in rest):
                continue
            failure["times"] -= 1
            return CommandResult(failure["returncode"], "", failure["stderr"] + "\n")
        return None

    _FLAGS = {
        "-ls": ("-R", "-d", "-t", "-S", "-r", "-h", "-C"), "-test": ("-e", "-d", "-f", "-s", "-z", "-w", "-r"),
        "-mkdir": ("-p",), "-put": ("-f", "-p", "-d", "-l"), "-copyFromLocal": ("-f", "-p", "-d", "-l"),
        "-get": ("-f", "-p", "-ignoreCrc", "-crc"), "-copyToLocal": ("-f", "-p", "-ignoreCrc", "-crc"),
        "-cp": ("-f", "-p"), "-rm": ("-r", "-R", "-f", "-skipTrash"), "-du": ("-s", "-h", "-x"),
        "-count": ("-q", "-h", "-v", "-u"), "-chmod": ("-R",), "-chown": ("-R",),
        "-rmdir": ("--ignore-fail-on-non-empty",),
    }

    @staticmethod
    def _split_flags(rest, known):
        flags, operands = set(), []
        for token in rest:
            if token in known and not operands:
                flags.add(token)
            else:
                operands.append(token)
        return flags, operands

    # -- sub-commands ----------------------------------------------------------------------
    def _expand(self, operand, verb):
        """Resolve globs; raise the client's 'No such file' error when nothing matches."""
        hdfs = self.hdfs_path(operand)
        if _GLOB_CHARS.search(hdfs):
            matches = sorted(glob.glob(os.path.join(self.root, hdfs.lstrip("/"))))
            if not matches:
                raise _FsError("%s: `%s': No such file or directory" % (verb, operand))
            return ["/" + os.path.relpath(m, self.root).replace(os.sep, "/") for m in matches]
        if not os.path.exists(self.local_path(hdfs)):
            raise _FsError("%s: `%s': No such file or directory" % (verb, operand))
        return [hdfs]

    def _ls_line(self, hdfs, display):
        local = self.local_path(hdfs)
        is_dir = os.path.isdir(local)
        mode = self._modes.get(hdfs, _DEFAULT_DIR_MODE if is_dir else _DEFAULT_FILE_MODE)
        owner, group = self._owners.get(hdfs, (self.user, self.group))
        stamp = time.strftime("%Y-%m-%d %H:%M", time.gmtime(os.path.getmtime(local)))
        return "%s%s %3s %s %s %10d %s %s" % ("d" if is_dir else "-", _perm_string(mode),
                                               "-" if is_dir else self.replication, owner, group,
                                               0 if is_dir else os.path.getsize(local), stamp, display)

    def _cmd_ls(self, flags, operands):
        lines, errors = [], []
        for operand in operands or ["/user/%s" % self.user]:
            try:
                targets = self._expand(operand, "ls")
            except _FsError as exc:
                errors.append(exc.message)
                continue
            for hdfs in targets:
                if os.path.isdir(self.local_path(hdfs)) and "-d" not in flags:
                    children = self._children(hdfs, recursive="-R" in flags)
                    children = self._sort_entries(children, flags)
                    if "-R" not in flags:
                        lines.append("Found %d items" % len(children))
                    lines.extend(self._ls_line(c, self._display(operand, c)) for c in children)
                else:
                    lines.append(self._ls_line(hdfs, self._display(operand, hdfs)))
        return self._result(lines, errors)

    def _children(self, hdfs, recursive=False):
        local = self.local_path(hdfs)
        found = []
        for name in sorted(os.listdir(local)):
            child = posixpath.join(hdfs, name)
            found.append(child)
            if recursive and os.path.isdir(self.local_path(child)):
                found.extend(self._children(child, recursive=True))
        return found

    def _sort_entries(self, entries, flags):
        if "-t" in flags:
            entries = sorted(entries, key=lambda e: -os.path.getmtime(self.local_path(e)))
        elif "-S" in flags:
            entries = sorted(entries, key=lambda e: -os.path.getsize(self.local_path(e)))
        return list(reversed(entries)) if "-r" in flags else entries

    def _cmd_test(self, flags, operands):
        if len(flags) != 1 or len(operands) != 1:
            return CommandResult(255, "", "-test: Illegal option\nUsage: hadoop fs [generic options] -test -[defswrz] <path>\n")
        local = self.local_path(operands[0])
        flag = flags.pop()
        checks = {
            "-e": lambda: os.path.exists(local),
            "-d": lambda: os.path.isdir(local),
            "-f": lambda: os.path.isfile(local),
            "-s": lambda: os.path.exists(local) and self._size(local) > 0,
            "-z": lambda: os.path.isfile(local) and os.path.getsize(local) == 0,
            "-w": lambda: os.path.exists(local),
            "-r": lambda: os.path.exists(local),
        }
        return CommandResult(0 if checks[flag]() else 1, "", "")

    def _cmd_mkdir(self, flags, operands):
        errors = []
        for operand in operands:
            local = self.local_path(operand)
            if os.path.exists(local):
                if "-p" not in flags:
                    errors.append("mkdir: `%s': File exists" % operand)
                continue
            if "-p" not in flags and not os.path.isdir(os.path.dirname(local)):
                errors.append("mkdir: `%s': No such file or directory" % operand)
                continue
            os.makedirs(local)
        return self._result([], errors)

    def _cmd_mv(self, flags, operands):
        if len(operands) < 2:
            raise _FsError("-mv: Not enough arguments: expected 2 but got %d" % len(operands))
        *sources, target = operands
        target_local = self.local_path(target)
        if len(sources) > 1 and not os.path.isdir(target_local):
            raise _FsError("mv: `%s': Is not a directory" % target)
        errors = []
        for source in sources:
            try:
                for hdfs in self._expand(source, "mv"):
                    destination = target_local
                    if os.path.isdir(target_local):
                        destination = os.path.join(target_local, posixpath.basename(hdfs))
                    if os.path.exists(destination):
                        errors.append("mv: `%s': File exists" % self._display(target, self.hdfs_path(target)))
                        continue
                    if not os.path.isdir(os.path.dirname(destination)):
                        errors.append("mv: `%s': No such file or directory" % target)
                        continue
                    shutil.move(self.local_path(hdfs), destination)
            except _FsError as exc:
                errors.append(exc.message)
        return self._result([], errors)

    def _cmd_cp(self, flags, operands):
        *sources, target = operands
        errors = []
        for source in sources:
            try:
                for hdfs in self._expand(source, "cp"):
                    self._copy_into(self.local_path(hdfs), target, "-f" in flags, "cp", errors)
            except _FsError as exc:
                errors.append(exc.message)
        return self._result([], errors)

    def _copy_into(self, local_source, target, overwrite, verb, errors):
        target_local = self.local_path(target)
        destination = target_local
        if os.path.isdir(target_local):
            destination = os.path.join(target_local, os.path.basename(local_source.rstrip(os.sep)))
        if os.path.exists(destination) and not overwrite:
            errors.append("%s: `%s': File exists" % (verb, target))
            return
        if not os.path.isdir(os.path.dirname(destination)):
            errors.append("%s: `%s': No such file or directory" % (verb, target))
            return
        if os.path.isdir(local_source):
            if os.path.exists(destination):
                shutil.rmtree(destination)
            shutil.copytree(local_source, destination)
        else:
            shutil.copyfile(local_source, destination)

    def _cmd_put(self, flags, operands):
        if len(operands) < 2:
            raise _FsError("-put: Not enough arguments: expected 1 but got %d" % len(operands))
        *sources, target = operands
        errors = []
        for source in sources:
            if not os.path.exists(source):
                errors.append("put: `%s': No such file or directory" % source)
                continue
            self._copy_into(source, target, "-f" in flags, "put", errors)
        return self._result([], errors)

    def _cmd_get(self, flags, operands):
        source, destination = operands[0], operands[-1]
        local_source = self.local_path(source)
        if not os.path.exists(local_source):
            raise _FsError("get: `%s': No such file or directory" % source)
        if os.path.isdir(destination):
            destination = os.path.join(destination, os.path.basename(local_source))
        if os.path.exists(destination) and "-f" not in flags:
            raise _FsError("get: `%s': File exists" % destination)
        if os.path.isdir(local_source):
            shutil.copytree(local_source, destination)
        else:
            shutil.copyfile(local_source, destination)
        return CommandResult(0, "", "")

    def _read_operands(self, operands, verb, decompress):
        chunks, errors = [], []
        for operand in operands:
            try:
                for hdfs in self._expand(operand, verb):
                    local = self.local_path(hdfs)
                    if os.path.isdir(local):
                        errors.append("%s: `%s': Is a directory" % (verb, operand))
                        continue
                    opener = gzip.open if decompress and local.endswith(".gz") else open
                    with opener(local, "rb") as handle:
                        chunks.append(handle.read().decode("utf-8"))
            except _FsError as exc:
                errors.append(exc.message)
        return CommandResult(1 if errors else 0, "".join(chunks), "".join(e + "\n" for e in errors))

    def _cmd_cat(self, flags, operands):
        return self._read_operands(operands, "cat", decompress=False)

    def _cmd_text(self, flags, operands):
        return self._read_operands(operands, "text", decompress=True)

    def _cmd_append(self, flags, operands):
        *sources, target = operands
        local = self.local_path(target)
        if not os.path.isdir(os.path.dirname(local)):
            raise _FsError("appendToFile: `%s': No such file or directory" % target)
        with open(local, "ab") as out:
            for source in sources:
                with open(source, "rb") as handle:
                    out.write(handle.read())
        return CommandResult(0, "", "")

    def _cmd_rm(self, flags, operands):
        lines, errors = [], []
        recursive = "-r" in flags or "-R" in flags
        for operand in operands:
            try:
                targets = self._expand(operand, "rm")
            except _FsError as exc:
                if "-f" not in flags:
                    errors.append(exc.message)
                continue
            for hdfs in targets:
                local = self.local_path(hdfs)
                if os.path.isdir(local) and not recursive:
                    errors.append("rm: `%s': Is a directory" % operand)
                    continue
                if "-skipTrash" in flags:
                    shutil.rmtree(local) if os.path.isdir(local) else os.remove(local)
                    lines.append("Deleted %s" % self._display(operand, hdfs))
                    continue
                trash = self.trash_path(hdfs)
                suffix = 0
                while os.path.exists(self.local_path(trash + (str(suffix) if suffix else ""))):
                    suffix += 1
                trash = trash + (str(suffix) if suffix else "")
                os.makedirs(os.path.dirname(self.local_path(trash)), exist_ok=True)
                shutil.move(local, self.local_path(trash))
                lines.append("Moved: '%s%s' to trash at: %s%s" % (self.nameservice, hdfs, self.nameservice, trash))
        return self._result(lines, errors)

    def _cmd_rmdir(self, flags, operands):
        errors = []
        for operand in operands:
            local = self.local_path(operand)
            if not os.path.isdir(local):
                errors.append("rmdir: `%s': No such file or directory" % operand)
            elif os.listdir(local):
                if "--ignore-fail-on-non-empty" not in flags:
                    errors.append("rmdir: `%s': Directory is not empty" % operand)
            else:
                os.rmdir(local)
        return self._result([], errors)

    @staticmethod
    def _size(local):
        if os.path.isfile(local):
            return os.path.getsize(local)
        total = 0
        for current, _, files in os.walk(local):
            total += sum(os.path.getsize(os.path.join(current, f)) for f in files)
        return total

    def _cmd_du(self, flags, operands):
        lines, errors = [], []
        human = "-h" in flags
        for operand in operands:
            try:
                targets = self._expand(operand, "du")
            except _FsError as exc:
                errors.append(exc.message)
                continue
            for hdfs in targets:
                entries = [hdfs]
                if "-s" not in flags and os.path.isdir(self.local_path(hdfs)):
                    entries = self._children(hdfs)
                for entry in entries:
                    size = self._size(self.local_path(entry))
                    lines.append("%s  %s  %s" % (_human(size) if human else size,
                                                 _human(size * self.replication) if human else size * self.replication,
                                                 self._display(operand, entry)))
        return self._result(lines, errors)

    def _cmd_count(self, flags, operands):
        lines, errors = [], []
        human = "-h" in flags
        if "-v" in flags:
            header = "   DIR_COUNT   FILE_COUNT       CONTENT_SIZE PATHNAME"
            if "-q" in flags:
                header = "       QUOTA       REM_QUOTA     SPACE_QUOTA REM_SPACE_QUOTA" + header
            lines.append(header)
        for operand in operands:
            try:
                targets = self._expand(operand, "count")
            except _FsError as exc:
                errors.append(exc.message)
                continue
            for hdfs in targets:
                local = self.local_path(hdfs)
                dirs, files = (0, 1) if os.path.isfile(local) else (1, 0)
                if os.path.isdir(local):
                    for _, sub_dirs, sub_files in os.walk(local):
                        dirs += len(sub_dirs)
                        files += len(sub_files)
                size = self._size(local)
                line = "%12s %12s %18s %s" % (dirs, files, _human(size) if human else size, self._display(operand, hdfs))
                if "-q" in flags:
                    line = "%12s %15s %15s %15s " % ("none", "inf", "none", "inf") + line
                lines.append(line)
        return self._result(lines, errors)

    def _cmd_touchz(self, flags, operands):
        errors = []
        for operand in operands:
            local = self.local_path(operand)
            if os.path.isfile(local) and os.path.getsize(local) > 0:
                errors.append("touchz: `%s': Not a zero-length file" % operand)
            elif not os.path.isdir(os.path.dirname(local)):
                errors.append("touchz: `%s': No such file or directory" % operand)
            else:
                open(local, "ab").close()
        return self._result([], errors)

    def _targets_with_descendants(self, operand, recursive, verb):
        targets = self._expand(operand, verb)
        if not recursive:
            return targets
        expanded = []
        for hdfs in targets:
            expanded.append(hdfs)
            if os.path.isdir(self.local_path(hdfs)):
                expanded.extend(self._children(hdfs, recursive=True))
        return expanded

    def _cmd_chmod(self, flags, operands):
        if len(operands) < 2:
            raise _FsError("-chmod: Not enough arguments: expected 2 but got %d" % len(operands))
        mode_text, paths = operands[0], operands[1:]
        errors = []
        for operand in paths:
            try:
                for hdfs in self._targets_with_descendants(operand, "-R" in flags, "chmod"):
                    is_dir = os.path.isdir(self.local_path(hdfs))
                    current = self._modes.get(hdfs, _DEFAULT_DIR_MODE if is_dir else _DEFAULT_FILE_MODE)
                    self._modes[hdfs] = _apply_mode(mode_text, current)
            except (_FsError, ValueError) as exc:
                errors.append(getattr(exc, "message", "chmod: chmod : mode '%s' does not match the expected pattern."
                                      % mode_text))
        return self._result([], errors)

    def _cmd_chown(self, flags, operands):
        owner_spec, paths = operands[0], operands[1:]
        owner, _, group = owner_spec.partition(":")
        errors = []
        for operand in paths:
            try:
                for hdfs in self._targets_with_descendants(operand, "-R" in flags, "chown"):
                    old_owner, old_group = self._owners.get(hdfs, (self.user, self.group))
                    self._owners[hdfs] = (owner or old_owner, group or old_group)
            except _FsError as exc:
                errors.append(exc.message)
        return self._result([], errors)

    def _cmd_stat(self, flags, operands):
        fmt = "%y"
        if len(operands) > 1:
            fmt, operands = operands[0], operands[1:]
        lines, errors = [], []
        for operand in operands:
            try:
                for hdfs in self._expand(operand, "stat"):
                    lines.append(self._stat(fmt, hdfs))
            except _FsError as exc:
                errors.append(exc.message)
        return self._result(lines, errors)

    def _stat(self, fmt, hdfs):
        local = self.local_path(hdfs)
        is_dir = os.path.isdir(local)
        mtime = os.path.getmtime(local)
        owner, group = self._owners.get(hdfs, (self.user, self.group))
        mode = self._modes.get(hdfs, _DEFAULT_DIR_MODE if is_dir else _DEFAULT_FILE_MODE)
        values = {
            "b": str(0 if is_dir else os.path.getsize(local)), "F": "directory" if is_dir else "regular file",
            "g": group, "n": posixpath.basename(hdfs) or "/", "o": str(_BLOCK_SIZE),
            "r": "0" if is_dir else str(self.replication), "u": owner, "a": "%o" % mode,
            "A": ("d" if is_dir else "-") + _perm_string(mode),
            "y": time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime(mtime)), "Y": str(int(mtime * 1000)),
        }
        return re.sub(r"%([bFgnoruaAyY])", lambda m: values[m.group(1)], fmt)

    @staticmethod
    def _result(lines, errors):
        stdout = "".join(line + "\n" for line in lines)
        stderr = "".join(error + "\n" for error in errors)
        return CommandResult(1 if errors else 0, stdout, stderr)

    _HANDLERS = {
        "-ls": _cmd_ls, "-test": _cmd_test, "-mkdir": _cmd_mkdir, "-mv": _cmd_mv, "-cp": _cmd_cp,
        "-put": _cmd_put, "-copyFromLocal": _cmd_put, "-get": _cmd_get, "-copyToLocal": _cmd_get,
        "-cat": _cmd_cat, "-text": _cmd_text, "-appendToFile": _cmd_append, "-rm": _cmd_rm,
        "-rmdir": _cmd_rmdir, "-du": _cmd_du, "-count": _cmd_count, "-touchz": _cmd_touchz,
        "-chmod": _cmd_chmod, "-chown": _cmd_chown, "-stat": _cmd_stat,
    }


class _FsError(Exception):
    def __init__(self, message, stdout=""):
        super(_FsError, self).__init__(message)
        self.message = message
        self.stdout = stdout


def _perm_string(mode):
    bits = ""
    for shift in (6, 3, 0):
        part = (mode >> shift) & 7
        bits += ("r" if part & 4 else "-") + ("w" if part & 2 else "-") + ("x" if part & 1 else "-")
    return bits


def _apply_mode(mode_text, current):
    if _OCTAL_RE.match(mode_text):
        return int(mode_text, 8) & 0o777
    mode = current
    for clause in mode_text.split(","):
        match = _SYMBOLIC_RE.match(clause)
        if not match:
            raise ValueError(mode_text)
        who, op, perms = match.groups()
        who = who.replace("a", "ugo") or "ugo"
        value = (4 if "r" in perms else 0) | (2 if "w" in perms else 0) | (1 if "x" in perms or "X" in perms else 0)
        for target in who:
            shift = {"u": 6, "g": 3, "o": 0}[target]
            if op == "+":
                mode |= value << shift
            elif op == "-":
                mode &= ~(value << shift)
            else:
                mode = (mode & ~(7 << shift)) | (value << shift)
    return mode & 0o777


def _human(size):
    value = float(size)
    for unit in ("", " K", " M", " G", " T"):
        if value < 1024 or unit == " T":
            return ("%d" % value) if unit == "" else ("%.1f%s" % (value, unit))
        value /= 1024.0
    return str(size)


# ===========================================================================================
# subprocess stand-in
# ===========================================================================================
RecordedCommand = namedtuple("RecordedCommand", "args kwargs")


class CommandRecorder(object):
    """Replacement for ``subprocess.run/check_output/check_call/call/Popen``.

    Rules map commands to outcomes::

        recorder.add_rule("beeline", stdout="OK")                     # program basename
        recorder.add_rule(r"hdfs dfs -count", handler=fake.run_shell)  # regex on the joined command
        recorder.add_rule("sftp", returncode=1, stderr="Connection refused", times=1)

    Unmatched commands succeed with the default outcome.  ``calls`` keeps every invocation.
    """

    def __init__(self, default_returncode=0, default_stdout="", default_stderr=""):
        self.calls = []
        self._rules = []
        self.default = (default_returncode, default_stdout, default_stderr)

    def add_rule(self, match, returncode=0, stdout="", stderr="", exc=None, handler=None, times=None):
        self._rules.append({"match": match, "result": (returncode, stdout, stderr), "exc": exc,
                            "handler": handler, "times": times})
        return self

    @staticmethod
    def _joined(args):
        return args if isinstance(args, str) else " ".join(str(a) for a in args)

    def _matches(self, match, args):
        joined = self._joined(args)
        if callable(match):
            return bool(match(args))
        first = joined.split()[0] if joined.split() else ""
        if os.path.basename(first) == match:
            return True
        return re.search(match, joined) is not None

    def _outcome(self, args, kwargs):
        self.calls.append(RecordedCommand(args, kwargs))
        for rule in self._rules:
            if rule["times"] is not None and rule["times"] <= 0:
                continue
            if not self._matches(rule["match"], args):
                continue
            if rule["times"] is not None:
                rule["times"] -= 1
            if rule["exc"] is not None:
                raise rule["exc"]
            if rule["handler"] is not None:
                result = rule["handler"](args)
                return tuple(result)
            return rule["result"]
        return self.default

    @staticmethod
    def _encode(text, kwargs):
        textual = kwargs.get("universal_newlines") or kwargs.get("text") or kwargs.get("encoding")
        if textual or text is None:
            return text
        return text.encode("utf-8") if isinstance(text, str) else text

    def run(self, args, **kwargs):
        returncode, out, err = self._outcome(args, kwargs)
        captured = kwargs.get("capture_output") or kwargs.get("stdout") == subprocess.PIPE
        completed = subprocess.CompletedProcess(args, returncode, self._encode(out, kwargs) if captured else None,
                                                self._encode(err, kwargs) if captured or kwargs.get("stderr") else None)
        if kwargs.get("check") and returncode != 0:
            raise subprocess.CalledProcessError(returncode, args, completed.stdout, completed.stderr)
        return completed

    def check_output(self, args, **kwargs):
        returncode, out, err = self._outcome(args, kwargs)
        if returncode != 0:
            raise subprocess.CalledProcessError(returncode, args, self._encode(out, kwargs), self._encode(err, kwargs))
        return self._encode(out, kwargs)

    def check_call(self, args, **kwargs):
        returncode, _, _ = self._outcome(args, kwargs)
        if returncode != 0:
            raise subprocess.CalledProcessError(returncode, args)
        return 0

    def call(self, args, **kwargs):
        return self._outcome(args, kwargs)[0]

    def popen(self, args, **kwargs):
        returncode, out, err = self._outcome(args, kwargs)
        return _FakePopen(args, returncode, self._encode(out, kwargs), self._encode(err, kwargs))

    def commands(self, program=None):
        """Recorded commands as strings, optionally only those of one program."""
        result = [self._joined(call.args) for call in self.calls]
        if program:
            result = [c for c in result if c.split() and os.path.basename(c.split()[0]) == program]
        return result

    def install(self, monkeypatch, module=subprocess):
        for name, func in (("run", self.run), ("check_output", self.check_output), ("check_call", self.check_call),
                           ("call", self.call), ("Popen", self.popen)):
            monkeypatch.setattr(module, name, func)
        return self


class _FakePopen(object):

    def __init__(self, args, returncode, stdout, stderr):
        self.args = args
        self.returncode = returncode
        self.pid = 4242
        self._out = stdout
        self._err = stderr

    def communicate(self, input=None, timeout=None):  # pylint: disable=redefined-builtin
        return self._out, self._err

    def wait(self, timeout=None):
        return self.returncode

    def poll(self):
        return self.returncode

    def kill(self):
        pass

    terminate = kill

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


# ===========================================================================================
# SMTP
# ===========================================================================================
SentEmail = namedtuple("SentEmail", "from_addr to_addrs subject body message host port")


class FakeSmtp(object):
    """``smtplib.SMTP`` replacement.  Use ``FakeSmtp.install(monkeypatch)``, which returns an
    isolated subclass whose ``outbox`` collects :class:`SentEmail` records."""

    outbox = []
    instances = []
    fail_login = False
    fail_send = False

    def __init__(self, host="", port=0, local_hostname=None, timeout=None, source_address=None):
        self.host = host
        self.port = port
        self.timeout = timeout
        self.logged_in_as = None
        self.tls = False
        self.closed = False
        type(self).instances.append(self)

    @classmethod
    def install(cls, monkeypatch, fail_login=False, fail_send=False):
        import smtplib
        isolated = type("IsolatedFakeSmtp", (cls,), {"outbox": [], "instances": [], "fail_login": fail_login,
                                                    "fail_send": fail_send})
        monkeypatch.setattr(smtplib, "SMTP", isolated)
        monkeypatch.setattr(smtplib, "SMTP_SSL", isolated)
        return isolated

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.quit()
        return False

    def set_debuglevel(self, level):
        pass

    def ehlo(self, name=""):
        return 250, b"fake-smtp.synthmart.example"

    helo = ehlo

    def starttls(self, *args, **kwargs):
        self.tls = True
        return 220, b"2.0.0 Ready to start TLS"

    def login(self, user, password):
        import smtplib
        if type(self).fail_login:
            raise smtplib.SMTPAuthenticationError(535, b"5.7.8 Authentication credentials invalid")
        self.logged_in_as = user
        return 235, b"2.7.0 Authentication successful"

    def sendmail(self, from_addr, to_addrs, msg, mail_options=(), rcpt_options=()):
        import smtplib
        if type(self).fail_send:
            raise smtplib.SMTPRecipientsRefused({str(to_addrs): (550, b"mailbox unavailable")})
        text = msg.decode("utf-8") if isinstance(msg, bytes) else msg
        parsed = email.message_from_string(text)
        recipients = [to_addrs] if isinstance(to_addrs, str) else list(to_addrs)
        type(self).outbox.append(SentEmail(from_addr, recipients, parsed.get("Subject"), _message_body(parsed),
                                           parsed, self.host, self.port))
        return {}

    def send_message(self, msg, from_addr=None, to_addrs=None, mail_options=(), rcpt_options=()):
        recipients = to_addrs or [a.strip() for field in ("To", "Cc", "Bcc") for a in (msg.get(field) or "").split(",")
                                  if a.strip()]
        return self.sendmail(from_addr or msg.get("From"), recipients, msg.as_string())

    def noop(self):
        return 250, b"OK"

    def quit(self):
        self.closed = True
        return 221, b"Bye"

    close = quit


def _message_body(message):
    if message.is_multipart():
        parts = []
        for part in message.walk():
            if part.get_content_maintype() == "text" and not part.get_filename():
                payload = part.get_payload(decode=True)
                parts.append(payload.decode(part.get_content_charset() or "utf-8") if payload else "")
        return "\n".join(parts)
    payload = message.get_payload(decode=True)
    return payload.decode(message.get_content_charset() or "utf-8") if payload else message.get_payload()


# ===========================================================================================
# HTTP
# ===========================================================================================
class FakeResponse(object):
    """Minimal ``requests.Response``."""

    def __init__(self, status_code=200, json_data=None, text=None, headers=None, url=None, reason=None,
                 content=None):
        import json as _json
        self.status_code = status_code
        self._json = json_data
        if text is None and json_data is not None:
            text = _json.dumps(json_data)
        self.text = text if text is not None else (content.decode("utf-8") if content else "")
        self.content = content if content is not None else self.text.encode("utf-8")
        self.headers = dict(headers or {})
        self.url = url
        self.reason = reason or ("OK" if status_code < 400 else "Error")

    @property
    def ok(self):
        return self.status_code < 400

    def json(self):
        import json as _json
        if self._json is not None:
            return self._json
        return _json.loads(self.text)

    def raise_for_status(self):
        if self.status_code >= 400:
            message = "%s %s for url: %s" % (self.status_code, self.reason, self.url)
            try:
                import requests
                raise requests.HTTPError(message, response=self)
            except ImportError:  # pragma: no cover
                raise RuntimeError(message)

    def iter_content(self, chunk_size=1024):
        for start in range(0, len(self.content), chunk_size):
            yield self.content[start:start + chunk_size]

    def close(self):
        pass

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


RecordedRequest = namedtuple("RecordedRequest", "method url kwargs")


class FakeRequestsSession(object):
    """Routes requests to canned responses.

    ``add_response(method, url, ...)`` matches the URL exactly, by prefix (``match="prefix"``) or
    regular expression (``match="regex"``); routes with ``times`` are consumed, so an SSL error
    followed by a success is two routes.  Unmatched requests raise AssertionError (or return 404
    with ``strict=False``).
    """

    def __init__(self, strict=True):
        self.strict = strict
        self.headers = {}
        self.verify = True
        self.auth = None
        self.calls = []
        self._routes = []

    def add_response(self, method, url, response=None, status_code=200, json_data=None, text=None, exc=None,
                     times=None, match="exact", headers=None):
        if response is None and exc is None:
            response = FakeResponse(status_code, json_data=json_data, text=text, url=url, headers=headers)
        self._routes.append({"method": method.upper(), "url": url, "response": response, "exc": exc,
                             "times": times, "match": match})
        return self

    def _route_matches(self, route, method, url):
        if route["method"] not in ("*", method):
            return False
        if route["match"] == "prefix":
            return url.startswith(route["url"])
        if route["match"] == "regex":
            return re.search(route["url"], url) is not None
        if route["match"] == "glob":
            return fnmatch.fnmatch(url, route["url"])
        return url.split("?", 1)[0] == route["url"].split("?", 1)[0]

    def request(self, method, url, **kwargs):
        method = method.upper()
        self.calls.append(RecordedRequest(method, url, kwargs))
        for route in self._routes:
            if route["times"] is not None and route["times"] <= 0:
                continue
            if not self._route_matches(route, method, url):
                continue
            if route["times"] is not None:
                route["times"] -= 1
            if route["exc"] is not None:
                raise route["exc"]
            if route["response"].url is None:
                route["response"].url = url
            return route["response"]
        if self.strict:
            raise AssertionError("unexpected HTTP request %s %s (routes: %s)"
                                 % (method, url, ["%s %s" % (r["method"], r["url"]) for r in self._routes]))
        return FakeResponse(404, text="not found", url=url)

    def get(self, url, **kwargs):
        return self.request("GET", url, **kwargs)

    def post(self, url, **kwargs):
        return self.request("POST", url, **kwargs)

    def put(self, url, **kwargs):
        return self.request("PUT", url, **kwargs)

    def patch(self, url, **kwargs):
        return self.request("PATCH", url, **kwargs)

    def delete(self, url, **kwargs):
        return self.request("DELETE", url, **kwargs)

    def head(self, url, **kwargs):
        return self.request("HEAD", url, **kwargs)

    @property
    def last_call(self):
        return self.calls[-1] if self.calls else None

    def close(self):
        pass

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def install(self, monkeypatch):
        """Route ``requests.get/post/...`` and ``requests.Session()`` to this fake."""
        import requests
        for name in ("get", "post", "put", "patch", "delete", "head", "request"):
            monkeypatch.setattr(requests, name, getattr(self, name))
        monkeypatch.setattr(requests, "Session", lambda: self)
        return self


# ===========================================================================================
# SQL runner and alerting
# ===========================================================================================
SqlCall = namedtuple("SqlCall", "method relative_path params statements")


class RecordingSqlRunner(object):
    """Drop-in for ``common.sql_runner.SqlRunner`` that records instead of executing.

    ``results`` maps relative paths to a DataFrame or a callable ``(relative_path, params)``.
    With ``render=True`` each file is loaded and rendered with the real ``render_sql``, so
    unresolved ``${hivevar:...}`` parameters fail the test like they would fail the job.
    """

    def __init__(self, spark=None, config=None, sql_root=None, dry_run=False, results=None, render=False):
        self.spark = spark
        self.config = config
        self.sql_root = sql_root
        self.dry_run = dry_run
        self.results = dict(results or {})
        self.render = render
        self.calls = []

    def rendered(self, relative_path, params=None):
        from store_analytics.common.sql_runner import load_sql_file, render_sql
        return render_sql(load_sql_file(relative_path, sql_root=self.sql_root), dict(params or {}))

    def _result(self, relative_path, params):
        result = self.results.get(relative_path)
        if callable(result) and not hasattr(result, "schema"):
            return result(relative_path, params)
        return result

    def _record(self, method, relative_path, params, statements=None):
        if self.render and relative_path is not None:
            self.rendered(relative_path, params)
        self.calls.append(SqlCall(method, relative_path, dict(params or {}), statements))

    def run_file(self, relative_path, params=None):
        self._record("run_file", relative_path, params)
        return self._result(relative_path, params)

    def query_file(self, relative_path, params=None):
        self._record("query_file", relative_path, params)
        result = self._result(relative_path, params)
        if result is None:
            raise AssertionError("RecordingSqlRunner: no result configured for query_file(%r)" % relative_path)
        return result

    def run_statements(self, statements, params=None, source="<inline>"):
        self._record("run_statements", None, params, list(statements or []))
        return self._result(source, params)

    def files_run(self):
        return [call.relative_path for call in self.calls if call.relative_path]

    def params_for(self, relative_path):
        for call in reversed(self.calls):
            if call.relative_path == relative_path:
                return call.params
        raise KeyError("%s was not run (ran: %s)" % (relative_path, self.files_run()))

    def assert_ran(self, relative_path, **expected_params):
        params = self.params_for(relative_path)
        mismatched = dict((k, (v, params.get(k))) for k, v in expected_params.items() if str(params.get(k)) != str(v))
        if mismatched:
            raise AssertionError("%s ran with unexpected params (expected, got): %s" % (relative_path, mismatched))


class FakeAlertManager(object):
    """Records alerts instead of sending them; routing mirrors AlertManager.notify
    (CRITICAL -> e-mail + PagerDuty, WARN -> e-mail, INFO -> webhook)."""

    def __init__(self, config=None, dry_run=False):
        self.config = config
        self.dry_run = dry_run
        self.reset()

    def reset(self):
        self.emails = []
        self.pages = []
        self.webhooks = []
        self.notifications = []

    def send_email(self, subject, html_body, recipients=None, attachments=None):
        self.emails.append({"subject": subject, "html_body": html_body, "recipients": list(recipients or []),
                            "attachments": list(attachments or [])})
        return True

    def send_pagerduty(self, summary, severity, details=None):
        self.pages.append({"summary": summary, "severity": severity, "details": dict(details or {})})
        return True

    def send_webhook(self, text):
        self.webhooks.append(text)
        return True

    def notify(self, severity, subject, body):
        level = str(severity).upper()
        self.notifications.append({"severity": level, "subject": subject, "body": body})
        if level == "CRITICAL":
            self.send_email(subject, body)
            self.send_pagerduty(subject, "critical", {"body": body})
        elif level == "WARN":
            self.send_email(subject, body)
        else:
            self.send_webhook("%s: %s" % (subject, body))
        return True

    @property
    def sent_count(self):
        return len(self.emails) + len(self.pages) + len(self.webhooks)
