"""
File-level validation of a feed's landing directory before anything is read with Spark.

Checks, in order (each produces a :class:`ValidationIssue`; ERROR issues block the load):

1. the landing directory exists and holds at least one file matching the feed pattern
   (``optional`` feeds may be empty);
2. files not matching the pattern are reported (they are moved to the reject area by the
   ingest job, never loaded);
3. the business date embedded in each file name equals the ingest date;
4. zero-byte files (an aborted SFTP transfer leaves a 0-byte file behind);
5. for feeds with ``control_file: true``: the control record exists, parses, carries the
   right FEED_CODE and BUSINESS_DATE, and its RECORD_COUNT / MD5 match the delivered data;
6. the record count reaches ``min_expected_records``.

Control record format (one line, ``|`` separated)::

    FEED_CODE|BUSINESS_DATE|RECORD_COUNT|MD5|GENERATED_TS
    POS_TXN|2024-01-15|48|9b2c...|2024-01-16 01:12:44

RECORD_COUNT counts data records over all files of the feed/day (header rows excluded);
MD5 is the digest of the *uncompressed* data files concatenated in file-name order (the
StoreLine export computes it before gzip, agreed in RDE-1303).
"""
import collections
import datetime
import gzip
import hashlib
import json
import logging
import os
import posixpath
import re

from store_analytics.common.exceptions import LandingFileError

LOG = logging.getLogger(__name__)

SEVERITY_ERROR = "ERROR"
SEVERITY_WARN = "WARN"
SEVERITY_INFO = "INFO"

CONTROL_FIELDS = ("feed_code", "business_date", "record_count", "md5", "generated_ts")
_MD5_RE = re.compile(r"^[0-9a-f]{32}$")
_READ_CHUNK = 1024 * 1024

ControlRecord = collections.namedtuple("ControlRecord", CONTROL_FIELDS)
ValidationIssue = collections.namedtuple("ValidationIssue", "severity code message path")
LandingFile = collections.namedtuple("LandingFile", "path name size")


# ---------------------------------------------------------------------------------------------
# pure helpers
# ---------------------------------------------------------------------------------------------
def parse_control_file(text):
    """Parse the single control record of a ``.ctl`` file into a :class:`ControlRecord`.

    Blank lines and ``#`` comments (the WMS team annotated a few files by hand during the
    2021 cut-over) are ignored.  Raises :class:`LandingFileError` when the record is malformed.
    """
    lines = [line.strip() for line in (text or "").splitlines()
             if line.strip() and not line.strip().startswith("#")]
    if not lines:
        raise LandingFileError("control file is empty")
    if len(lines) > 1:
        raise LandingFileError("control file holds %d records, expected exactly one" % len(lines))
    parts = [part.strip() for part in lines[0].split("|")]
    if len(parts) != len(CONTROL_FIELDS):
        raise LandingFileError("control record has %d fields, expected %d (%s)"
                               % (len(parts), len(CONTROL_FIELDS), "|".join(CONTROL_FIELDS).upper()))
    feed_code, business_date, record_count, md5, generated_ts = parts
    try:
        business = datetime.datetime.strptime(business_date, "%Y-%m-%d").date()
    except ValueError:
        raise LandingFileError("control record BUSINESS_DATE %r is not YYYY-MM-DD" % business_date)
    if not record_count.isdigit():
        raise LandingFileError("control record RECORD_COUNT %r is not a non-negative integer" % record_count)
    md5 = md5.lower()
    if not _MD5_RE.match(md5):
        raise LandingFileError("control record MD5 %r is not a hex digest" % md5)
    try:
        generated = datetime.datetime.strptime(generated_ts, "%Y-%m-%d %H:%M:%S")
    except ValueError:
        raise LandingFileError("control record GENERATED_TS %r is not 'YYYY-MM-DD HH:MM:SS'" % generated_ts)
    return ControlRecord(feed_code.upper(), business, int(record_count), md5, generated)


def format_control_record(record):
    """Inverse of :func:`parse_control_file` (used by the replay tooling and tests)."""
    return "%s|%s|%d|%s|%s\n" % (record.feed_code, record.business_date.strftime("%Y-%m-%d"),
                                 record.record_count, record.md5,
                                 record.generated_ts.strftime("%Y-%m-%d %H:%M:%S"))


def validate_file_name(name, pattern):
    """True when the base name of ``name`` fully matches ``pattern`` (string or compiled)."""
    regex = re.compile(r"^(?:%s)$" % pattern) if isinstance(pattern, str) else pattern
    base = posixpath.basename(str(name).rstrip("/"))
    return bool(regex.match(base))


def _open_local(path):
    if str(path).endswith(".gz"):
        return gzip.open(path, "rb")
    return open(path, "rb")


def md5_of_local_file(path, chunk_size=_READ_CHUNK):
    """Hex MD5 of a local file's (uncompressed) content."""
    digest = hashlib.md5()
    with _open_local(path) as handle:
        while True:
            chunk = handle.read(chunk_size)
            if not chunk:
                break
            digest.update(chunk)
    return digest.hexdigest()


def md5_of_local_files(paths):
    """MD5 over several files concatenated in name order (the control-record convention)."""
    digest = hashlib.md5()
    for path in sorted(paths, key=lambda p: os.path.basename(str(p))):
        with _open_local(path) as handle:
            while True:
                chunk = handle.read(_READ_CHUNK)
                if not chunk:
                    break
                digest.update(chunk)
    return digest.hexdigest()


def count_text_records(text, has_header):
    """Data records in a delivered file's text: non-blank lines minus the header row."""
    lines = [line for line in (text or "").splitlines() if line.strip()]
    if has_header and lines:
        return len(lines) - 1
    return len(lines)


def count_delimited_records(path, has_header):
    """Data records of a local delimited (or JSON-lines / fixed-width) file."""
    count = 0
    with _open_local(path) as handle:
        for raw in handle:
            if raw.strip():
                count += 1
    if has_header and count:
        count -= 1
    return count


def first_line(text):
    for line in (text or "").splitlines():
        if line.strip():
            return line.rstrip("\r\n")
    return None


def check_header(text, expected_columns, delimiter):
    """Compare the header row with the expected column list; returns a list of problems."""
    header = first_line(text)
    if header is None:
        return ["file is empty"]
    columns = [col.strip().strip('"').lower() for col in header.split(delimiter)]
    expected = [col.lower() for col in expected_columns]
    if columns == expected:
        return []
    problems = []
    missing = [col for col in expected if col not in columns]
    extra = [col for col in columns if col not in expected]
    if missing:
        problems.append("missing columns: %s" % ", ".join(missing))
    if extra:
        problems.append("unexpected columns: %s" % ", ".join(extra))
    if not missing and not extra:
        problems.append("columns reordered")
    return problems


# ---------------------------------------------------------------------------------------------
# report
# ---------------------------------------------------------------------------------------------
class ValidationReport(object):
    """Outcome of :meth:`LandingValidator.validate` for one feed / ingest date (/ hour)."""

    def __init__(self, feed, ingest_date, landing_dir, hour=None):
        self.feed = feed
        self.ingest_date = ingest_date
        self.hour = hour
        self.landing_dir = landing_dir
        self.files = []
        self.unexpected_files = []
        self.control = None
        self.control_path = None
        self.record_count = None
        self.md5 = None
        self.total_bytes = 0
        self.issues = []
        self.content_verified = False

    def add(self, severity, code, message, path=None):
        issue = ValidationIssue(severity, code, message, path)
        self.issues.append(issue)
        log = LOG.error if severity == SEVERITY_ERROR else (LOG.warning if severity == SEVERITY_WARN else LOG.info)
        log("[%s %s] %s: %s%s", self.feed, self.ingest_date, code, message, " (%s)" % path if path else "")
        return issue

    @property
    def errors(self):
        return [issue for issue in self.issues if issue.severity == SEVERITY_ERROR]

    @property
    def warnings(self):
        return [issue for issue in self.issues if issue.severity == SEVERITY_WARN]

    @property
    def ok(self):
        return not self.errors

    @property
    def file_paths(self):
        return [f.path for f in self.files]

    def has_issue(self, code):
        return any(issue.code == code for issue in self.issues)

    def raise_for_errors(self):
        if self.errors:
            raise LandingFileError("landing validation failed for %s %s: %s"
                                   % (self.feed, self.ingest_date,
                                      "; ".join("%s %s" % (i.code, i.message) for i in self.errors)),
                                   feed=self.feed, path=self.landing_dir)
        return self

    def to_dict(self):
        return collections.OrderedDict([
            ("feed", self.feed),
            ("ingest_date", str(self.ingest_date)),
            ("hour", self.hour),
            ("landing_dir", self.landing_dir),
            ("files", [f.name for f in self.files]),
            ("unexpected_files", [posixpath.basename(p) for p in self.unexpected_files]),
            ("total_bytes", self.total_bytes),
            ("record_count", self.record_count),
            ("md5", self.md5),
            ("content_verified", self.content_verified),
            ("control", None if self.control is None else collections.OrderedDict([
                ("feed_code", self.control.feed_code),
                ("business_date", str(self.control.business_date)),
                ("record_count", self.control.record_count),
                ("md5", self.control.md5),
                ("generated_ts", str(self.control.generated_ts)),
            ])),
            ("issues", [dict(issue._asdict()) for issue in self.issues]),
            ("ok", self.ok),
        ])

    def to_json(self):
        return json.dumps(self.to_dict(), indent=2, sort_keys=False)

    def __repr__(self):
        return "<ValidationReport %s %s files=%d errors=%d warnings=%d>" % (
            self.feed, self.ingest_date, len(self.files), len(self.errors), len(self.warnings))


# ---------------------------------------------------------------------------------------------
# validator
# ---------------------------------------------------------------------------------------------
class LandingValidator(object):
    """Validates landing directories through an :class:`~store_analytics.common.hdfs_utils.HdfsClient`."""

    def __init__(self, config, hdfs_client, paths=None):
        self.config = config
        self.hdfs = hdfs_client
        if paths is None:
            from store_analytics.common.path_registry import HdfsPaths
            paths = HdfsPaths(config)
        self.paths = paths
        self.verify_content = self._setting("verify_landing_content", True)
        self.max_verify_bytes = int(self._setting("max_verify_bytes", 512 * 1024 * 1024))

    def _setting(self, key, default):
        if self.config is None:
            return default
        value = self.config.get("ingestion.%s" % key) if hasattr(self.config, "get") else None
        return default if value is None else value

    # -- listing ---------------------------------------------------------------------------
    def landing_dir(self, feed_spec, ingest_date, landing_root=None):
        if landing_root:
            return posixpath.join(str(landing_root).rstrip("/"), feed_spec.landing_subdir,
                                  ingest_date.strftime("%Y%m%d"))
        return self.paths.landing_dir(feed_spec.landing_subdir, ingest_date)

    def list_landing(self, directory):
        """``LandingFile`` tuples of the visible files in ``directory`` (sorted by name)."""
        files = []
        for entry in self.hdfs.ls_entries(directory):
            if entry.is_dir:
                continue
            name = posixpath.basename(entry.path.rstrip("/"))
            if name.startswith(("_", ".")):
                continue  # _SUCCESS, .filepart uploads still in flight
            files.append(LandingFile(entry.path, name, entry.size or 0))
        return sorted(files, key=lambda f: f.name)

    # -- main entry point ------------------------------------------------------------------
    def validate(self, feed_spec, ingest_date, hour=None, landing_root=None):
        """Run every file-level check and return a :class:`ValidationReport` (never raises)."""
        directory = self.landing_dir(feed_spec, ingest_date, landing_root)
        report = ValidationReport(feed_spec.name, ingest_date, directory, hour=hour)
        try:
            listed = self.list_landing(directory)
        except Exception as exc:  # HdfsCommandError, permission problems
            report.add(SEVERITY_ERROR, "LANDING_UNREADABLE", "cannot list landing directory: %s" % exc, directory)
            return report

        for landing_file in listed:
            if not feed_spec.matches(landing_file.name):
                report.unexpected_files.append(landing_file.path)
                report.add(SEVERITY_WARN, "UNEXPECTED_FILE", "file does not match %s" % feed_spec.file_pattern,
                           landing_file.path)
                continue
            if hour is not None and feed_spec.file_hour(landing_file.name) != "%02d" % int(hour):
                continue
            report.files.append(landing_file)

        if not report.files:
            severity = SEVERITY_WARN if feed_spec.optional else SEVERITY_ERROR
            report.add(severity, "NO_FILES", "no %s files for %s%s" % (
                feed_spec.name, ingest_date, " hour %02d" % int(hour) if hour is not None else ""), directory)
            if feed_spec.control_file:
                self._check_control(feed_spec, ingest_date, report)
            return report

        report.total_bytes = sum(f.size for f in report.files)
        self._check_file_dates(feed_spec, ingest_date, report)
        self._check_empty_files(report)
        if feed_spec.control_file:
            self._check_control(feed_spec, ingest_date, report)
        if self.verify_content and self._content_check_wanted(feed_spec, report):
            self._verify_content(feed_spec, report)
        self._check_volume(feed_spec, report)
        return report

    # -- individual checks -------------------------------------------------------------------
    def _check_file_dates(self, feed_spec, ingest_date, report):
        for landing_file in report.files:
            file_date = feed_spec.file_date(landing_file.name)
            if file_date is None:
                report.add(SEVERITY_ERROR, "NO_DATE_IN_NAME", "file name carries no business date", landing_file.path)
            elif file_date != ingest_date:
                report.add(SEVERITY_ERROR, "WRONG_BUSINESS_DATE",
                           "file is for %s, landing directory is %s" % (file_date, ingest_date), landing_file.path)

    def _check_empty_files(self, report):
        for landing_file in report.files:
            if landing_file.size == 0:
                report.add(SEVERITY_ERROR, "EMPTY_FILE", "zero-byte file (aborted transfer?)", landing_file.path)

    def _check_control(self, feed_spec, ingest_date, report):
        path = self.paths.control_file(feed_spec.name, feed_spec.feed_code, ingest_date)
        report.control_path = path
        if not self.hdfs.exists(path):
            report.add(SEVERITY_ERROR, "CONTROL_MISSING", "control file not delivered", path)
            return
        try:
            record = parse_control_file(self.hdfs.cat(path))
        except LandingFileError as exc:
            report.add(SEVERITY_ERROR, "CONTROL_MALFORMED", str(exc), path)
            return
        except Exception as exc:  # pylint: disable=broad-except
            report.add(SEVERITY_ERROR, "CONTROL_UNREADABLE", "cannot read control file: %s" % exc, path)
            return
        report.control = record
        if record.feed_code != feed_spec.feed_code:
            report.add(SEVERITY_ERROR, "CONTROL_FEED_CODE", "control record is for %s, expected %s"
                       % (record.feed_code, feed_spec.feed_code), path)
        if record.business_date != ingest_date:
            report.add(SEVERITY_ERROR, "CONTROL_BUSINESS_DATE", "control record is for %s, expected %s"
                       % (record.business_date, ingest_date), path)
        if record.record_count == 0 and report.files:
            report.add(SEVERITY_WARN, "CONTROL_ZERO_RECORDS", "control record announces 0 records", path)

    def _content_check_wanted(self, feed_spec, report):
        if report.total_bytes > self.max_verify_bytes:
            report.add(SEVERITY_INFO, "CONTENT_NOT_VERIFIED",
                       "%d bytes exceed ingestion.max_verify_bytes; MD5 / count left to Spark" % report.total_bytes)
            return False
        return feed_spec.control_file or feed_spec.min_expected_records > 0

    def _verify_content(self, feed_spec, report):
        """Count records and compute the MD5 over the concatenated data files."""
        digest = hashlib.md5()
        count = 0
        for landing_file in report.files:
            try:
                text = self.hdfs.cat(landing_file.path)
            except Exception as exc:  # pylint: disable=broad-except
                report.add(SEVERITY_ERROR, "FILE_UNREADABLE", "cannot read file: %s" % exc, landing_file.path)
                return
            digest.update(text.encode("utf-8"))
            if feed_spec.file_format == "avro":
                continue  # binary container; records are counted by Spark after the read
            count += count_text_records(text, feed_spec.has_header)
            if feed_spec.has_header and feed_spec.file_format in ("delimited", "csv_quoted"):
                expected = feed_spec.get("expected_columns")
                if expected:
                    for problem in check_header(text, expected, feed_spec.delimiter):
                        report.add(SEVERITY_ERROR, "HEADER_MISMATCH", problem, landing_file.path)
        report.content_verified = True
        report.md5 = digest.hexdigest()
        if feed_spec.file_format != "avro":
            report.record_count = count
        control = report.control
        if control is None:
            return
        if report.record_count is not None and control.record_count != report.record_count:
            report.add(SEVERITY_ERROR, "RECORD_COUNT_MISMATCH", "control announces %d records, files hold %d"
                       % (control.record_count, report.record_count), report.control_path)
        if feed_spec.verify_md5 and control.md5 != report.md5:
            report.add(SEVERITY_ERROR, "MD5_MISMATCH", "control MD5 %s, computed %s" % (control.md5, report.md5),
                       report.control_path)

    def _check_volume(self, feed_spec, report):
        if report.record_count is None:
            return
        if report.record_count < feed_spec.min_expected_records:
            severity = SEVERITY_WARN if feed_spec.optional else SEVERITY_ERROR
            report.add(severity, "LOW_VOLUME", "%d records, at least %d expected"
                       % (report.record_count, feed_spec.min_expected_records), report.landing_dir)


def validate_local_directory(feed_spec, directory, ingest_date):
    """Offline variant for scripts/validate_landing_files.py and the hdfs_download sample.

    Works on a local directory (no HDFS); returns ``(record_count, md5, unexpected)``.
    """
    names = sorted(name for name in os.listdir(directory) if not name.startswith(("_", ".")))
    matching = [os.path.join(directory, n) for n in names if feed_spec.matches(n)]
    unexpected = [n for n in names if not feed_spec.matches(n)]
    wrong_dates = [os.path.basename(p) for p in matching if feed_spec.file_date(p) != ingest_date]
    if wrong_dates:
        raise LandingFileError("files for another business date: %s" % ", ".join(wrong_dates),
                               feed=feed_spec.name, path=directory)
    count = sum(count_delimited_records(p, feed_spec.has_header) for p in matching)
    return count, md5_of_local_files(matching) if matching else None, unexpected
