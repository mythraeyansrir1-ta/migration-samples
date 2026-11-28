"""Tests for store_analytics.ingestion.file_landing_validator (no Spark; FakeHdfs)."""
import datetime
import gzip
import os

import pytest

from sa_testkit import sample_rows

from store_analytics.common.exceptions import LandingFileError
from store_analytics.common.hdfs_utils import HdfsClient
from store_analytics.ingestion import file_landing_validator as flv
from store_analytics.ingestion.feed_registry import get_feed_spec

RUN_DATE = datetime.date(2024, 1, 15)


@pytest.fixture
def validator(job_config, fake_hdfs):
    return flv.LandingValidator(job_config, HdfsClient(job_config))


def land(fake_hdfs, feed, files, control=True):
    for name, text in files.items():
        fake_hdfs.write_file("/data/synthmart/landing/%s/20240115/%s" % (feed, name), text)
    if control:
        fake_hdfs.write_file("/data/synthmart/control/%s/20240115/%s" % (feed, sample_rows.control_file_name(feed)),
                             sample_rows.control_file_content(feed))


# ---------------------------------------------------------------------------------------------
# control records
# ---------------------------------------------------------------------------------------------
def test_parse_control_file():
    record = flv.parse_control_file("# re-sent by WMS\nPOS_TXN|2024-01-15|48|9B2C" + "0" * 28 +
                                    "|2024-01-16 01:12:44\n\n")
    assert record.feed_code == "POS_TXN"
    assert record.business_date == RUN_DATE
    assert record.record_count == 48
    assert record.md5 == "9b2c" + "0" * 28
    assert record.generated_ts == datetime.datetime(2024, 1, 16, 1, 12, 44)
    assert flv.parse_control_file(flv.format_control_record(record)) == record


@pytest.mark.parametrize("text, fragment", [
    ("", "empty"),
    ("POS_TXN|2024-01-15|48", "fields"),
    ("POS_TXN|15.01.2024|48|%s|2024-01-16 01:12:44" % ("a" * 32), "BUSINESS_DATE"),
    ("POS_TXN|2024-01-15|-1|%s|2024-01-16 01:12:44" % ("a" * 32), "RECORD_COUNT"),
    ("POS_TXN|2024-01-15|48|xyz|2024-01-16 01:12:44", "MD5"),
    ("POS_TXN|2024-01-15|48|%s|yesterday" % ("a" * 32), "GENERATED_TS"),
    ("A|2024-01-15|1|%s|2024-01-16 01:12:44\nB|2024-01-15|1|%s|2024-01-16 01:12:44" % ("a" * 32, "b" * 32),
     "exactly one"),
])
def test_parse_control_file_errors(text, fragment):
    with pytest.raises(LandingFileError) as err:
        flv.parse_control_file(text)
    assert fragment in str(err.value)


def test_sample_control_files_parse(sample_data_dir):
    control_root = os.path.join(str(sample_data_dir), "control")
    for feed in os.listdir(control_root):
        folder = os.path.join(control_root, feed, "20240115")
        for name in os.listdir(folder):
            with open(os.path.join(folder, name)) as handle:
                assert flv.parse_control_file(handle.read()).business_date == RUN_DATE


def test_sample_pos_files_match_their_control_record(sample_data_dir, job_config):
    spec = get_feed_spec("pos_transactions", job_config)
    landing = os.path.join(str(sample_data_dir), "landing", "pos_transactions", "20240115")
    count, md5, unexpected = flv.validate_local_directory(spec, landing, RUN_DATE)
    with open(os.path.join(str(sample_data_dir), "control", "pos_transactions", "20240115",
                           "POS_TXN_20240115.ctl")) as handle:
        control = flv.parse_control_file(handle.read())
    assert (count, md5, unexpected) == (control.record_count, control.md5, [])


# ---------------------------------------------------------------------------------------------
# local helpers
# ---------------------------------------------------------------------------------------------
def test_local_md5_and_counts(tmp_path):
    plain = tmp_path / "RETURNS_20240115.dat"
    plain.write_text("a|b\n1|2\n\n3|4\n")
    packed = tmp_path / "RETURNS_20240115.dat.gz"
    with gzip.open(str(packed), "wb") as handle:
        handle.write(b"a|b\n1|2\n\n3|4\n")
    assert flv.md5_of_local_file(str(plain)) == flv.md5_of_local_file(str(packed))
    assert flv.count_delimited_records(str(plain), True) == 2
    assert flv.count_delimited_records(str(packed), False) == 3
    assert flv.md5_of_local_files([str(plain)]) == flv.md5_of_local_file(str(plain))


def test_count_text_records_and_header_check():
    assert flv.count_text_records("h\n1\n2\n", True) == 2
    assert flv.count_text_records("", True) == 0
    assert flv.check_header("a|b|c\n1|2|3", ["a", "b", "c"], "|") == []
    assert flv.check_header("a|c|b\n", ["a", "b", "c"], "|") == ["columns reordered"]
    problems = flv.check_header("a|x\n", ["a", "b"], "|")
    assert "missing columns: b" in problems and "unexpected columns: x" in problems


def test_validate_file_name():
    assert flv.validate_file_name("/landing/RETURNS_20240115.dat", r"RETURNS_\d{8}\.dat")
    assert not flv.validate_file_name("RETURNS_20240115.dat.bak", r"RETURNS_\d{8}\.dat")


# ---------------------------------------------------------------------------------------------
# LandingValidator
# ---------------------------------------------------------------------------------------------
def test_validate_clean_pos_delivery(validator, fake_hdfs, job_config):
    files = sample_rows.landing_files("pos_transactions")
    land(fake_hdfs, "pos_transactions", files)
    spec = get_feed_spec("pos_transactions", job_config)
    spec.extra["expected_columns"] = files[sorted(files)[0]].splitlines()[0].split("|")
    report = validator.validate(spec, RUN_DATE)
    assert report.ok, report.issues
    assert [f.name for f in report.files] == sorted(files)
    assert report.record_count == report.control.record_count == 11
    assert report.md5 == report.control.md5
    assert report.content_verified
    assert report.to_dict()["ok"] is True


def test_validate_reports_problems(validator, fake_hdfs, job_config):
    files = sample_rows.landing_files("pos_transactions")
    files["POS_TXN_S0105_20240114.csv"] = files[sorted(files)[0]]
    files["POS_TXN_S0106_20240115.csv"] = ""
    files["notes.txt"] = "upload log"
    land(fake_hdfs, "pos_transactions", files)
    report = validator.validate(get_feed_spec("pos_transactions", job_config), RUN_DATE)
    codes = set(issue.code for issue in report.issues)
    assert {"WRONG_BUSINESS_DATE", "EMPTY_FILE", "UNEXPECTED_FILE", "RECORD_COUNT_MISMATCH", "MD5_MISMATCH"} <= codes
    assert not report.ok
    assert report.unexpected_files == ["/data/synthmart/landing/pos_transactions/20240115/notes.txt"]
    with pytest.raises(LandingFileError):
        report.raise_for_errors()


def test_validate_missing_control_and_files(validator, fake_hdfs, job_config):
    land(fake_hdfs, "customer_master", sample_rows.landing_files("customer_master"), control=False)
    report = validator.validate(get_feed_spec("customer_master", job_config), RUN_DATE)
    assert report.has_issue("CONTROL_MISSING")
    empty = validator.validate(get_feed_spec("returns", job_config), RUN_DATE)
    assert empty.has_issue("NO_FILES") and not empty.ok


def test_optional_feed_without_files_is_a_warning(validator, job_config, fake_hdfs):
    report = validator.validate(get_feed_spec("promotions", job_config), RUN_DATE)
    assert report.ok
    assert report.warnings[0].code == "NO_FILES"


def test_control_for_wrong_feed_and_date(validator, fake_hdfs, job_config):
    land(fake_hdfs, "pos_line_items", sample_rows.landing_files("pos_line_items"), control=False)
    text = sample_rows.control_file_content("pos_line_items").replace("POS_LINE|2024-01-15", "POS_TXN|2024-01-14")
    fake_hdfs.write_file("/data/synthmart/control/pos_line_items/20240115/POS_LINE_20240115.ctl", text)
    report = validator.validate(get_feed_spec("pos_line_items", job_config), RUN_DATE)
    assert report.has_issue("CONTROL_FEED_CODE") and report.has_issue("CONTROL_BUSINESS_DATE")


def test_hourly_selection_and_low_volume(validator, fake_hdfs, job_config):
    land(fake_hdfs, "clickstream", sample_rows.landing_files("clickstream"), control=False)
    spec = get_feed_spec("clickstream", job_config)
    report = validator.validate(spec, RUN_DATE, hour=7)
    assert [f.name for f in report.files] == ["CLICKSTREAM_20240115_07.json"]
    assert report.record_count == 7
    spec.min_expected_records = 100
    assert validator.validate(spec, RUN_DATE, hour=7).has_issue("LOW_VOLUME")


def test_large_delivery_skips_content_check(job_config, fake_hdfs):
    config = job_config.with_overrides({"ingestion.max_verify_bytes": 10})
    validator = flv.LandingValidator(config, HdfsClient(config))
    land(fake_hdfs, "returns", sample_rows.landing_files("returns"), control=False)
    report = validator.validate(get_feed_spec("returns", config), RUN_DATE)
    assert report.has_issue("CONTENT_NOT_VERIFIED")
    assert report.record_count is None and report.ok


def test_unreadable_landing_dir(validator, fake_hdfs, job_config):
    fake_hdfs.makedirs("/data/synthmart/landing/returns/20240115")
    fake_hdfs.fail_next("-ls", stderr="ls: Permission denied: user=svc_synthmart")
    report = validator.validate(get_feed_spec("returns", job_config), RUN_DATE)
    assert report.has_issue("LANDING_UNREADABLE")
