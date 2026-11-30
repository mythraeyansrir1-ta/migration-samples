import json
import os
import re
from synthmart.utils.misc import chunks, env_flag, dump_json, stamp
import logging
from synthmart.utils.logging_utils import get_logger, quiet_py4j, FMT


def test_chunks():
    assert list(chunks([1, 2, 3, 4, 5], 2)) == [[1, 2], [3, 4], [5]]


def test_chunks_empty():
    assert list(chunks([], 3)) == []


def test_chunks_string():
    assert list(chunks("abcdef", 4)) == ["abcd", "ef"]


def test_env_flag(monkeypatch):
    monkeypatch.setenv("SYNTH_X", "true")
    assert env_flag("SYNTH_X")
    monkeypatch.setenv("SYNTH_X", "0")
    assert not env_flag("SYNTH_X")
    monkeypatch.delenv("SYNTH_X")
    assert not env_flag("SYNTH_X")
    assert env_flag("SYNTH_X", default="yes")


def test_dump_json_creates_dirs(tmp_path):
    p = str(tmp_path / "a" / "b" / "out.json")
    assert dump_json({"x": 1, "when": tmp_path}, p) == p
    with open(p) as fh:
        data = json.load(fh)
    assert data["x"] == 1
    # default=str handles the Path object
    assert data["when"] == str(tmp_path)


def test_dump_json_plain_filename(in_tmp):
    dump_json([1, 2], "plain.json")
    assert os.path.exists(os.path.join(str(in_tmp), "plain.json"))


def test_stamp():
    assert re.match(r"^\d{8}_\d{6}$", stamp())


# ------------------------------------------------------------
# moved in from test_logging_utils.py
def test_logger_has_one_handler():
    log = get_logger("synthmart.test_a")
    log2 = get_logger("synthmart.test_a")
    assert log is log2
    assert len(log.handlers) == 1
    assert log.propagate is False


def test_level_from_env(monkeypatch):
    monkeypatch.setenv("SYNTH_LOG_LEVEL", "WARNING")
    log = get_logger("synthmart.test_b")
    assert log.level == logging.WARNING


def test_explicit_level():
    log = get_logger("synthmart.test_c", level="DEBUG")
    assert log.level == logging.DEBUG


def test_quiet_py4j():
    quiet_py4j()
    assert logging.getLogger("py4j").level == logging.WARN


def test_format_has_name():
    assert "%(name)s" in FMT
