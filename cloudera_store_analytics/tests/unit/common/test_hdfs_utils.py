"""Tests for store_analytics.common.hdfs_utils with ``subprocess.Popen`` replaced by a fake."""
import os
import subprocess

import pytest

from store_analytics.common import hdfs_utils
from store_analytics.common.exceptions import ExternalCommandError, HdfsCommandError
from store_analytics.common.hdfs_utils import CommandResult, HdfsClient

LS_OUTPUT = """Found 3 items
-rw-r--r--   3 svc_synthmart synthmart       4821 2024-01-16 01:12 /data/synthmart/landing/pos_transactions/20240115/POS_TXN_S0101_20240115.csv.gz
-rw-r--r--+  3 svc_synthmart synthmart          0 2024-01-16 01:13 /data/synthmart/landing/pos_transactions/20240115/_SUCCESS
drwxr-xr-x   - svc_synthmart synthmart          0 2024-01-16 01:10 /data/synthmart/landing/pos_transactions/20240115/_tmp
"""


class FakePopen(object):
    """Replays scripted (returncode, stdout, stderr) responses and records every command."""

    calls = []
    script = []
    on_call = None

    def __init__(self, cmd, stdout=None, stderr=None, shell=None, env=None):
        FakePopen.calls.append({"cmd": list(cmd), "shell": shell, "env": env})
        if FakePopen.on_call is not None:
            FakePopen.on_call(list(cmd))
        response = FakePopen.script.pop(0) if FakePopen.script else (0, "", "")
        self.returncode, self._out, self._err = response
        self.killed = False

    def communicate(self, timeout=None):
        if self._out == "TIMEOUT" and not self.killed:
            raise subprocess.TimeoutExpired(cmd="hdfs", timeout=timeout)
        return self._out.encode("utf-8"), self._err.encode("utf-8")

    def kill(self):
        self.killed = True
        self._out = ""


@pytest.fixture
def popen(monkeypatch):
    FakePopen.calls = []
    FakePopen.script = []
    FakePopen.on_call = None
    monkeypatch.setattr(hdfs_utils.subprocess, "Popen", FakePopen)
    monkeypatch.setattr(hdfs_utils.time, "sleep", lambda seconds: None)
    return FakePopen


CONFIG = {"hdfs": {"hdfs_bin": "/opt/cloudera/parcels/CDH/bin/hdfs", "transient_retries": 2}}


def test_run_hdfs_command_uses_argument_list_without_shell(popen):
    popen.script = [(0, "ok\n", "")]
    result = hdfs_utils.run_hdfs_command(["dfs", "-ls", "/data/synthmart"], config=CONFIG)
    assert result == CommandResult(0, "ok\n", "")
    call = popen.calls[0]
    assert call["cmd"] == ["/opt/cloudera/parcels/CDH/bin/hdfs", "dfs", "-ls", "/data/synthmart"]
    assert call["shell"] is False


def test_default_binary_and_leading_hdfs_token(popen):
    hdfs_utils.run_hdfs_command(["hdfs", "dfs", "-test", "-e", "/x"])
    assert popen.calls[0]["cmd"] == ["/usr/bin/hdfs", "dfs", "-test", "-e", "/x"]


def test_failure_raises_hdfs_command_error(popen):
    popen.script = [(1, "", "mkdir: Permission denied: user=svc_synthmart\n")]
    with pytest.raises(HdfsCommandError) as info:
        hdfs_utils.run_hdfs_command(["dfs", "-mkdir", "-p", "/apps/synthmart/x"])
    assert info.value.returncode == 1
    assert "Permission denied" in info.value.stderr
    assert isinstance(info.value, ExternalCommandError)


def test_check_false_returns_result(popen):
    popen.script = [(1, "", "test: no such file\n")]
    result = hdfs_utils.run_hdfs_command(["dfs", "-test", "-e", "/missing"], check=False)
    assert result.returncode == 1


def test_transient_namenode_errors_are_retried(popen):
    popen.script = [
        (255, "", "org.apache.hadoop.ipc.StandbyException: Operation category READ is not supported"),
        (255, "", "Connection refused"),
        (0, "done", ""),
    ]
    result = hdfs_utils.run_hdfs_command(["dfs", "-ls", "/data"], config=CONFIG)
    assert result.stdout == "done"
    assert len(popen.calls) == 3


def test_transient_errors_give_up_after_configured_retries(popen):
    popen.script = [(255, "", "SafeModeException: Name node is in safe mode")] * 5
    with pytest.raises(HdfsCommandError):
        hdfs_utils.run_hdfs_command(["dfs", "-mkdir", "-p", "/x"], config={"hdfs": {"transient_retries": 1}})
    assert len(popen.calls) == 2


def test_timeout_raises(popen):
    popen.script = [(0, "TIMEOUT", "")]
    with pytest.raises(HdfsCommandError, match="timed out"):
        hdfs_utils.run_hdfs_command(["dfs", "-du", "-s", "/data"], timeout=1)


def test_string_command_rejected():
    with pytest.raises(TypeError):
        hdfs_utils.run_external_command("hdfs dfs -ls /")


def test_missing_binary_raises(monkeypatch):
    def boom(*args, **kwargs):
        raise OSError("No such file or directory: /usr/bin/hdfs")

    monkeypatch.setattr(hdfs_utils.subprocess, "Popen", boom)
    with pytest.raises(HdfsCommandError, match="cannot start"):
        hdfs_utils.run_hdfs_command(["dfs", "-ls", "/"])


def test_exists_and_is_dir(popen):
    popen.script = [(0, "", ""), (1, "", ""), (0, "", "")]
    assert hdfs_utils.hdfs_exists("/data/synthmart") is True
    assert hdfs_utils.hdfs_exists("/data/nothing") is False
    assert hdfs_utils.hdfs_is_dir("/data/synthmart") is True
    assert popen.calls[2]["cmd"][-3:] == ["-test", "-d", "/data/synthmart"]


def test_ls_parses_listing(popen):
    popen.script = [(0, LS_OUTPUT, "")]
    entries = hdfs_utils.hdfs_ls_entries("/data/synthmart/landing/pos_transactions/20240115")
    assert len(entries) == 3
    first = entries[0]
    assert first.size == 4821 and first.replication == 3 and first.owner == "svc_synthmart"
    assert first.modified == "2024-01-16 01:12" and first.is_dir is False
    assert entries[1].permissions == "-rw-r--r--+"
    assert entries[2].is_dir is True and entries[2].replication is None


def test_ls_paths_and_missing_directory(popen):
    popen.script = [(0, LS_OUTPUT, ""), (1, "", "ls: `/data/none': No such file or directory")]
    paths = hdfs_utils.hdfs_ls("/data/synthmart/landing/pos_transactions/20240115")
    assert paths[0].endswith("POS_TXN_S0101_20240115.csv.gz")
    assert hdfs_utils.hdfs_ls("/data/none") == []


def test_ls_other_errors_raise(popen):
    popen.script = [(1, "", "ls: Permission denied")]
    with pytest.raises(HdfsCommandError):
        hdfs_utils.hdfs_ls("/data/secure")


def test_parse_ls_output_accepts_bare_paths():
    entries = hdfs_utils.parse_ls_output("/data/a.csv\nhdfs://nameservice1/data/b.csv\nnoise line\n")
    assert [e.path for e in entries] == ["/data/a.csv", "hdfs://nameservice1/data/b.csv"]
    assert entries[0].is_dir is None


def test_du_and_count(popen):
    popen.script = [
        (0, "1048576  3145728  /data/synthmart/raw/pos_transactions\n", ""),
        (0, "           4           17            2097152 /data/synthmart/raw/pos_transactions\n", ""),
    ]
    assert hdfs_utils.hdfs_du("/data/synthmart/raw/pos_transactions") == 1048576
    assert hdfs_utils.hdfs_count("/data/synthmart/raw/pos_transactions") == {"dirs": 4, "files": 17,
                                                                             "bytes": 2097152}
    assert popen.calls[0]["cmd"][-3:] == ["-du", "-s", "/data/synthmart/raw/pos_transactions"]


def test_du_unexpected_output(popen):
    popen.script = [(0, "garbage", "")]
    with pytest.raises(HdfsCommandError):
        hdfs_utils.hdfs_du("/data")


def test_cat_uses_text_for_compressed_files(popen):
    popen.script = [(0, "POS_TXN|2024-01-15|48|abc|2024-01-16 01:12:44\n", ""), (0, "a,b\n", "")]
    assert hdfs_utils.hdfs_cat("/data/synthmart/control/x.ctl").startswith("POS_TXN|")
    hdfs_utils.hdfs_cat("/data/landing/f.csv.gz")
    assert popen.calls[0]["cmd"][2] == "-cat"
    assert popen.calls[1]["cmd"][2] == "-text"


def test_mutating_helpers_build_expected_commands(popen, tmp_path):
    local = tmp_path / "stats.json"
    local.write_text("{}")
    hdfs_utils.hdfs_mkdir("/data/x")
    hdfs_utils.hdfs_mv(["/l/a.csv", "/l/b.csv"], "/raw/ingest_dt=2024-01-15/")
    hdfs_utils.hdfs_rm("/tmp/x", recursive=True, skip_trash=True)
    hdfs_utils.hdfs_put(str(local), "/data/x/stats.json", overwrite=True)
    hdfs_utils.hdfs_touchz("/data/x/_SUCCESS")
    hdfs_utils.hdfs_chmod("/data/x", "750", recursive=True)
    commands = [c["cmd"][1:] for c in popen.calls]
    assert commands == [
        ["dfs", "-mkdir", "-p", "/data/x"],
        ["dfs", "-mv", "/l/a.csv", "/l/b.csv", "/raw/ingest_dt=2024-01-15/"],
        ["dfs", "-rm", "-r", "-skipTrash", "/tmp/x"],
        ["dfs", "-put", "-f", str(local), "/data/x/stats.json"],
        ["dfs", "-touchz", "/data/x/_SUCCESS"],
        ["dfs", "-chmod", "-R", "750", "/data/x"],
    ]


def test_rm_missing_ok(popen):
    popen.script = [(1, "", "rm: `/tmp/gone': No such file or directory"), (1, "", "rm: `/tmp/gone': No such file")]
    assert hdfs_utils.hdfs_rm("/tmp/gone", missing_ok=True) is False
    with pytest.raises(HdfsCommandError):
        hdfs_utils.hdfs_rm("/tmp/gone")


def test_put_missing_local_file(popen, tmp_path):
    with pytest.raises(HdfsCommandError, match="local file not found"):
        hdfs_utils.hdfs_put(str(tmp_path / "nope.txt"), "/data/x")
    assert popen.calls == []


def test_get_replaces_existing_local_file(popen, tmp_path):
    target = tmp_path / "model.pkl"
    target.write_text("old")
    assert hdfs_utils.hdfs_get("/data/synthmart/models/churn_gbt/4.2.0/model.pkl", str(target)) == str(target)
    assert not target.exists()  # removed before the (faked) download
    assert popen.calls[0]["cmd"][1:3] == ["dfs", "-get"]


@pytest.mark.parametrize("mode", ["777; rm -rf /", "999", "", "u+q"])
def test_chmod_rejects_invalid_modes(popen, mode):
    with pytest.raises(ValueError):
        hdfs_utils.hdfs_chmod("/data/x", mode)


def test_client_dry_run_skips_mutations_but_reads(popen):
    popen.script = [(0, "", "")]
    client = HdfsClient(config=CONFIG, dry_run=True)
    assert client.mkdir("/data/x") is None
    client.mv("/a", "/b")
    client.rm("/c", recursive=True)
    client.touchz("/d/_SUCCESS")
    client.write_text("/d/_INGEST_STATS.json", '{"rows": 48}')
    assert popen.calls == []
    assert client.exists("/data/x") is True
    assert len(popen.calls) == 1
    assert client.history[:2] == ["mkdir -p /data/x", "mv /a /b"]
    assert client.history[-1].startswith("write_text /d/_INGEST_STATS.json")


def test_client_list_files_filters_hidden_dirs_and_pattern(popen):
    popen.script = [(0, LS_OUTPUT, ""), (0, LS_OUTPUT, ""), (0, LS_OUTPUT, "")]
    client = HdfsClient(config=CONFIG)
    landing = "/data/synthmart/landing/pos_transactions/20240115"
    files = client.list_files(landing, pattern=r"POS_TXN_S\d{4}_\d{8}\.csv(\.gz)?")
    assert files == [landing + "/POS_TXN_S0101_20240115.csv.gz"]
    assert client.list_files(landing, pattern=r"POS_LINE_.*") == []
    assert client.list_files(landing, include_hidden=True)[-1].endswith("_SUCCESS")


def test_client_move_into_creates_directory(popen):
    client = HdfsClient()
    moved = client.move_into(["/l/a.csv", "/l/b.csv"], "/raw/ingest_dt=2024-01-15")
    assert moved == ["/raw/ingest_dt=2024-01-15/a.csv", "/raw/ingest_dt=2024-01-15/b.csv"]
    assert popen.calls[0]["cmd"][1:] == ["dfs", "-mkdir", "-p", "/raw/ingest_dt=2024-01-15"]
    assert popen.calls[1]["cmd"][1:3] == ["dfs", "-mv"]
    assert client.move_into([], "/raw/x") == []


def test_client_write_text_uploads_content(popen):
    uploaded = {}

    def capture(cmd):
        if "-put" in cmd:
            local = cmd[-2]
            with open(local, encoding="utf-8") as handle:
                uploaded[cmd[-1]] = handle.read()
            uploaded["local"] = local

    popen.on_call = capture
    client = HdfsClient(config={"paths": {"local_staging_dir": "/nonexistent/staging"}})
    target = "/data/synthmart/control/pos_transactions/20240115/_INGEST_STATS.json"
    assert client.write_json(target, {"rows_loaded": 48, "rejects": 0}) == target
    assert '"rows_loaded": 48' in uploaded[target]
    assert not os.path.exists(uploaded["local"])  # temp file cleaned up
    assert popen.calls[0]["cmd"][1:] == ["dfs", "-mkdir", "-p", "/data/synthmart/control/pos_transactions/20240115"]


def test_client_read_json(popen):
    popen.script = [(0, '{"feed": "pos_transactions", "rows": 48}', "")]
    assert HdfsClient().read_json("/x/_INGEST_STATS.json") == {"feed": "pos_transactions", "rows": 48}


class _FakeJvmFs(object):
    def __init__(self, existing):
        self.existing = set(existing)

    def exists(self, path):
        return path.value in self.existing


class _FakePath(object):
    def __init__(self, value):
        self.value = value

    def getFileSystem(self, conf):  # noqa: N802
        return _FakeJvmFs({"file:/tmp/qualified"})


def test_jvm_filesystem_and_path_exists_with_stub_jvm():
    from unittest import mock

    spark = mock.MagicMock()
    hadoop_conf = spark._jsc.hadoopConfiguration.return_value
    fs = _FakeJvmFs({"/data/synthmart/raw"})
    spark._jvm.org.apache.hadoop.fs.FileSystem.get.return_value = fs
    spark._jvm.org.apache.hadoop.fs.Path.side_effect = _FakePath
    assert hdfs_utils.jvm_filesystem(spark) is fs
    spark._jvm.org.apache.hadoop.fs.FileSystem.get.assert_called_with(hadoop_conf)
    assert hdfs_utils.spark_path_exists(spark, "/data/synthmart/raw") is True
    assert hdfs_utils.spark_path_exists(spark, "/data/missing") is False
    assert hdfs_utils.spark_path_exists(spark, "file:/tmp/qualified") is True


@pytest.mark.spark
def test_spark_path_helpers_on_local_filesystem(spark, tmp_path):
    part = tmp_path / "ingest_dt=2024-01-15"
    part.mkdir()
    (part / "part-00000.csv").write_text("a|b\n1|2\n")
    base = "file://" + str(tmp_path)
    assert hdfs_utils.spark_path_exists(spark, base + "/ingest_dt=2024-01-15") is True
    assert hdfs_utils.spark_path_exists(spark, base + "/ingest_dt=2024-01-16") is False
    matches = hdfs_utils.spark_glob(spark, base + "/ingest_dt=2024-01-*")
    assert len(matches) == 1 and matches[0].endswith("ingest_dt=2024-01-15")
    assert hdfs_utils.spark_glob(spark, base + "/nothing-*") == []
    assert hdfs_utils.spark_content_size(spark, base) == len("a|b\n1|2\n")
    assert hdfs_utils.spark_content_size(spark, base + "/missing") == 0
