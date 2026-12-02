import json

import pytest

pytest.importorskip("pyspark")

from synthmart.data_engineering import utils as de_utils


def test_no_params(dry_run, capsys):
    assert de_utils.execute_stored_proc_env("usp_IQ_RMBook_Merge", "dev", "/home/workbench") is True
    out = capsys.readouterr().out.strip().splitlines()
    # first line is the get_secret placeholder notice
    assert out[0].startswith("get_secret:")
    assert out[-1] == "DRY_RUN: EXEC dbo.usp_IQ_RMBook_Merge  []"


def test_params_become_placeholders(dry_run, capsys):
    de_utils.execute_stored_proc_env("usp_IQ_DepositTrends_Merge", "dev", "/h", params=["2025-07-27", 1])
    out = capsys.readouterr().out.strip().splitlines()[-1]
    assert "EXEC dbo.usp_IQ_DepositTrends_Merge ?,?" in out
    printed = json.loads(out.split("?,? ", 1)[1])
    assert printed == ["2025-07-27", "1"]


def test_no_connect_when_jaydebeapi_missing(monkeypatch, capsys):
    # DRY_RUN off but jaydebeapi not installed -> still only prints
    monkeypatch.setenv("DRY_RUN", "0")
    monkeypatch.setattr(de_utils, "jaydebeapi", None)
    assert de_utils.execute_stored_proc_env("usp_X", "dev", "/h") is True
    assert "DRY_RUN" in capsys.readouterr().out


def test_connect_path_with_stub(monkeypatch):
    # stub module: records the statement, never opens a socket
    log = []

    class _Cur(object):
        def execute(self, stmt, params):
            log.append((stmt, list(params)))

        def close(self):
            log.append("cur.close")

    class _Conn(object):
        def cursor(self):
            return _Cur()

        def close(self):
            log.append("conn.close")

    class _Stub(object):
        @staticmethod
        def connect(driver, url, creds, jar):
            log.append(("connect", driver, jar))
            return _Conn()

    monkeypatch.setenv("DRY_RUN", "0")
    monkeypatch.setattr(de_utils, "jaydebeapi", _Stub)
    de_utils.execute_stored_proc_env("usp_IQ_JobRuns_Merge", "dev", "/h", params=["a"])
    assert log[0][0] == "connect"
    assert log[1] == ("EXEC dbo.usp_IQ_JobRuns_Merge ?", ["a"])
    assert log[-1] == "conn.close"
