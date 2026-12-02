import datetime
import json

import pytest

pytest.importorskip("pyspark")

from synthmart.monitoring import job_tracker as jt


def test_alert_queue_persist(tmp_path):
    q = jt.AlertQueue(path=str(tmp_path / "mon" / "pending.json"))
    q.push("run_rm_book", "row count below floor")
    q.push("run_psi_csi", "no rows")
    n = q.persist()           # writes json, nothing to do with spark persist()
    assert n == 2
    data = json.load(open(q.path))
    assert [a["job_nm"] for a in data] == ["run_rm_book", "run_psi_csi"]


def test_alert_file_default_relative():
    assert not jt.ALERT_FILE.startswith("/")


def test_schema():
    assert jt.JOB_RUNS_SCHEMA.fieldNames() == ["job_nm", "run_id", "start_ts", "end_ts", "status_cd", "row_cnt",
                                               "business_date"]


def test_last_success_query(spark, fake_spark_cls):
    ts = datetime.datetime(2025, 7, 27, 6, 0)
    res = spark.createDataFrame([(ts,)], "ts timestamp")

    class _S(fake_spark_cls):
        def sql(self, stmt):
            self.statements.append(stmt)
            return res

    s = _S()
    assert jt.last_success(s, "run_rm_book") == ts
    assert "job_nm = 'run_rm_book'" in s.statements[0]
    assert "status_cd = 'S'" in s.statements[0]


def test_record_run_builds_row(spark, monkeypatch):
    written = {}

    def fake_write(sp, df, table_name, mode="append"):
        written["table"] = table_name
        written["row"] = df.first()
        return len(df.columns)

    monkeypatch.setattr(jt, "write_hive_table_from_schema", fake_write)
    run_id = jt.record_run(spark, "run_rm_book", "2025-07-25", datetime.datetime(2025, 7, 25, 5), "S", 12, run_id="r1")
    assert run_id == "r1"
    assert written["table"].endswith(".aud_job_runs")
    assert written["row"]["status_cd"] == "S"
    assert written["row"]["row_cnt"] == 12


def test_track_failure_queues_alert(spark, monkeypatch, in_tmp):
    statuses = []
    monkeypatch.setattr(jt, "write_hive_table_from_schema",
                        lambda sp, df, t, mode="append": statuses.append(df.first()["status_cd"]))

    def bad():
        raise RuntimeError("upstream missing")

    with pytest.raises(RuntimeError):
        jt.track(spark, "run_x", "2025-07-25", bad)
    assert statuses == ["F"]
    data = json.load(open(jt.ALERT_FILE))
    assert data[0]["msg"] == "upstream missing"


def test_track_success_counts_rows(spark, monkeypatch):
    rows = []
    monkeypatch.setattr(jt, "write_hive_table_from_schema",
                        lambda sp, df, t, mode="append": rows.append(df.first()["row_cnt"]))
    out = jt.track(spark, "run_y", "2025-07-25", lambda: spark.createDataFrame([(1,), (2,)], ["x"]))
    assert out.count() == 2
    assert rows == [2]


def test_alert_queue_push_fields():
    q = jt.AlertQueue(path="unused.json")
    q.push("job_a", "msg")
    item = q.items[0]
    assert set(item) == {"job_nm", "msg", "ts"}
    assert len(item["ts"]) == 19


def test_record_run_generates_run_id(spark, monkeypatch):
    monkeypatch.setattr(jt, "write_hive_table_from_schema", lambda sp, df, t, mode="append": None)
    rid = jt.record_run(spark, "job_z", "2025-07-25", datetime.datetime(2025, 7, 25), "R")
    assert len(rid) == 36 and rid.count("-") == 4
