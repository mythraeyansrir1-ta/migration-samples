"""Tests for jobs/run_heavy_backfill.py (workload specs, chunking, resume state, engines, ETA)."""
import json
import os

import pytest

from store_analytics.common.constants import STATUS_FAILED, STATUS_PARTIAL, STATUS_SUCCESS
from store_analytics.common.exceptions import ConfigError
from store_analytics.common.job_base import JobResult
from store_analytics.jobs import run_heavy_backfill as hb


@pytest.fixture
def specs(job_config):
    return hb.load_heavy_jobs(job_config)


@pytest.fixture
def fake_spark(monkeypatch):
    sessions = []

    class Context(object):
        @staticmethod
        def setLocalProperty(key, value):
            return None

        @staticmethod
        def setJobGroup(*args):
            return None

    class Session(object):
        sparkContext = Context

    monkeypatch.setattr(hb, "get_spark_session",
                        lambda name, config, profile=None, extra_conf=None: sessions.append((name, profile, extra_conf))
                        or Session)
    monkeypatch.setattr(hb, "stop_spark_session", lambda spark: True)
    return sessions


def chunk_loader(calls, fail_chunks=(), status_for_failure=STATUS_FAILED):
    def load(group, step):
        class FakeBackfillJob(object):
            job_name = "%s_%s" % (group, step)

            def __init__(self, spark, config, run_date, dry_run=False, params=None):
                self.params = dict(params or {})
                calls.append(self.params)

            def run(self, raise_on_failure=False):
                failed = self.params["chunk_id"] in fail_chunks
                status = status_for_failure if failed else STATUS_SUCCESS
                return JobResult(self.job_name, "run_" + self.params["chunk_id"], status, None, None, {},
                                 "chunk failed" if failed else None)
        return FakeBackfillJob
    return load


def read_state(state_dir):
    files = [f for f in os.listdir(str(state_dir)) if f.endswith(".json")]
    assert len(files) == 1
    with open(os.path.join(str(state_dir), files[0])) as handle:
        return json.load(handle)


# ---------------------------------------------------------------------------------------
# specs and planning
# ---------------------------------------------------------------------------------------
def test_configured_workloads(specs):
    assert set(specs) == {"price_promo_bridge_backfill", "price_elasticity_backfill", "basket_affinity_history",
                          "customer_ltv_rebuild", "web_sessionization_backfill", "promo_effectiveness_history"}
    basket = specs["basket_affinity_history"]
    assert basket.engine == "spark" and basket.mode_params == {"mode": "backfill"}
    assert basket.chunk_unit == "fiscal_period" and basket.params["salt_buckets"] == "32"
    promo = specs["promo_effectiveness_history"]
    assert promo.engine == "hive" and promo.hivevars == {"history_mode": "true"} and promo.mode_params == {}
    assert "26 h" in basket.estimate_text()


def test_parse_mode_param():
    assert hb.parse_mode_param("mode=rebuild") == {"mode": "rebuild"}
    assert hb.parse_mode_param("backfill") == {"mode": "backfill"}
    assert hb.parse_mode_param(None) == {}
    assert hb.parse_mode_param({"mode": "history"}) == {"mode": "history"}


def test_spec_validation():
    with pytest.raises(ConfigError):
        hb.HeavyJobSpec("x", {"chunk_unit": "month", "checkpoint_dir": "/c"})
    with pytest.raises(ConfigError):
        hb.HeavyJobSpec("x", {"step": "features.no_such_step", "checkpoint_dir": "/c"})
    with pytest.raises(ConfigError):
        hb.HeavyJobSpec("x", {"step": "core.web_sessions", "chunk_unit": "quarter", "checkpoint_dir": "/c"})
    with pytest.raises(ConfigError):
        hb.HeavyJobSpec("x", {"step": "core.web_sessions"})
    with pytest.raises(ConfigError):
        hb.HeavyJobSpec("x", {"step": "core.web_sessions", "checkpoint_dir": "/c"}).for_engine("hive")


def test_plan_chunks_alignment(specs):
    chunks = hb.plan_chunks(specs["basket_affinity_history"], "2023-01-29", "2024-02-03")
    assert len(chunks) == 12                                  # FY2023 has 12 fiscal periods
    assert chunks[0].start.isoformat() == "2023-01-29" and chunks[-1].end.isoformat() == "2024-02-03"
    assert chunks[0].chunk_id == "0001_20230129_20230225"
    monthly = hb.plan_chunks(specs["price_promo_bridge_backfill"], "2024-01-10", "2024-03-05")
    assert [(c.start.isoformat(), c.end.isoformat()) for c in monthly] == [
        ("2024-01-10", "2024-01-31"), ("2024-02-01", "2024-02-29"), ("2024-03-01", "2024-03-05")]
    hive = specs["basket_affinity_history"].for_engine("hive")
    assert hive.engine == "hive" and hive.sql == "marts/heavy_basket_affinity_history.hql" and hive.chunk_size == 3


def test_eta_estimator():
    eta = hb.EtaEstimator(total=6, parallelism=2, clock=lambda: 0.0)
    assert eta.eta_seconds(4) is None
    eta.record(3600)
    eta.record(1800)
    assert eta.eta_seconds(4) == 2700 * 2
    assert "ETA" in eta.describe(4) and eta.eta_seconds(0) == 0.0


# ---------------------------------------------------------------------------------------
# runs
# ---------------------------------------------------------------------------------------
def test_spark_backfill_runs_all_chunks(tmp_path, fake_spark):
    calls = []
    code = hb.main(["--env", "dev", "--job", "price_promo_bridge_backfill", "--start-date", "2024-01-01",
                    "--end-date", "2024-03-31", "--state-dir", str(tmp_path)], class_loader=chunk_loader(calls))
    assert code == 0
    assert sorted(c["start_date"] for c in calls) == ["2024-01-01", "2024-02-01", "2024-03-01"]
    params = calls[0]
    assert params["mode"] == "backfill" and params["expand_chain_wide"] == "true"
    assert params["checkpoint_dir"] == "/data/synthmart/checkpoints/build_price_promo_bridge"
    name, profile, extra = fake_spark[0]
    assert profile == "heavy" and extra["spark.yarn.queue"] == "root.synthmart.heavy"
    assert extra["spark.sql.shuffle.partitions"] == "6000" and extra["spark.scheduler.mode"] == "FAIR"
    state = read_state(tmp_path)
    assert [c["status"] for c in state["chunks"]] == ["SUCCESS"] * 3


def test_failure_then_resume(tmp_path, fake_spark):
    calls = []
    argv = ["--job", "customer_ltv_rebuild", "--start-date", "2021-01-01", "--end-date", "2023-12-31",
            "--state-dir", str(tmp_path)]
    code = hb.main(argv, class_loader=chunk_loader(calls, fail_chunks=("0002_20220101_20221231",)))
    assert code == 1
    assert [c["chunk_id"][:4] for c in calls] == ["0001", "0002"]       # fail fast: chunk 3 not started
    state = read_state(tmp_path)
    assert [c["status"] for c in state["chunks"]] == ["SUCCESS", "FAILED", "PENDING"]
    assert calls[0]["mode"] == "rebuild" and calls[0]["rebuild_months"] == "60"

    # a second start without --resume refuses to overwrite finished work
    assert hb.main(argv, class_loader=chunk_loader([])) == 2

    calls = []
    assert hb.main(argv + ["--resume"], class_loader=chunk_loader(calls)) == 0
    assert [c["chunk_id"][:4] for c in calls] == ["0002", "0003"]
    assert all(c["resume"] == "true" for c in calls)
    state = read_state(tmp_path)
    assert [c["attempts"] for c in state["chunks"]] == [1, 2, 1]


def test_restart_archives_previous_state(tmp_path, fake_spark):
    argv = ["--job", "web_sessionization_backfill", "--start-date", "2024-01-01", "--end-date", "2024-01-14",
            "--state-dir", str(tmp_path)]
    assert hb.main(argv, class_loader=chunk_loader([])) == 0
    calls = []
    assert hb.main(argv + ["--param", "restart=true"], class_loader=chunk_loader(calls)) == 0
    assert len(calls) == 2
    assert any(name.endswith(".prev") for name in os.listdir(str(tmp_path)))


def test_partial_chunk_counts_as_unfinished(tmp_path, fake_spark):
    code = hb.main(["--job", "price_elasticity_backfill", "--start-date", "2023-10-01", "--end-date", "2023-12-30",
                    "--state-dir", str(tmp_path), "--no-fail-fast"],
                   class_loader=chunk_loader([], fail_chunks=("0001_20231001_20231230",), status_for_failure=STATUS_PARTIAL))
    assert code == 1


def test_resume_rejects_changed_plan(tmp_path, fake_spark):
    argv = ["--job", "web_sessionization_backfill", "--start-date", "2024-01-01", "--end-date", "2024-01-14",
            "--state-dir", str(tmp_path)]
    hb.main(argv, class_loader=chunk_loader([], fail_chunks=("0002_20240107_20240113",)))
    state_file = os.path.join(str(tmp_path), [f for f in os.listdir(str(tmp_path)) if f.endswith(".json")][0])
    with open(state_file) as handle:
        state = json.load(handle)
    state["chunks"] = state["chunks"][:1]
    with open(state_file, "w") as handle:
        json.dump(state, handle)
    assert hb.main(argv + ["--resume"], class_loader=chunk_loader([])) == 2


def test_hive_workload_runs_beeline_per_chunk(tmp_path, fake_spark):
    beeline_calls = []

    def beeline(sql_file=None, hivevars=None, config=None, dry_run=False):
        beeline_calls.append((sql_file, dict(hivevars), config.get("hive.yarn_queue")))
        return ""
    code = hb.main(["--job", "promo_effectiveness_history", "--start-date", "2023-01-01", "--end-date", "2023-06-30",
                    "--state-dir", str(tmp_path)], beeline=beeline)
    assert code == 0 and fake_spark == []
    assert len(beeline_calls) == 2
    sql_file, hivevars, queue = beeline_calls[0]
    assert sql_file.endswith("sql/marts/mart_promo_effectiveness.hql")
    assert hivevars["history_mode"] == "true" and hivevars["start_dt"] == "2023-01-01"
    assert hivevars["end_dt"] == "2023-03-31" and hivevars["udf_jar"].endswith(".jar")
    assert queue == "root.synthmart.heavy"


def test_engine_override_uses_hive_alternative(tmp_path, fake_spark):
    beeline_calls = []
    code = hb.main(["--job", "basket_affinity_history", "--engine", "hive", "--start-date", "2023-01-29",
                    "--end-date", "2023-07-29", "--state-dir", str(tmp_path)],
                   beeline=lambda **kw: beeline_calls.append(kw["hivevars"]) or "")
    assert code == 0
    assert [(h["start_dt"], h["end_dt"]) for h in beeline_calls] == [("2023-01-29", "2023-04-29"),
                                                                      ("2023-04-30", "2023-07-29")]


def test_beeline_failure_marks_chunk_failed(tmp_path, fake_spark):
    def beeline(**kwargs):
        raise RuntimeError("HiveServer2 connection reset")
    code = hb.main(["--job", "promo_effectiveness_history", "--start-date", "2023-01-01", "--end-date", "2023-03-31",
                    "--state-dir", str(tmp_path)], beeline=beeline)
    assert code == 1
    assert read_state(tmp_path)["chunks"][0]["error"].startswith("RuntimeError")


def test_plan_only_dry_run_writes_nothing(tmp_path, fake_spark):
    calls = []
    code = hb.main(["--job", "basket_affinity_history", "--start-date", "2023-01-29", "--end-date", "2024-02-03",
                    "--state-dir", str(tmp_path), "--dry-run", "--param", "plan_only=true"],
                   class_loader=chunk_loader(calls))
    assert code == 0 and calls == [] and fake_spark == []
    assert os.listdir(str(tmp_path)) == []


def test_cli_errors_and_list(capsys, fake_spark):
    assert hb.main(["--list"]) == 0
    assert "basket_affinity_history" in capsys.readouterr().out
    assert hb.main(["--job", "no_such_job", "--start-date", "2024-01-01", "--end-date", "2024-01-02"]) == 2
    with pytest.raises(SystemExit):
        hb.main(["--job", "basket_affinity_history"])
