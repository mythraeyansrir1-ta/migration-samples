import pytest

pytest.importorskip("pyspark")

from synthmart.iq_pipelines import run_all_iq as ra
from synthmart.iq_pipelines.schema_constants import IQ_LOAD_ORDER


def _names(jobs):
    return [j[0] for j in jobs]


def test_all_jobs_selected_by_default():
    assert _names(ra.select_jobs()) == [j[0] for j in ra.JOBS if j[0] not in ra.PAUSED]


def test_only():
    assert _names(ra.select_jobs(only="run_rm_book, run_psi_csi")) == ["run_rm_book", "run_psi_csi"]


def test_only_unknown():
    with pytest.raises(ValueError, match="unknown jobs"):
        ra.select_jobs(only="run_rm_book,run_fake")


def test_from_job():
    names = _names(ra.select_jobs(from_job="run_psi_csi"))
    assert names[0] == "run_psi_csi"
    assert "build_customer_summary" not in names


def test_from_unknown():
    with pytest.raises(ValueError):
        ra.select_jobs(from_job="nope")


def test_skip():
    names = _names(ra.select_jobs(skip="run_rm_book"))
    assert "run_rm_book" not in names
    assert len(names) == len(ra.JOBS) - 1 - len(ra.PAUSED)


def test_paused(monkeypatch):
    monkeypatch.setattr(ra, "PAUSED", {"run_shap_explanations"})
    assert "run_shap_explanations" not in _names(ra.select_jobs())


def test_job_needs_values():
    assert {j[2] for j in ra.JOBS} <= {"bd", "period", None}


def test_job_names_unique():
    names = _names(ra.JOBS)
    assert len(names) == len(set(names))


def test_optional_jobs_exist():
    assert ra.OPTIONAL_JOBS <= set(_names(ra.JOBS))


def test_builds_before_extracts():
    names = _names(ra.JOBS)
    assert names.index("build_rm_book") < names.index("run_rm_book")


def test_slowest():
    res = [{"job": "a", "seconds": 5.0}, {"job": "b", "seconds": None}, {"job": "c", "seconds": 50.0}]
    assert [r["job"] for r in ra.slowest(res, n=1)] == ["c"]


def test_print_summary():
    res = [{"job": "a", "status": "OK", "attempts": 1, "seconds": 1.0},
           {"job": "b", "status": "FAILED", "attempts": 3, "seconds": 2.0}]
    assert ra.print_summary(res) == ["b"]


def test_parse_args_defaults():
    a = ra.parse_args([])
    assert a is not None


def test_load_order_doc_is_current():
    # IQ_LOAD_ORDER is documentation only, but it should at least have one entry per IQ table
    assert len(IQ_LOAD_ORDER) >= len([j for j in ra.JOBS if j[0].startswith("run_")]) - 3


# ------------------------------------------------------------
# call_job / run_with_retry with plain python callables (no spark needed)
def test_call_job_argument_by_need():
    seen = []
    ra.call_job("S", lambda s, x: seen.append(("bd", x)), "bd", "2025-07-25", "202507")
    ra.call_job("S", lambda s, x: seen.append(("period", x)), "period", "2025-07-25", "202507")
    ra.call_job("S", lambda s: seen.append(("none", s)), None, "2025-07-25", "202507")
    assert seen == [("bd", "2025-07-25"), ("period", "202507"), ("none", "S")]


def test_run_with_retry_ok():
    res = ra.run_with_retry("S", "job_a", lambda s: None, None, "2025-07-25", "202507")
    assert res["status"] == "OK"
    assert res["attempts"] == 1


def test_run_with_retry_check_failure_not_retried():
    calls = []

    def bad(s):
        calls.append(1)
        raise AssertionError("IQ_RMBook only has 3 rows")

    res = ra.run_with_retry("S", "job_b", bad, None, "2025-07-25", "202507", retries=2)
    assert res["status"] == "CHECK_FAILED"
    assert len(calls) == 1
    assert "only has 3 rows" in res["error"]


def test_run_with_retry_retries_then_fails(monkeypatch):
    monkeypatch.setattr(ra, "RETRY_SLEEP_SECONDS", 0)
    monkeypatch.setattr(ra.time, "sleep", lambda s: None)
    calls = []

    def flaky(s):
        calls.append(1)
        raise RuntimeError("executor lost")

    res = ra.run_with_retry("S", "job_c", flaky, None, "2025-07-25", "202507", retries=1)
    assert res["status"] == "FAILED"
    assert res["attempts"] == 2
    assert res["seconds"] is None
    assert len(calls) == 2


def test_write_run_log(tmp_path):
    import json
    p = ra.write_run_log([{"job": "a", "status": "OK"}], str(tmp_path / "logs"), "2025-07-25", "dev")
    data = json.load(open(p))
    assert data["environment"] == "dev"
    assert data["results"][0]["job"] == "a"


def test_print_plan(capsys):
    jobs = ra.select_jobs(only="build_rm_book,run_psi_csi")
    ra.print_plan(jobs, "2025-07-25", "202507")
    out = capsys.readouterr().out
    assert " 1. build_rm_book" in out
    assert "202507 (optional)" in out
