from synthmart.monitoring import heartbeat


def test_write_and_read_roundtrip(tmp_path):
    path = heartbeat.write_heartbeat("job_x", "stage_1", directory=str(tmp_path / "hb"), now=1000)
    assert path.endswith("job_x.json")
    payload = heartbeat.read_heartbeat("job_x", directory=str(tmp_path / "hb"))
    assert payload["stage"] == "stage_1" and payload["epoch"] == 1000


def test_staleness():
    assert heartbeat.is_stale(None)
    assert not heartbeat.is_stale({"epoch": 1000}, now=1000 + 60)
    assert heartbeat.is_stale({"epoch": 1000}, now=1000 + heartbeat.STALE_AFTER_SECONDS + 1)


def test_missing_heartbeat(tmp_path):
    assert heartbeat.read_heartbeat("nope", directory=str(tmp_path)) is None
