from synthmart.monitoring.metrics_collector import MetricsCollector


def test_collect_drains_counters_and_gauges():
    m = MetricsCollector("ingest")
    m.incr("rows", 10)
    m.incr("rows", 5)
    m.gauge("lag_minutes", 3)
    assert m.collect() == [("ingest.lag_minutes", 3), ("ingest.rows", 15)]
    assert m.collect() == []


def test_timer_records_seconds():
    m = MetricsCollector("job")
    with m.timer("load"):
        pass
    names = [n for n, _ in m.collect(reset=False)]
    assert names == ["job.load_seconds"]


def test_persist_writes_local_file(tmp_path):
    m = MetricsCollector("x")
    m.incr("a")
    path = m.persist(str(tmp_path / "metrics.txt"))
    assert open(path).read() == "x.a 1\n"
