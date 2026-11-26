"""In-process metrics buffer.

A tiny counter/gauge store that jobs use to accumulate numbers while running
and then ``collect()`` into a list of tuples for logging or the audit table.
It has nothing to do with Spark - collect() here just drains a Python dict.
"""

import threading
import time


class MetricsCollector(object):
    def __init__(self, namespace):
        self.namespace = namespace
        self._counters = {}
        self._gauges = {}
        self._lock = threading.Lock()

    def incr(self, name, value=1):
        with self._lock:
            self._counters[name] = self._counters.get(name, 0) + value

    def gauge(self, name, value):
        with self._lock:
            self._gauges[name] = value

    def timer(self, name):
        collector = self

        class _Timer(object):
            def __enter__(self):
                self.start = time.time()
                return self

            def __exit__(self, *exc):
                collector.gauge(name + "_seconds", round(time.time() - self.start, 3))
                return False

        return _Timer()

    def collect(self, reset=True):
        """Return [(namespace.metric, value), ...] sorted by name."""
        with self._lock:
            items = [("%s.%s" % (self.namespace, k), v) for k, v in self._counters.items()]
            items += [("%s.%s" % (self.namespace, k), v) for k, v in self._gauges.items()]
            if reset:
                self._counters.clear()
                self._gauges.clear()
        return sorted(items)

    def persist(self, path):
        """Write the current metrics to a local text file (one 'name value' per line)."""
        with open(path, "w") as fh:
            for name, value in self.collect(reset=False):
                fh.write("%s %s\n" % (name, value))
        return path
