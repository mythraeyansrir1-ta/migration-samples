#!/usr/bin/env python
"""
Heavy backfill runner: multi-hour rebuilds split into restartable chunks.

The workloads are described in config/heavy_jobs.yaml (merge key ``heavy_jobs``)::

    run_heavy_backfill.py --env prod --job basket_affinity_history --start-date 2021-01-31 --end-date 2024-02-03
    run_heavy_backfill.py --env prod --job basket_affinity_history --start-date 2021-01-31 --end-date 2024-02-03 --resume
    run_heavy_backfill.py --env prod --job promo_effectiveness_history --start-date 2019-02-03 --end-date 2024-02-03
    run_heavy_backfill.py --env prod --job price_elasticity_backfill ... --engine hive     # DR path in Hive
    run_heavy_backfill.py --list

How a run works
    1. The range is cut into chunks aligned to ``chunk_unit`` (day, week, month,
       fiscal_period) with ``chunk_size`` units each (common.date_utils.chunk_by_unit).
    2. Progress lives in a JSON state file under ``<checkpoint_dir>/_backfill_state/``
       (HDFS; ``--state-dir`` keeps it on local disk for edge-node runs).  It is written
       after every chunk transition, so a killed run (coordinator timeout, queue
       pre-emption, YARN restart) resumes with ``--resume`` at the first unfinished chunk.
       Starting over a range that already has finished chunks requires ``--resume`` or
       ``--param restart=true`` (the old state is kept as ``.prev``).
    3. Spark workloads (``step: <group>.<step>``) run the registered job once per chunk
       with ``start_date``/``end_date``, the ``mode_param`` (e.g. ``mode=backfill``) and
       the workload ``params`` (a ``--param`` on the command line wins).  The session uses
       ``spark_profile`` plus ``spark_conf`` and is submitted to ``yarn_queue``.
    4. Hive workloads (``sql`` + ``engine: hive``, or ``hive_alternative`` with ``--engine
       hive``) run the SQL file through beeline per chunk with ``start_dt``/``end_dt`` and
       the workload ``hivevars``; the MapReduce queue is switched to ``yarn_queue``.
    5. Up to ``max_parallel_chunks`` chunks run at the same time (``--max-parallel``
       lowers it, never raises it above 4).  After each chunk the runner logs an ETA from
       the measured chunk durations next to the documented runtime estimate.

Exit codes: 0 every chunk succeeded, 1 a chunk failed (state kept for --resume), 2 bad
configuration or arguments.
"""
import argparse
import collections
import datetime
import io
import json
import logging
import math
import os
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor

from store_analytics.common.cli import build_job_arg_parser, params_from_args, validate_date_window
from store_analytics.common.config_loader import load_config, parse_bool
from store_analytics.common.constants import EXIT_CONFIG_ERROR, EXIT_FAILURE, EXIT_SUCCESS, STATUS_FAILED, \
    STATUS_PARTIAL, STATUS_SKIPPED, STATUS_SUCCESS
from store_analytics.common.date_utils import chunk_by_unit, format_date, parse_date, utc_now
from store_analytics.common.exceptions import ConfigError, describe_exception
from store_analytics.common.logging_utils import configure_logging, format_duration, log_banner
from store_analytics.common.spark_session import get_spark_session, stop_spark_session
from store_analytics.common.sql_runner import SqlRunner, resolve_sql_path
from store_analytics.jobs.step_registry import StepRunner, parse_step_ref

LOGGER = logging.getLogger("store_analytics.jobs.run_heavy_backfill")

CHUNK_PENDING = "PENDING"
CHUNK_RUNNING = "RUNNING"
CHUNK_SUCCESS = "SUCCESS"
CHUNK_FAILED = "FAILED"
CHUNK_SKIPPED = "SKIPPED"
DONE_STATES = (CHUNK_SUCCESS, CHUNK_SKIPPED)
VALID_UNITS = ("day", "week", "month", "fiscal_period")
VALID_ENGINES = ("spark", "hive")
MAX_PARALLEL_CHUNKS = 4
STATE_VERSION = 2

Chunk = collections.namedtuple("Chunk", "index chunk_id start end")
_EPOCH = datetime.datetime(1970, 1, 1)


# ---------------------------------------------------------------------------------------
# workload specification
# ---------------------------------------------------------------------------------------
def parse_mode_param(value):
    """``"mode=backfill"`` -> ``{"mode": "backfill"}``; a bare value means ``mode=<value>``."""
    if value in (None, ""):
        return {}
    if isinstance(value, dict):
        return dict((str(k), str(v)) for k, v in value.items())
    text = str(value).strip()
    if "=" in text:
        key, val = text.split("=", 1)
        return {key.strip(): val.strip()}
    return {"mode": text}


def _stringify(value):
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (list, tuple)):
        return ",".join(str(v) for v in value)
    return str(value)


class HeavyJobSpec(object):
    """One entry of heavy_jobs.yaml, validated."""

    def __init__(self, name, data):
        if not isinstance(data, dict):
            raise ConfigError("heavy_jobs.%s must be a mapping" % name, key="heavy_jobs.%s" % name)
        self.name = name
        self.raw = dict(data)
        self.step = data.get("step")
        self.sql = data.get("sql")
        self.engine = (data.get("engine") or ("spark" if self.step else "hive")).lower()
        self.mode_params = parse_mode_param(data.get("mode_param"))
        self.chunk_unit = str(data.get("chunk_unit") or "month").lower()
        self.chunk_size = int(data.get("chunk_size") or 1)
        self.max_parallel_chunks = int(data.get("max_parallel_chunks") or 1)
        self.spark_profile = data.get("spark_profile") or "heavy"
        self.yarn_queue = data.get("yarn_queue")
        self.checkpoint_dir = data.get("checkpoint_dir")
        self.params = dict((str(k), _stringify(v)) for k, v in (data.get("params") or {}).items())
        self.hivevars = dict((str(k), _stringify(v)) for k, v in (data.get("hivevars") or {}).items())
        self.spark_conf = dict((str(k), _stringify(v)) for k, v in (data.get("spark_conf") or {}).items())
        self.estimated_runtime_hours = data.get("estimated_runtime_hours") or {}
        self.estimated_input_rows = data.get("estimated_input_rows")
        self.depends_on = list(data.get("depends_on") or [])
        self.downstream = list(data.get("downstream") or [])
        self.hive_alternative = data.get("hive_alternative") or None
        self.notes = " ".join(str(data.get("notes") or "").split())
        self.validate()

    def validate(self):
        key = "heavy_jobs.%s" % self.name
        if not self.step and not self.sql:
            raise ConfigError("%s needs either step or sql" % key, key=key)
        if self.engine not in VALID_ENGINES:
            raise ConfigError("%s.engine must be one of %s" % (key, VALID_ENGINES), key=key)
        if self.engine == "spark" and not self.step:
            raise ConfigError("%s: engine spark needs a step" % key, key=key)
        if self.engine == "hive" and not self.sql:
            raise ConfigError("%s: engine hive needs a sql file" % key, key=key)
        if self.step:
            try:
                parse_step_ref(self.step)
            except KeyError as exc:
                raise ConfigError("%s.step: %s" % (key, exc.args[0]), key=key)
        if self.chunk_unit not in VALID_UNITS:
            raise ConfigError("%s.chunk_unit must be one of %s" % (key, VALID_UNITS), key=key)
        if self.chunk_size < 1 or self.max_parallel_chunks < 1:
            raise ConfigError("%s: chunk_size and max_parallel_chunks must be >= 1" % key, key=key)
        if not self.checkpoint_dir:
            raise ConfigError("%s.checkpoint_dir is required (resume state)" % key, key=key)

    def for_engine(self, engine):
        """Copy of the spec for ``engine`` (switches to ``hive_alternative`` on request)."""
        engine = (engine or self.engine).lower()
        if engine == self.engine:
            return self
        if engine == "hive" and self.hive_alternative:
            data = dict(self.raw)
            data.update({"engine": "hive", "sql": self.hive_alternative.get("sql"), "step": None,
                         "chunk_unit": self.hive_alternative.get("chunk_unit", self.chunk_unit),
                         "chunk_size": self.hive_alternative.get("chunk_size", self.chunk_size),
                         "max_parallel_chunks": 1})
            data["hivevars"] = dict(self.raw.get("hivevars") or {}, **(self.hive_alternative.get("hivevars") or {}))
            return HeavyJobSpec(self.name, data)
        raise ConfigError("heavy job %s has no %s implementation" % (self.name, engine), key="engine")

    def estimate_text(self):
        hours = self.estimated_runtime_hours
        if not hours:
            return "no runtime estimate"
        return "%s-%s h (typical %s h)" % (hours.get("min", "?"), hours.get("max", "?"), hours.get("typical", "?"))


def load_heavy_jobs(config):
    """``{name: HeavyJobSpec}`` from the ``heavy_jobs`` section (``defaults`` merged in)."""
    section = config.get("heavy_jobs") or {}
    defaults = section.get("defaults") if isinstance(section.get("defaults"), dict) else {}
    specs = collections.OrderedDict()
    for name, data in section.items():
        if name == "defaults":
            continue
        merged = dict(defaults)
        merged.update(data or {})
        specs[name] = HeavyJobSpec(name, merged)
    return specs


def plan_chunks(spec, start, end):
    chunks = []
    for index, (chunk_start, chunk_end) in enumerate(chunk_by_unit(start, end, spec.chunk_unit, spec.chunk_size), 1):
        chunk_id = "%04d_%s_%s" % (index, chunk_start.strftime("%Y%m%d"), chunk_end.strftime("%Y%m%d"))
        chunks.append(Chunk(index, chunk_id, chunk_start, chunk_end))
    return chunks


# ---------------------------------------------------------------------------------------
# resume state
# ---------------------------------------------------------------------------------------
class BackfillStateStore(object):
    """Load/save the resume state on HDFS (HdfsClient) or a local directory."""

    def __init__(self, path, hdfs_client=None):
        self.path = path
        self.hdfs = hdfs_client

    def exists(self):
        return self.hdfs.exists(self.path) if self.hdfs is not None else os.path.isfile(self.path)

    def load(self):
        if not self.exists():
            return None
        if self.hdfs is not None:
            return self.hdfs.read_json(self.path)
        with io.open(self.path, encoding="utf-8") as handle:
            return json.load(handle)

    def save(self, state):
        state["updated_ts"] = utc_now().strftime("%Y-%m-%d %H:%M:%S")
        text = json.dumps(state, indent=2, sort_keys=True)
        if self.hdfs is not None:
            self.hdfs.write_text(self.path, text + "\n", overwrite=True)
            return
        directory = os.path.dirname(self.path)
        if directory and not os.path.isdir(directory):
            os.makedirs(directory)
        tmp = self.path + ".tmp"
        with io.open(tmp, "w", encoding="utf-8") as handle:
            handle.write(text + "\n")
        os.replace(tmp, self.path)

    def archive(self):
        if not self.exists():
            return None
        target = self.path + ".prev"
        if self.hdfs is not None:
            self.hdfs.rm(target, missing_ok=True)
            self.hdfs.mv(self.path, target)
        else:
            os.replace(self.path, target)
        return target


def state_file_name(spec, start, end):
    return "%s__%s__%s.json" % (spec.name, parse_date(start).strftime("%Y%m%d"), parse_date(end).strftime("%Y%m%d"))


def new_state(spec, chunks, engine, start, end):
    return collections.OrderedDict([
        ("version", STATE_VERSION),
        ("job", spec.name),
        ("engine", engine),
        ("start_date", format_date(start)),
        ("end_date", format_date(end)),
        ("chunk_unit", spec.chunk_unit),
        ("chunk_size", spec.chunk_size),
        ("created_ts", utc_now().strftime("%Y-%m-%d %H:%M:%S")),
        ("chunks", [collections.OrderedDict([
            ("chunk_id", c.chunk_id), ("start", format_date(c.start)), ("end", format_date(c.end)),
            ("status", CHUNK_PENDING), ("attempts", 0), ("started_ts", None), ("finished_ts", None),
            ("duration_sec", None), ("run_id", None), ("error", None)]) for c in chunks]),
    ])


def reconcile_state(state, chunks, engine):
    """Validate a loaded state against the current plan; RUNNING chunks of a dead run reset."""
    planned = [c.chunk_id for c in chunks]
    recorded = [c.get("chunk_id") for c in state.get("chunks", [])]
    if planned != recorded:
        raise ConfigError("resume state does not match the chunk plan (chunk_unit/chunk_size changed?): "
                          "%d planned vs %d recorded chunks" % (len(planned), len(recorded)))
    if state.get("engine") and state["engine"] != engine:
        raise ConfigError("resume state was written by engine %s, not %s" % (state["engine"], engine))
    reset = 0
    for chunk in state["chunks"]:
        if chunk.get("status") == CHUNK_RUNNING:
            chunk["status"] = CHUNK_PENDING
            reset += 1
    return reset


# ---------------------------------------------------------------------------------------
# ETA
# ---------------------------------------------------------------------------------------
class EtaEstimator(object):
    def __init__(self, total, parallelism, clock=None):
        self.total = total
        self.parallelism = max(1, parallelism)
        self.durations = []
        self.clock = clock or time.time

    def record(self, seconds):
        if seconds is not None:
            self.durations.append(float(seconds))

    def eta_seconds(self, remaining):
        if not self.durations or remaining <= 0:
            return 0.0 if remaining <= 0 else None
        average = sum(self.durations) / len(self.durations)
        return average * math.ceil(float(remaining) / self.parallelism)

    def describe(self, remaining):
        eta = self.eta_seconds(remaining)
        if eta is None:
            return "ETA unknown until the first chunk finishes"
        finish = (_EPOCH + datetime.timedelta(seconds=self.clock() + eta)).strftime("%Y-%m-%d %H:%MZ")
        return "%d chunk(s) left, ETA %s (around %s)" % (remaining, format_duration(eta), finish)


# ---------------------------------------------------------------------------------------
# runner
# ---------------------------------------------------------------------------------------
class HeavyBackfillRunner(object):
    def __init__(self, args, config, spec, class_loader=None, beeline=None, hdfs_client=None, clock=None):
        self.args = args
        self.config = config
        self.engine = (getattr(args, "engine", None) or spec.engine).lower()
        self.spec = spec.for_engine(self.engine)
        self.start = parse_date(args.start_date)
        self.end = parse_date(args.end_date)
        self.params = dict(getattr(args, "params", None) or {})
        self.dry_run = bool(getattr(args, "dry_run", False))
        self.fail_fast = bool(getattr(args, "fail_fast", True))
        self.class_loader = class_loader
        self.beeline = beeline
        self.hdfs_client = hdfs_client
        self.clock = clock or time.time
        self.chunks = plan_chunks(self.spec, self.start, self.end)
        self.lock = threading.Lock()
        self.state = None
        self.store = None
        self.spark = None
        self.stop_requested = False

    # -- settings -------------------------------------------------------------------------
    def parallelism(self):
        requested = getattr(self.args, "max_parallel", None)
        value = self.spec.max_parallel_chunks if requested is None else min(int(requested), self.spec.max_parallel_chunks)
        return max(1, min(value, MAX_PARALLEL_CHUNKS))

    def queue_config(self):
        if not self.spec.yarn_queue:
            return self.config
        return self.config.with_overrides({"hive.yarn_queue": self.spec.yarn_queue,
                                           "spark.yarn_queue": self.spec.yarn_queue})

    def make_store(self):
        local_dir = getattr(self.args, "state_dir", None)
        name = state_file_name(self.spec, self.start, self.end)
        if local_dir:
            return BackfillStateStore(os.path.join(local_dir, name))
        from store_analytics.common.hdfs_utils import HdfsClient
        client = self.hdfs_client or HdfsClient(self.config)
        return BackfillStateStore("%s/_backfill_state/%s" % (self.spec.checkpoint_dir.rstrip("/"), name), client)

    def chunk_params(self, chunk):
        params = dict(self.spec.params)
        params.update(self.spec.mode_params)
        params.update(dict((k, v) for k, v in self.params.items() if k not in ("restart",)))
        params.update({"start_date": format_date(chunk.start), "end_date": format_date(chunk.end),
                       "checkpoint_dir": self.spec.checkpoint_dir, "chunk_id": chunk.chunk_id,
                       "backfill_job": self.spec.name})
        if getattr(self.args, "resume", False):
            params.setdefault("resume", "true")
        return params

    def chunk_hivevars(self, chunk):
        hivevars = SqlRunner(None, self.config).default_params()
        hivevars.update(self.spec.hivevars)
        hivevars.update(dict((k, v) for k, v in self.params.items() if k not in ("restart", "fail_fast")))
        hivevars.update({"start_dt": format_date(chunk.start), "end_dt": format_date(chunk.end),
                         "run_dt": format_date(chunk.end)})
        return hivevars

    # -- state ----------------------------------------------------------------------------
    def prepare_state(self):
        self.store = self.make_store()
        existing = self.store.load()
        resume = bool(getattr(self.args, "resume", False))
        restart = parse_bool(self.params.get("restart", "false"))
        if existing and resume and not restart:
            reset = reconcile_state(existing, self.chunks, self.engine)
            done = sum(1 for c in existing["chunks"] if c["status"] in DONE_STATES)
            LOGGER.info("Resuming %s from %s: %d/%d chunk(s) done%s", self.spec.name, self.store.path, done,
                        len(self.chunks), ", %d interrupted chunk(s) reset" % reset if reset else "")
            self.state = existing
            return
        if existing and any(c.get("status") in DONE_STATES for c in existing.get("chunks", [])) and not restart:
            raise ConfigError("%s already has finished chunks for this range (%s); pass --resume to continue or "
                              "--param restart=true to start over" % (self.spec.name, self.store.path))
        if existing:
            LOGGER.warning("Previous state of %s kept as %s", self.spec.name, self.store.archive())
        elif resume:
            LOGGER.warning("--resume given but no state at %s; starting from the first chunk", self.store.path)
        self.state = new_state(self.spec, self.chunks, self.engine, self.start, self.end)
        self.save_state()

    def save_state(self):
        if self.dry_run:
            return
        with self.lock:
            self.store.save(self.state)

    def chunk_state(self, chunk):
        return self.state["chunks"][chunk.index - 1]

    def update_chunk(self, chunk, **fields):
        with self.lock:
            self.chunk_state(chunk).update(fields)
        self.save_state()

    # -- execution ------------------------------------------------------------------------
    def open_spark(self):
        extra = dict(self.spec.spark_conf)
        if self.spec.yarn_queue:
            extra["spark.yarn.queue"] = self.spec.yarn_queue
        if self.parallelism() > 1:
            extra["spark.scheduler.mode"] = "FAIR"
        return get_spark_session("heavy_%s" % self.spec.name, self.config, profile=self.spec.spark_profile,
                                 extra_conf=extra)

    def run_spark_chunk(self, chunk):
        group, step = parse_step_ref(self.spec.step)[:2]
        try:
            self.spark.sparkContext.setLocalProperty("spark.scheduler.pool", "backfill_%d" % chunk.index)
        except Exception:  # pylint: disable=broad-except
            LOGGER.debug("no scheduler pool for chunk %s", chunk.chunk_id)
        runner = StepRunner(self.spark, self.config, chunk.end, dry_run=self.dry_run, params={},
                            class_loader=self.class_loader)
        outcome = runner.run_step(group, step, params=self.chunk_params(chunk))
        return outcome.status, outcome.error, outcome.run_id

    def run_hive_chunk(self, chunk):
        sql_file = resolve_sql_path(self.spec.sql, self.config.get("paths.sql_root"))
        beeline = self.beeline
        if beeline is None:
            from store_analytics.common.hive_utils import run_beeline as beeline
        try:
            beeline(sql_file=sql_file, hivevars=self.chunk_hivevars(chunk), config=self.queue_config(),
                    dry_run=self.dry_run)
        except Exception as exc:  # pylint: disable=broad-except
            return STATUS_FAILED, describe_exception(exc), None
        return STATUS_SUCCESS, None, None

    def run_chunk(self, chunk, eta):
        if self.stop_requested:
            return chunk, None
        started = self.clock()
        attempts = int(self.chunk_state(chunk).get("attempts") or 0) + 1
        self.update_chunk(chunk, status=CHUNK_RUNNING, attempts=attempts, error=None,
                          started_ts=utc_now().strftime("%Y-%m-%d %H:%M:%S"))
        LOGGER.info("Chunk %s (%d/%d): %s .. %s, attempt %d", chunk.chunk_id, chunk.index, len(self.chunks),
                    format_date(chunk.start), format_date(chunk.end), attempts)
        if self.engine == "hive":
            status, error, run_id = self.run_hive_chunk(chunk)
        else:
            status, error, run_id = self.run_spark_chunk(chunk)
        duration = round(self.clock() - started, 3)
        final = {STATUS_SUCCESS: CHUNK_SUCCESS, STATUS_PARTIAL: CHUNK_FAILED,
                 STATUS_SKIPPED: CHUNK_SKIPPED}.get(status, CHUNK_FAILED)
        if status == STATUS_PARTIAL:
            error = error or "job reported PARTIAL (some sub-chunks failed)"
        self.update_chunk(chunk, status=final, error=error, run_id=run_id, duration_sec=duration,
                          finished_ts=utc_now().strftime("%Y-%m-%d %H:%M:%S"))
        with self.lock:
            if final in DONE_STATES:
                eta.record(duration)
            remaining = sum(1 for c in self.state["chunks"] if c["status"] not in DONE_STATES)
        level = logging.INFO if final in DONE_STATES else logging.ERROR
        LOGGER.log(level, "Chunk %s %s in %s%s; %s", chunk.chunk_id, final, format_duration(duration),
                   " (%s)" % error if error else "", eta.describe(remaining))
        if final == CHUNK_FAILED and self.fail_fast:
            self.stop_requested = True
        return chunk, final

    def pending_chunks(self):
        return [c for c in self.chunks if self.chunk_state(c)["status"] not in DONE_STATES]

    def log_plan(self, pending):
        log_banner(LOGGER, "HEAVY BACKFILL %s" % self.spec.name, engine=self.engine,
                   target=self.spec.step or self.spec.sql, range="%s..%s" % (format_date(self.start), format_date(self.end)),
                   chunks="%d (%d pending, %s x %d)" % (len(self.chunks), len(pending), self.spec.chunk_unit,
                                                       self.spec.chunk_size),
                   parallelism=self.parallelism(), queue=self.spec.yarn_queue or "-",
                   estimate=self.spec.estimate_text(), dry_run=self.dry_run)
        for dependency in self.spec.depends_on:
            LOGGER.info("%s depends on %s: make sure it covered %s..%s", self.spec.name, dependency,
                        format_date(self.start), format_date(self.end))
        max_hours = self.params.get("max_hours")
        estimate_max = self.spec.estimated_runtime_hours.get("max")
        if max_hours and estimate_max and float(estimate_max) > float(max_hours):
            LOGGER.warning("Documented worst case %s h exceeds the %s h window; expect a --resume run",
                           estimate_max, max_hours)

    def run(self):
        self.prepare_state()
        pending = self.pending_chunks()
        self.log_plan(pending)
        if not pending:
            LOGGER.info("Nothing to do: every chunk of %s is finished", self.spec.name)
            return EXIT_SUCCESS
        if self.dry_run and parse_bool(self.params.get("plan_only", "false")):
            for chunk in pending:
                LOGGER.info("  would run %s %s..%s", chunk.chunk_id, format_date(chunk.start), format_date(chunk.end))
            return EXIT_SUCCESS
        eta = EtaEstimator(len(pending), self.parallelism(), clock=self.clock)
        try:
            if self.engine == "spark":
                self.spark = self.open_spark()
            if self.parallelism() == 1:
                for chunk in pending:
                    if self.stop_requested:
                        break
                    self.run_chunk(chunk, eta)
            else:
                with ThreadPoolExecutor(max_workers=self.parallelism()) as pool:
                    list(pool.map(lambda c: self.run_chunk(c, eta), pending))
        finally:
            if self.spark is not None and self.config.get_bool("spark.stop_session_on_exit", True):
                stop_spark_session(self.spark)
        return self.finish()

    def finish(self):
        counts = collections.Counter(c["status"] for c in self.state["chunks"])
        LOGGER.info("Backfill %s finished: %s (state %s)", self.spec.name, dict(counts),
                    self.store.path if self.store else "-")
        if counts.get(CHUNK_FAILED) or counts.get(CHUNK_PENDING) or counts.get(CHUNK_RUNNING):
            LOGGER.error("Re-run with --resume to continue %s from the first unfinished chunk", self.spec.name)
            return EXIT_FAILURE
        for name in self.spec.downstream:
            LOGGER.info("Downstream workload to run for the same range: %s", name)
        return EXIT_SUCCESS


# ---------------------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------------------
def build_parser():
    parser = build_job_arg_parser("Run a chunked heavy backfill from config/heavy_jobs.yaml")
    parser.add_argument("--job", dest="job", default=None, help="heavy_jobs.yaml workload name")
    parser.add_argument("--resume", dest="resume", action="store_true", default=False,
                        help="continue from the state file of a previous run")
    parser.add_argument("--engine", dest="engine", choices=VALID_ENGINES, default=None,
                        help="override the workload engine (hive uses hive_alternative)")
    parser.add_argument("--max-parallel", dest="max_parallel", type=int, default=None,
                        help="run at most N chunks at once (cannot exceed max_parallel_chunks)")
    parser.add_argument("--state-dir", dest="state_dir", default=None,
                        help="keep the resume state in this local directory instead of HDFS")
    parser.add_argument("--list", dest="list_jobs", action="store_true", default=False,
                        help="list the configured heavy workloads and exit")
    return parser


def list_jobs(specs, out=None):
    out = out or sys.stdout
    for name, spec in specs.items():
        out.write("%-30s %-6s %-40s %s x %d, parallel %d, %s\n" % (
            name, spec.engine, spec.step or spec.sql, spec.chunk_unit, spec.chunk_size,
            spec.max_parallel_chunks, spec.estimate_text()))


def main(argv=None, class_loader=None, beeline=None, hdfs_client=None):
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        validate_date_window(args)
        args.params = params_from_args(args)
    except (ValueError, argparse.ArgumentTypeError) as exc:
        parser.error(str(exc))
    try:
        config = load_config(args.env, args.config_dir)
        specs = load_heavy_jobs(config)
    except ConfigError as exc:
        sys.stderr.write("run_heavy_backfill: configuration error: %s\n" % exc)
        return EXIT_CONFIG_ERROR
    configure_logging(config, level=args.log_level)
    if args.list_jobs:
        list_jobs(specs)
        return EXIT_SUCCESS
    if not args.job:
        parser.error("--job is required (see --list)")
    if args.job not in specs:
        LOGGER.error("unknown heavy job %r (configured: %s)", args.job, ", ".join(specs))
        return EXIT_CONFIG_ERROR
    if args.start_date is None or args.end_date is None:
        parser.error("--start-date and --end-date are required for a backfill")
    try:
        runner = HeavyBackfillRunner(args, config, specs[args.job], class_loader=class_loader, beeline=beeline,
                                     hdfs_client=hdfs_client)
        if not runner.chunks:
            LOGGER.error("the range %s..%s yields no chunks", args.start_date, args.end_date)
            return EXIT_CONFIG_ERROR
        return runner.run()
    except ConfigError as exc:
        LOGGER.error("%s", exc)
        return EXIT_CONFIG_ERROR
    except Exception as exc:  # pylint: disable=broad-except
        LOGGER.exception("heavy backfill %s aborted: %s", args.job, describe_exception(exc))
        return EXIT_FAILURE


if __name__ == "__main__":
    sys.exit(main())
