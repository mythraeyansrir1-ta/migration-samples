"""Rule-driven data quality checks evaluated with Spark.

Rules live in config/dq_rules.yaml under ``dq_rules.rules``; ``dq_rules.pipelines`` lists the
rule ids each pipeline runs and ``dq_rules.defaults`` supplies default keys (severity).
monitoring/dq_runner.py (``DataQualityJob``) loads them with :func:`load_rules`, evaluates
them with :class:`DqEngine` and stores :func:`results_to_rows` in
``synth_audit.dq_check_results``.  Jobs can also check a frame before writing it by passing
``frames={table: df}``.

Rule types (``params`` in brackets)
-----------------------------------
NOT_NULL         column(s) must not be NULL [treat_blank_as_null]
UNIQUE           column(s) form a unique key [ignore_nulls (true)]
RANGE            min <= column <= max, NULLs ignored [min, max, inclusive (true)]
ACCEPTED_VALUES  column in a code list, NULLs ignored [values, case_insensitive, allow_null (true)]
ROW_COUNT_MIN    at least ``min_rows`` rows [min_rows]
FRESHNESS        newest timestamp is at most ``max_age_hours`` old [ts_column, max_age_hours,
                 relative_to: "partition" measures against the end of the checked partition]
REFERENTIAL      every non-NULL value exists in ``ref_table.ref_column``
                 [ref_table, ref_column, ref_filter, ref_partition_column, broadcast_ref]
REGEX            string value matches ``pattern`` (whole value unless ``full_match: false``)
CUSTOM_SQL       a SELECT returning one number must be <= ``max_value`` (and >= ``min_value``);
                 ``{table}``, ``{partition_filter}`` and ``{partition_value}`` are substituted
LEGACY_EXPRESSION is parsed here but evaluated by monitoring.dq_rules_catalog only.

Row-level rules accept ``max_failure_pct`` (default 0): the rule passes while the share of
failing rows stays at or below it.  ``sample_columns`` adds key columns to the sampled
failures.

Results
-------
``observed_value`` / ``threshold_value`` are the failing-row percentage / ``max_failure_pct``
for row-level rules, the row count / ``min_rows`` for ROW_COUNT_MIN, the age in hours /
``max_age_hours`` for FRESHNESS and the query result / ``max_value`` for CUSTOM_SQL.
Status is PASS, WARN (a failed INFO/WARN rule), FAIL (a failed CRITICAL rule) or ERROR (the
rule could not be evaluated).  A CRITICAL rule in FAIL or ERROR is *blocking*.
"""
import datetime
import json
import logging
import re
import time
import uuid
from collections import Counter, OrderedDict, namedtuple
from functools import reduce

from store_analytics.common.constants import DQ_ERROR, DQ_FAIL, DQ_PASS, DQ_WARN, SEVERITIES, TS_FMT
from store_analytics.common.exceptions import ConfigError, DataQualityError
from store_analytics.common.partition_utils import coerce_date, format_partition_value, partition_filter_expr

LOG = logging.getLogger(__name__)

ENGINE_RULE_TYPES = (
    "NOT_NULL", "UNIQUE", "RANGE", "ACCEPTED_VALUES", "ROW_COUNT_MIN",
    "FRESHNESS", "REFERENTIAL", "REGEX", "CUSTOM_SQL",
)
LEGACY_RULE_TYPES = ("LEGACY_EXPRESSION",)
KNOWN_RULE_TYPES = ENGINE_RULE_TYPES + LEGACY_RULE_TYPES
COLUMN_RULE_TYPES = ("NOT_NULL", "UNIQUE", "RANGE", "ACCEPTED_VALUES", "REFERENTIAL", "REGEX")
DEFAULT_SEVERITY = "WARN"
BLOCKING_SEVERITY = "CRITICAL"

REQUIRED_PARAMS = {
    "ACCEPTED_VALUES": ("values",),
    "ROW_COUNT_MIN": ("min_rows",),
    "FRESHNESS": ("max_age_hours",),
    "REFERENTIAL": ("ref_table", "ref_column"),
    "REGEX": ("pattern",),
    "CUSTOM_SQL": ("sql", "max_value"),
    "LEGACY_EXPRESSION": ("expression",),
}

#: column order of synth_audit.dq_check_results (partition column check_dt last)
AUDIT_COLUMNS = (
    "check_id", "run_id", "rule_id", "rule_type", "table_name", "column_name", "severity", "status",
    "observed_value", "threshold_value", "failed_row_count", "total_row_count", "sample_failures",
    "details", "checked_ts", "load_ts",
)
AUDIT_PARTITION_COLUMN = "check_dt"
AUDIT_TABLE = "synth_audit.dq_check_results"

DqResult = namedtuple(
    "DqResult",
    "rule_id rule_type table_name column_name severity status observed_value threshold_value "
    "failed_row_count total_row_count sample_failures details",
)

_RULE_KEYS = frozenset(["rule_id", "table", "rule_type", "column", "columns", "severity", "partition_column",
                        "params", "description", "enabled", "owner", "ticket"])
_RULE_ID_RE = re.compile(r"^[A-Za-z0-9_.\-]+$")
_FORBIDDEN_SQL_RE = re.compile(
    r"\b(insert|update|delete|merge|drop|alter|create|truncate|msck|load|grant|revoke|set)\b", re.IGNORECASE)
_EVALUATORS = {
    "NOT_NULL": "_check_not_null",
    "UNIQUE": "_check_unique",
    "RANGE": "_check_range",
    "ACCEPTED_VALUES": "_check_accepted_values",
    "ROW_COUNT_MIN": "_check_row_count_min",
    "FRESHNESS": "_check_freshness",
    "REFERENTIAL": "_check_referential",
    "REGEX": "_check_regex",
}


def _utcnow():
    return datetime.datetime.now(datetime.timezone.utc).replace(tzinfo=None)


def _describe_error(error):
    if not isinstance(error, BaseException):
        return str(error)
    text = str(error).strip().splitlines()[0] if str(error).strip() else ""
    return "%s: %s" % (type(error).__name__, text) if text else type(error).__name__


def _abbreviate(text, width=500):
    flat = " ".join(str(text).split())
    return flat if len(flat) <= width else flat[:width - 3] + "..."


def _validate_custom_sql(sql, rule_id):
    text = (sql or "").strip().rstrip(";").strip()
    if not re.match(r"^(select|with)\b", text, re.IGNORECASE):
        raise ConfigError("CUSTOM_SQL rule %s must be a SELECT" % rule_id, key="dq_rules.rules.%s" % rule_id)
    if ";" in text or _FORBIDDEN_SQL_RE.search(text):
        raise ConfigError("CUSTOM_SQL rule %s may only contain a single read-only query" % rule_id,
                          key="dq_rules.rules.%s" % rule_id)
    return text


class DqRule(object):
    """One configured data quality rule (see the module docstring for the rule types)."""

    def __init__(self, rule_id, rule_type, table, column=None, columns=None, severity=DEFAULT_SEVERITY,
                 partition_column=None, params=None, description=None, enabled=True):
        self.rule_id = rule_id
        self.rule_type = str(rule_type or "").strip().upper()
        self.table = table
        self.column = column
        self.columns = list(columns) if columns else ([column] if column else [])
        self.severity = str(severity or DEFAULT_SEVERITY).strip().upper()
        self.partition_column = partition_column
        self.params = dict(params or {})
        self.description = description
        self.enabled = bool(enabled)
        self.validate()

    @classmethod
    def from_dict(cls, d, defaults=None):
        """Build a rule from its YAML mapping; ``defaults`` fill keys the rule leaves out."""
        if not isinstance(d, dict):
            raise ConfigError("DQ rule must be a mapping, got %s" % type(d).__name__, key="dq_rules.rules")
        merged = dict(defaults or {})
        merged.update(d)
        params = dict((defaults or {}).get("params") or {})
        params.update(d.get("params") or {})
        unknown = sorted(set(merged) - _RULE_KEYS)
        if unknown:
            LOG.warning("DQ rule %s: ignoring unknown key(s) %s", merged.get("rule_id"), ", ".join(unknown))
        return cls(
            rule_id=merged.get("rule_id"),
            rule_type=merged.get("rule_type"),
            table=merged.get("table"),
            column=merged.get("column"),
            columns=merged.get("columns"),
            severity=merged.get("severity", DEFAULT_SEVERITY),
            partition_column=merged.get("partition_column"),
            params=params,
            description=merged.get("description"),
            enabled=merged.get("enabled", True),
        )

    def _fail(self, message):
        raise ConfigError("DQ rule %s: %s" % (self.rule_id, message), key="dq_rules.rules.%s" % self.rule_id)

    def validate(self):
        """Raise :class:`ConfigError` for incomplete or inconsistent rule definitions."""
        if not self.rule_id or not _RULE_ID_RE.match(str(self.rule_id)):
            raise ConfigError("DQ rule id missing or invalid: %r" % (self.rule_id,), key="dq_rules.rules")
        if self.rule_type not in KNOWN_RULE_TYPES:
            self._fail("unknown rule_type %r" % self.rule_type)
        if not self.table:
            self._fail("table is required")
        if self.severity not in SEVERITIES:
            self._fail("severity must be one of %s" % ", ".join(SEVERITIES))
        if self.rule_type in COLUMN_RULE_TYPES and not self.columns:
            self._fail("%s needs column or columns" % self.rule_type)
        missing = [p for p in REQUIRED_PARAMS.get(self.rule_type, ()) if self.params.get(p) in (None, "", [])]
        if missing:
            self._fail("missing params: %s" % ", ".join(missing))
        if self.rule_type == "RANGE" and self.params.get("min") is None and self.params.get("max") is None:
            self._fail("RANGE needs min and/or max")
        if self.rule_type == "FRESHNESS" and not (self.params.get("ts_column") or self.column):
            self._fail("FRESHNESS needs params.ts_column or column")
        if self.rule_type == "REGEX":
            try:
                re.compile(self.params["pattern"])
            except re.error as exc:
                self._fail("invalid pattern: %s" % exc)
        if self.rule_type == "ACCEPTED_VALUES" and not isinstance(self.params["values"], (list, tuple)):
            self._fail("values must be a list")
        if self.rule_type == "CUSTOM_SQL":
            _validate_custom_sql(self.params["sql"], self.rule_id)
        pct = self.params.get("max_failure_pct")
        if pct is not None and not 0 <= float(pct) <= 100:
            self._fail("max_failure_pct must be between 0 and 100")
        return True

    @property
    def target_columns(self):
        return list(self.columns)

    @property
    def column_label(self):
        """Column(s) as stored in ``column_name`` (comma separated for composite keys)."""
        return ",".join(self.columns) if self.columns else None

    def to_dict(self):
        payload = OrderedDict([("rule_id", self.rule_id), ("rule_type", self.rule_type), ("table", self.table)])
        if len(self.columns) > 1:
            payload["columns"] = list(self.columns)
        elif self.columns:
            payload["column"] = self.columns[0]
        payload["severity"] = self.severity
        if self.partition_column:
            payload["partition_column"] = self.partition_column
        if self.params:
            payload["params"] = dict(self.params)
        if self.description:
            payload["description"] = self.description
        if not self.enabled:
            payload["enabled"] = False
        return payload

    def __repr__(self):
        return "DqRule(%s, %s, %s, %s, %s)" % (self.rule_id, self.rule_type, self.table, self.column_label,
                                               self.severity)


class DqEngine(object):
    """Evaluates :class:`DqRule` objects against Hive tables or supplied DataFrames.

    :param table_loader: optional ``callable(table_name, partition_filter)`` returning a
        DataFrame - ``SparkJob.read_table`` fits - so jobs keep their I/O stubbable.  The
        default reads ``spark.table(name)`` and applies the filter.
    :param reference_ts: naive UTC "now" for FRESHNESS rules (defaults to the wall clock).
    """

    def __init__(self, spark, config=None, sample_size=20, table_loader=None, reference_ts=None):
        self.spark = spark
        self.config = config
        self.sample_size = max(0, int(sample_size or 0))
        self.table_loader = table_loader
        self.reference_ts = reference_ts
        self._frames = {}

    # -- data access ---------------------------------------------------------------------
    def _load_table(self, table, partition_column=None, partition_value=None):
        partition_filter = None
        if partition_column and partition_value is not None:
            partition_filter = partition_filter_expr(partition_column, partition_value)
        if self.table_loader is not None:
            return self.table_loader(table, partition_filter)
        df = self.spark.table(table)
        return df.filter(partition_filter) if partition_filter else df

    @staticmethod
    def _apply_partition(df, partition_column, partition_value):
        if partition_column and partition_value is not None and partition_column in df.columns:
            return df.filter(partition_filter_expr(partition_column, partition_value))
        return df

    def _frame_or_table(self, table, partition_column=None, partition_value=None):
        frame = self._frames.get(str(table).lower())
        if frame is not None:
            return self._apply_partition(frame, partition_column, partition_value)
        return self._load_table(table, partition_column, partition_value)

    # -- result helpers ------------------------------------------------------------------
    def _result(self, rule, passed, observed, threshold, failed, total, samples=None, details=None):
        if passed:
            status = DQ_PASS
        else:
            status = DQ_FAIL if rule.severity == BLOCKING_SEVERITY else DQ_WARN
        clean = OrderedDict()
        for key, value in (details or {}).items():
            if value is not None:
                clean[str(key)] = value if isinstance(value, str) else str(value)
        return DqResult(rule.rule_id, rule.rule_type, rule.table, rule.column_label, rule.severity, status,
                        None if observed is None else float(observed),
                        None if threshold is None else float(threshold),
                        failed, total, list(samples or []), clean)

    def _error(self, rule, error):
        details = OrderedDict([("error", _describe_error(error)[:1000])])
        return DqResult(rule.rule_id, rule.rule_type, rule.table, rule.column_label, rule.severity, DQ_ERROR,
                        None, None, None, None, [], details)

    @staticmethod
    def _require_columns(rule, df, columns=None):
        needed = list(columns if columns is not None else rule.columns)
        missing = [c for c in needed if c not in df.columns]
        if missing:
            raise ConfigError("column(s) %s not found in %s" % (", ".join(missing), rule.table),
                              key="dq_rules.rules.%s" % rule.rule_id)

    def _sample_columns(self, rule, df):
        wanted = list(rule.params.get("sample_columns") or []) + list(rule.columns)
        return [c for c in OrderedDict.fromkeys(wanted) if c in df.columns]

    def _samples(self, df, failed_cond, columns):
        if not self.sample_size:
            return []
        cols = columns or df.columns[:10]
        rows = df.filter(failed_cond).select(*cols).limit(self.sample_size).collect()
        return [json.dumps(row.asDict(), default=str, sort_keys=True) for row in rows]

    def _evaluate_row_rule(self, rule, df, failed_cond, extra_aggs=None, details=None):
        from pyspark.sql import functions as F

        aggs = [F.count(F.lit(1)).alias("_total"), F.sum(F.when(failed_cond, 1).otherwise(0)).alias("_failed")]
        aggs.extend(extra_aggs or [])
        row = df.agg(*aggs).collect()[0]
        total = int(row["_total"] or 0)
        failed = int(row["_failed"] or 0)
        details = OrderedDict(details or {})
        for name, value in row.asDict().items():
            if not name.startswith("_"):
                details[name] = value
        if not total:
            details["empty_input"] = "true"
        observed = round(100.0 * failed / total, 6) if total else 0.0
        threshold = float(rule.params.get("max_failure_pct", 0.0))
        samples = self._samples(df, failed_cond, self._sample_columns(rule, df)) if failed else []
        return self._result(rule, observed <= threshold, observed, threshold, failed, total, samples, details)

    def _reference_time(self, rule, partition_value):
        if rule.params.get("relative_to") == "partition" and partition_value is not None:
            day_after = coerce_date(partition_value) + datetime.timedelta(days=1)
            return datetime.datetime.combine(day_after, datetime.time())
        return self.reference_ts or _utcnow()

    # -- evaluators ----------------------------------------------------------------------
    def _check_not_null(self, rule, df, partition_value):
        from pyspark.sql import functions as F

        blank_is_null = bool(rule.params.get("treat_blank_as_null", False))
        types = dict(df.dtypes)
        conditions = []
        for column in rule.columns:
            cond = F.col(column).isNull()
            if blank_is_null and types.get(column) == "string":
                cond = cond | (F.trim(F.col(column)) == "")
            conditions.append(cond)
        failed = reduce(lambda left, right: left | right, conditions)
        return self._evaluate_row_rule(rule, df, failed)

    def _check_unique(self, rule, df, partition_value):
        from pyspark.sql import functions as F

        keys = list(rule.columns)
        source = df
        if rule.params.get("ignore_nulls", True):
            source = source.filter(reduce(lambda a, b: a & b, [F.col(k).isNotNull() for k in keys]))
        counts = source.groupBy(*keys).agg(F.count(F.lit(1)).alias("_cnt"))
        stats = counts.agg(
            F.sum("_cnt").alias("_rows"),
            F.sum(F.when(F.col("_cnt") > 1, F.col("_cnt") - 1).otherwise(0)).alias("_dup_rows"),
            F.sum(F.when(F.col("_cnt") > 1, 1).otherwise(0)).alias("_dup_keys"),
        ).collect()[0]
        total = int(stats["_rows"] or 0)
        dup_rows = int(stats["_dup_rows"] or 0)
        dup_keys = int(stats["_dup_keys"] or 0)
        samples = []
        if dup_keys and self.sample_size:
            top = counts.filter(F.col("_cnt") > 1).orderBy(F.col("_cnt").desc()).limit(self.sample_size).collect()
            for row in top:
                sample = OrderedDict((k, row[k]) for k in keys)
                sample["duplicate_count"] = row["_cnt"]
                samples.append(json.dumps(sample, default=str))
        observed = round(100.0 * dup_rows / total, 6) if total else 0.0
        threshold = float(rule.params.get("max_failure_pct", 0.0))
        details = OrderedDict([("duplicate_keys", dup_keys)])
        if not total:
            details["empty_input"] = "true"
        return self._result(rule, observed <= threshold, observed, threshold, dup_rows, total, samples, details)

    def _check_range(self, rule, df, partition_value):
        from pyspark.sql import functions as F

        column = F.col(rule.columns[0])
        low, high = rule.params.get("min"), rule.params.get("max")
        inclusive = rule.params.get("inclusive", True)
        outside = []
        if low is not None:
            outside.append(column < F.lit(low) if inclusive else column <= F.lit(low))
        if high is not None:
            outside.append(column > F.lit(high) if inclusive else column >= F.lit(high))
        failed = column.isNotNull() & reduce(lambda a, b: a | b, outside)
        extra = [F.min(column).cast("string").alias("observed_min"),
                 F.max(column).cast("string").alias("observed_max")]
        details = OrderedDict([("min", low), ("max", high)])
        return self._evaluate_row_rule(rule, df, failed, extra, details)

    def _check_accepted_values(self, rule, df, partition_value):
        from pyspark.sql import functions as F

        raw = F.col(rule.columns[0])
        values = list(rule.params["values"])
        compared = raw
        if rule.params.get("case_insensitive"):
            compared = F.upper(raw.cast("string"))
            values = [str(v).upper() for v in values]
        failed = raw.isNotNull() & ~compared.isin(values)
        if not rule.params.get("allow_null", True):
            failed = failed | raw.isNull()
        return self._evaluate_row_rule(rule, df, failed, details={"accepted_values": len(values)})

    def _check_row_count_min(self, rule, df, partition_value):
        min_rows = int(rule.params["min_rows"])
        total = df.count()
        details = OrderedDict([("partition_value", partition_value)])
        return self._result(rule, total >= min_rows, float(total), float(min_rows), 0, total, [], details)

    def _check_freshness(self, rule, df, partition_value):
        from pyspark.sql import functions as F

        ts_column = rule.params.get("ts_column") or rule.column
        self._require_columns(rule, df, [ts_column])
        max_age = float(rule.params["max_age_hours"])
        row = df.agg(F.max(F.col(ts_column).cast("timestamp")).alias("_latest"),
                     F.count(F.lit(1)).alias("_total")).collect()[0]
        latest, total = row["_latest"], int(row["_total"] or 0)
        reference = self._reference_time(rule, partition_value)
        details = OrderedDict([("ts_column", ts_column), ("reference_ts", reference.strftime(TS_FMT))])
        if latest is None:
            details["reason"] = "no rows with a timestamp"
            return self._result(rule, False, None, max_age, 0, total, [], details)
        if latest.tzinfo is not None:
            latest = latest.astimezone(datetime.timezone.utc).replace(tzinfo=None)
        age_hours = (reference - latest).total_seconds() / 3600.0
        details["latest_ts"] = latest.strftime(TS_FMT)
        return self._result(rule, age_hours <= max_age, round(age_hours, 4), max_age, 0, total, [], details)

    def _check_referential(self, rule, df, partition_value):
        from pyspark.sql import functions as F

        ref_table, ref_column = rule.params["ref_table"], rule.params["ref_column"]
        ref_partition = rule.params.get("ref_partition_column")
        ref_df = self._frame_or_table(ref_table, ref_partition, partition_value if ref_partition else None)
        if ref_column not in ref_df.columns:
            raise ConfigError("column %s not found in reference table %s" % (ref_column, ref_table),
                              key="dq_rules.rules.%s" % rule.rule_id)
        if rule.params.get("ref_filter"):
            ref_df = ref_df.filter(rule.params["ref_filter"])
        keys = ref_df.select(F.col(ref_column).alias("_ref_key")).where(F.col("_ref_key").isNotNull()).distinct()
        if rule.params.get("broadcast_ref"):
            keys = F.broadcast(keys)
        column = rule.columns[0]
        joined = df.join(keys, F.col(column) == F.col("_ref_key"), "left")
        failed = F.col(column).isNotNull() & F.col("_ref_key").isNull()
        details = OrderedDict([("ref_table", ref_table), ("ref_column", ref_column)])
        return self._evaluate_row_rule(rule, joined, failed, details=details)

    def _check_regex(self, rule, df, partition_value):
        from pyspark.sql import functions as F

        pattern = rule.params["pattern"]
        if rule.params.get("full_match", True) and not (pattern.startswith("^") and pattern.endswith("$")):
            pattern = "^(?:%s)$" % pattern
        value = F.col(rule.columns[0]).cast("string")
        failed = value.isNotNull() & ~value.rlike(pattern)
        return self._evaluate_row_rule(rule, df, failed, details={"pattern": pattern})

    def _check_custom_sql(self, rule, df, partition_value):
        sql = _validate_custom_sql(rule.params["sql"], rule.rule_id)
        frame = df if df is not None else self._frames.get(str(rule.table).lower())
        view = None
        try:
            if frame is not None:
                frame = self._apply_partition(frame, rule.partition_column, partition_value)
                view = "dq_%s_%s" % (re.sub(r"\W+", "_", str(rule.rule_id)).lower(), uuid.uuid4().hex[:8])
                frame.createOrReplaceTempView(view)
                target, partition_filter = view, "1 = 1"
            else:
                target = rule.table
                partition_filter = "1 = 1"
                if rule.partition_column and partition_value is not None:
                    partition_filter = partition_filter_expr(rule.partition_column, partition_value)
            rendered = (sql.replace("{table}", target)
                           .replace("{partition_filter}", partition_filter)
                           .replace("{partition_value}",
                                    format_partition_value(partition_value) if partition_value is not None else ""))
            rows = self.spark.sql(rendered).collect()
        finally:
            if view:
                self.spark.catalog.dropTempView(view)
        observed = float(rows[0][0]) if rows and rows[0][0] is not None else 0.0
        max_value = float(rule.params["max_value"])
        min_value = rule.params.get("min_value")
        passed = observed <= max_value and (min_value is None or observed >= float(min_value))
        details = OrderedDict([("sql", _abbreviate(rendered)), ("min_value", min_value)])
        return self._result(rule, passed, observed, max_value, None, None, [], details)

    # -- public API ----------------------------------------------------------------------
    def run_rule(self, rule, df=None, partition_value=None):
        """Evaluate one rule; never raises (evaluation problems give an ERROR result).

        Without ``df`` the rule's table is loaded, filtered on ``partition_column`` =
        ``partition_value``.  A supplied ``df`` is filtered the same way when it still has
        the partition column.
        """
        started = time.time()
        try:
            if rule.rule_type not in ENGINE_RULE_TYPES:
                result = self._error(rule, "rule type %s is evaluated by monitoring.dq_rules_catalog"
                                     % rule.rule_type)
            elif rule.rule_type == "CUSTOM_SQL":
                result = self._check_custom_sql(rule, df, partition_value)
            else:
                if df is None:
                    df = self._frame_or_table(rule.table, rule.partition_column, partition_value)
                else:
                    df = self._apply_partition(df, rule.partition_column, partition_value)
                self._require_columns(rule, df)
                result = getattr(self, _EVALUATORS[rule.rule_type])(rule, df, partition_value)
        except Exception as exc:
            LOG.exception("DQ rule %s on %s could not be evaluated", rule.rule_id, rule.table)
            result = self._error(rule, exc)
        log = LOG.info if result.status in (DQ_PASS, DQ_WARN) else LOG.warning
        log("DQ %-28s %-15s %-40s %-5s observed=%s threshold=%s failed=%s/%s (%.1fs)",
            rule.rule_id, rule.rule_type, rule.table, result.status, result.observed_value,
            result.threshold_value, result.failed_row_count, result.total_row_count, time.time() - started)
        return result

    def run_rules(self, rules, partition_value=None, frames=None):
        """Evaluate ``rules`` (disabled ones skipped) and return their results in order.

        ``frames`` maps table names to DataFrames used instead of reading the tables - also
        for REFERENTIAL reference tables and CUSTOM_SQL ``{table}``.  Tables read by several
        rules are persisted for the duration of the run.
        """
        active = [r for r in rules if r.enabled]
        self._frames = dict((str(name).lower(), df) for name, df in (frames or {}).items())
        row_rules = [r for r in active if r.rule_type in ENGINE_RULE_TYPES and r.rule_type != "CUSTOM_SQL"]
        usage = Counter((str(r.table).lower(), r.partition_column) for r in row_rules)
        loaded, persisted, results = {}, [], []
        try:
            for rule in active:
                df = None
                if rule in row_rules and str(rule.table).lower() not in self._frames:
                    key = (str(rule.table).lower(), rule.partition_column)
                    if key not in loaded:
                        try:
                            df = self._load_table(rule.table, rule.partition_column, partition_value)
                        except Exception as exc:
                            LOG.exception("Could not load %s for DQ rule %s", rule.table, rule.rule_id)
                            results.append(self._error(rule, exc))
                            continue
                        if usage[key] > 1:
                            df = df.persist()
                            persisted.append(df)
                        loaded[key] = df
                    df = loaded[key]
                results.append(self.run_rule(rule, df=df, partition_value=partition_value))
        finally:
            for df in persisted:
                try:
                    df.unpersist()
                except Exception:  # the session may already be stopping
                    LOG.debug("unpersist failed", exc_info=True)
            self._frames = {}
        summary = summarize(results)
        LOG.info("DQ run: %d rule(s), %d passed, %d warned, %d failed, %d error(s), %d blocking",
                 summary["total"], summary["passed"], summary["warned"], summary["failed"], summary["errors"],
                 summary["blocking"])
        return results


def _dq_rules_section(config):
    if config is None:
        raise ConfigError("no configuration given for DQ rules", key="dq_rules")
    if isinstance(config, dict) and "rules" in config and "dq_rules" not in config:
        return config
    section = config.get("dq_rules")
    if not section:
        raise ConfigError("dq_rules section missing from configuration", key="dq_rules")
    return section


def load_rules(config, table_name=None, pipeline=None, include_legacy=False):
    """Rules from ``dq_rules`` filtered by table and/or pipeline.

    Pipeline selections keep the order of the pipeline's rule list.  Disabled rules are
    returned (the engine skips them); LEGACY_EXPRESSION rules only with ``include_legacy``.
    """
    section = _dq_rules_section(config)
    defaults = section.get("defaults") or {}
    rules, seen = [], set()
    for raw in section.get("rules") or []:
        rule = DqRule.from_dict(raw, defaults=defaults)
        if rule.rule_id in seen:
            raise ConfigError("duplicate DQ rule id %s" % rule.rule_id, key="dq_rules.rules")
        seen.add(rule.rule_id)
        if rule.rule_type in LEGACY_RULE_TYPES and not include_legacy:
            continue
        if table_name and str(rule.table).lower() != str(table_name).lower():
            continue
        rules.append(rule)
    if pipeline:
        pipelines = section.get("pipelines") or {}
        if pipeline not in pipelines:
            LOG.warning("No DQ rules configured for pipeline %s", pipeline)
            return []
        wanted = list(pipelines.get(pipeline) or [])
        unknown = [rule_id for rule_id in wanted if rule_id not in seen]
        if unknown:
            LOG.warning("Pipeline %s lists unknown DQ rule id(s): %s", pipeline, ", ".join(unknown))
        by_id = dict((rule.rule_id, rule) for rule in rules)
        rules = [by_id[rule_id] for rule_id in OrderedDict.fromkeys(wanted) if rule_id in by_id]
    return rules


def _is_blocking(result):
    return result.severity == BLOCKING_SEVERITY and result.status in (DQ_FAIL, DQ_ERROR)


def summarize(results):
    """Counts by status, blocking/failed/warned rule ids and an overall status."""
    counts = Counter(r.status for r in results)
    blocking = sorted(r.rule_id for r in results if _is_blocking(r))
    summary = OrderedDict()
    summary["total"] = len(results)
    summary["passed"] = counts.get(DQ_PASS, 0)
    summary["warned"] = counts.get(DQ_WARN, 0)
    summary["failed"] = counts.get(DQ_FAIL, 0)
    summary["errors"] = counts.get(DQ_ERROR, 0)
    summary["blocking"] = len(blocking)
    summary["blocking_rules"] = blocking
    summary["failed_rules"] = sorted(r.rule_id for r in results if r.status in (DQ_FAIL, DQ_ERROR))
    summary["warned_rules"] = sorted(r.rule_id for r in results if r.status == DQ_WARN)
    summary["tables"] = sorted(set(r.table_name for r in results if r.table_name))
    if blocking:
        summary["status"] = DQ_FAIL
    elif summary["warned"] or summary["errors"]:
        summary["status"] = DQ_WARN
    else:
        summary["status"] = DQ_PASS
    return summary


def has_blocking_failures(results):
    """True when a CRITICAL rule failed or could not be evaluated."""
    return any(_is_blocking(r) for r in results)


def raise_for_blocking(results, context=None):
    """Raise :class:`DataQualityError` when :func:`has_blocking_failures` is true."""
    blocking = [r for r in results if _is_blocking(r)]
    if not blocking:
        return
    first = blocking[0]
    message = "%d blocking data quality failure(s)%s: %s" % (
        len(blocking), " in %s" % context if context else "", ", ".join(r.rule_id for r in blocking))
    details = {
        "rules": [r.rule_id for r in blocking],
        "tables": sorted(set(r.table_name for r in blocking)),
    }
    raise DataQualityError(message, rule_id=first.rule_id, details=details)


def _float_or_none(value):
    return None if value is None else float(value)


def _int_or_none(value):
    return None if value is None else int(value)


def results_to_rows(results, run_id, check_dt):
    """Rows for ``synth_audit.dq_check_results`` (table column order, ``check_dt`` last).

    ``check_id`` is a UUID derived from run, rule and position, so re-writing the same run
    produces the same ids.
    """
    checked_ts = _utcnow()
    check_dt_value = format_partition_value(check_dt)
    rows = []
    for position, result in enumerate(results):
        seed = "synthmart-dq/%s/%s/%s/%d" % (run_id, result.rule_id, result.column_name or "", position)
        row = OrderedDict()
        row["check_id"] = uuid.uuid5(uuid.NAMESPACE_URL, seed).hex
        row["run_id"] = run_id
        row["rule_id"] = result.rule_id
        row["rule_type"] = result.rule_type
        row["table_name"] = result.table_name
        row["column_name"] = result.column_name
        row["severity"] = result.severity
        row["status"] = result.status
        row["observed_value"] = _float_or_none(result.observed_value)
        row["threshold_value"] = _float_or_none(result.threshold_value)
        row["failed_row_count"] = _int_or_none(result.failed_row_count)
        row["total_row_count"] = _int_or_none(result.total_row_count)
        row["sample_failures"] = [str(s) for s in (result.sample_failures or [])]
        row["details"] = dict((str(k), str(v)) for k, v in (result.details or {}).items())
        row["checked_ts"] = checked_ts
        row["load_ts"] = checked_ts
        row[AUDIT_PARTITION_COLUMN] = check_dt_value
        rows.append(row)
    return rows


def results_to_dataframe(spark, results, run_id, check_dt):
    """:func:`results_to_rows` as a DataFrame typed like ``synth_audit.dq_check_results``."""
    from store_analytics.common.schema_registry import get_table_schema

    schema = get_table_schema(AUDIT_TABLE, include_partitions=True)
    rows = results_to_rows(results, run_id, check_dt)
    return spark.createDataFrame([tuple(row[f.name] for f in schema.fields) for row in rows], schema)
