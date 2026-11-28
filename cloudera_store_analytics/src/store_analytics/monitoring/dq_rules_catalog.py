"""
Catalog over config/dq_rules.yaml and evaluator for LEGACY_EXPRESSION rules.

``DqRulesCatalog`` indexes every configured rule by id, table and pipeline, checks rules
against the table and schema registries (``validate()``) and hands the engine-supported
rules to ``common.dq_framework.DqEngine``.

LEGACY_EXPRESSION rules are the two aggregate checks carried over from the 2019
``dq_checks.sh`` scripts (RDE-205).  They are Python boolean expressions over table
aggregates, e.g.::

    abs(sum_net_amt - sum_cost_amt - sum_margin_amt) <= 0.01 * max(row_count, 1)

Names available to an expression:

    row_count                       rows in the checked partition
    sum_<col> avg_<col> min_<col>   numeric aggregates of a column
    max_<col>
    nulls_<col>                     NULL count of a column
    distinct_<col>                  approximate distinct count of a column
    partition_value, run_date       the checked partition / run date as 'YYYY-MM-DD'

plus the helpers ``abs, min, max, round, float, int, len``.  Only the aggregates an
expression references are computed (one Spark job per rule).
TODO(MK): port both rules to CUSTOM_SQL and drop this path (RDE-1388).
"""
import logging
import re
from collections import OrderedDict, defaultdict

from store_analytics.common.constants import DQ_ERROR, DQ_FAIL, DQ_PASS, DQ_WARN
from store_analytics.common.dq_framework import (
    BLOCKING_SEVERITY,
    ENGINE_RULE_TYPES,
    LEGACY_RULE_TYPES,
    DqResult,
    load_rules,
)
from store_analytics.common.exceptions import ConfigError
from store_analytics.common.partition_utils import partition_filter_expr

LOG = logging.getLogger(__name__)

AGGREGATE_PREFIXES = ("sum", "avg", "min", "max", "nulls", "distinct")
_NAME_RE = re.compile(r"\b(row_count|(%s)_([A-Za-z_][A-Za-z0-9_]*))\b" % "|".join(AGGREGATE_PREFIXES))
_SAFE_HELPERS = {"abs": abs, "min": min, "max": max, "round": round, "float": float, "int": int, "len": len}

#: rule types whose ``columns`` must exist in the table schema
_COLUMN_CHECKED_TYPES = ("NOT_NULL", "UNIQUE", "RANGE", "ACCEPTED_VALUES", "REFERENTIAL", "REGEX")


class CatalogIssue(object):
    """One problem found by :meth:`DqRulesCatalog.validate`."""

    __slots__ = ("rule_id", "level", "message")

    def __init__(self, rule_id, level, message):
        self.rule_id = rule_id
        self.level = level
        self.message = message

    def as_dict(self):
        return OrderedDict([("rule_id", self.rule_id), ("level", self.level), ("message", self.message)])

    def __repr__(self):
        return "CatalogIssue(%s, %s, %s)" % (self.rule_id, self.level, self.message)


class DqRulesCatalog(object):
    """Indexed view of the ``dq_rules`` configuration section."""

    def __init__(self, config):
        self.config = config
        section = config.get("dq_rules") if config is not None else None
        if not section:
            raise ConfigError("dq_rules section missing; is config/dq_rules.yaml deployed?", key="dq_rules")
        self.section = section
        self.rules = load_rules(config, include_legacy=True)
        self.pipelines = OrderedDict((name, list(ids or [])) for name, ids in
                                     (section.get("pipelines") or {}).items())
        self._by_id = OrderedDict((rule.rule_id, rule) for rule in self.rules)
        self._by_table = defaultdict(list)
        for rule in self.rules:
            self._by_table[str(rule.table).lower()].append(rule)
        LOG.debug("DQ catalog: %d rule(s) over %d table(s), %d pipeline(s)", len(self.rules),
                  len(self._by_table), len(self.pipelines))

    # -- lookups -------------------------------------------------------------------------
    def __len__(self):
        return len(self.rules)

    def __contains__(self, rule_id):
        return rule_id in self._by_id

    def get(self, rule_id):
        try:
            return self._by_id[rule_id]
        except KeyError:
            raise ConfigError("unknown DQ rule id %s" % rule_id, key="dq_rules.rules")

    def tables(self):
        return sorted(set(str(rule.table) for rule in self.rules))

    def rules_for_table(self, table_name, include_disabled=False):
        rules = self._by_table.get(str(table_name).lower(), [])
        return [r for r in rules if include_disabled or r.enabled]

    def rules_for_pipeline(self, pipeline, include_disabled=False):
        if pipeline not in self.pipelines:
            raise ConfigError("no DQ pipeline %r (known: %s)" % (pipeline, ", ".join(self.pipelines)),
                              key="dq_rules.pipelines")
        selected = []
        for rule_id in OrderedDict.fromkeys(self.pipelines[pipeline]):
            rule = self._by_id.get(rule_id)
            if rule is None:
                LOG.warning("Pipeline %s lists unknown rule %s", pipeline, rule_id)
                continue
            if include_disabled or rule.enabled:
                selected.append(rule)
        return selected

    def select(self, pipeline=None, tables=None, rule_ids=None, severities=None):
        """Rules matching all given filters (enabled only), catalog order."""
        if pipeline:
            candidates = self.rules_for_pipeline(pipeline)
        else:
            candidates = [r for r in self.rules if r.enabled]
        if tables:
            wanted = set(str(t).lower() for t in tables)
            candidates = [r for r in candidates if str(r.table).lower() in wanted]
        if rule_ids:
            wanted_ids = set(rule_ids)
            unknown = sorted(wanted_ids - set(self._by_id))
            if unknown:
                raise ConfigError("unknown DQ rule id(s): %s" % ", ".join(unknown), key="dq_rules.rules")
            candidates = [r for r in candidates if r.rule_id in wanted_ids]
        if severities:
            levels = set(str(s).upper() for s in severities)
            candidates = [r for r in candidates if r.severity in levels]
        return candidates

    @staticmethod
    def split_by_engine(rules):
        """``(engine_rules, legacy_rules)``."""
        engine = [r for r in rules if r.rule_type in ENGINE_RULE_TYPES]
        legacy = [r for r in rules if r.rule_type in LEGACY_RULE_TYPES]
        return engine, legacy

    def pipelines_of(self, rule_id):
        return [name for name, ids in self.pipelines.items() if rule_id in ids]

    # -- validation ----------------------------------------------------------------------
    def validate(self, check_schemas=True):
        """Return :class:`CatalogIssue` objects for inconsistent rules (empty list = clean).

        Errors: table unknown to table_registry, column missing from schema_registry,
        partition column not a partition of the table, REFERENTIAL target unknown.
        Warnings: rule in no pipeline, pipeline entry that matches no rule.
        """
        from store_analytics.common import schema_registry, table_registry

        issues = []
        for rule in self.rules:
            table = str(rule.table)
            if not table_registry.is_known_table(table):
                issues.append(CatalogIssue(rule.rule_id, "ERROR", "table %s is not registered" % table))
                continue
            partitions = [c.lower() for c in table_registry.partition_columns(table)]
            if rule.partition_column and rule.partition_column.lower() not in partitions:
                issues.append(CatalogIssue(rule.rule_id, "ERROR", "%s is not a partition column of %s (%s)"
                                           % (rule.partition_column, table, ", ".join(partitions) or "none")))
            if partitions and not rule.partition_column and rule.rule_type != "CUSTOM_SQL":
                issues.append(CatalogIssue(rule.rule_id, "WARN", "rule on partitioned table %s scans every "
                                           "partition (no partition_column)" % table))
            if check_schemas and table_registry.is_known_table(table) and not table_registry.is_view(table):
                columns = set(c.lower() for c in schema_registry.column_names(table, include_partitions=True))
                referenced = list(rule.columns) if rule.rule_type in _COLUMN_CHECKED_TYPES else []
                if rule.rule_type == "FRESHNESS":
                    referenced.append(rule.params.get("ts_column") or rule.column)
                if rule.rule_type in LEGACY_RULE_TYPES:
                    referenced.extend(name for _, name in referenced_aggregates(rule.params["expression"]) if name)
                for column in referenced:
                    if column and column.lower() not in columns:
                        issues.append(CatalogIssue(rule.rule_id, "ERROR", "column %s not in %s" % (column, table)))
            if rule.rule_type == "REFERENTIAL":
                ref_table = rule.params.get("ref_table")
                if not table_registry.is_known_table(ref_table):
                    issues.append(CatalogIssue(rule.rule_id, "ERROR", "ref_table %s is not registered" % ref_table))
                elif check_schemas and not table_registry.is_view(ref_table):
                    ref_cols = set(c.lower() for c in schema_registry.column_names(ref_table))
                    if str(rule.params.get("ref_column")).lower() not in ref_cols:
                        issues.append(CatalogIssue(rule.rule_id, "ERROR", "ref_column %s not in %s"
                                                   % (rule.params.get("ref_column"), ref_table)))
            if not self.pipelines_of(rule.rule_id):
                issues.append(CatalogIssue(rule.rule_id, "WARN", "rule is not part of any pipeline"))
        for pipeline, ids in self.pipelines.items():
            for rule_id in ids:
                if rule_id not in self._by_id:
                    issues.append(CatalogIssue(rule_id, "ERROR", "pipeline %s lists an unknown rule" % pipeline))
        return issues

    def describe(self):
        """One dict per rule for docs/data_dictionary generation and the audit report."""
        rows = []
        for rule in self.rules:
            rows.append(OrderedDict([
                ("rule_id", rule.rule_id), ("table", rule.table), ("rule_type", rule.rule_type),
                ("columns", rule.column_label or ""), ("severity", rule.severity),
                ("partition_column", rule.partition_column or ""), ("enabled", rule.enabled),
                ("pipelines", ",".join(self.pipelines_of(rule.rule_id))),
                ("description", rule.description or ""),
            ]))
        return rows


# ---------------------------------------------------------------------------------------
# LEGACY_EXPRESSION evaluation
# ---------------------------------------------------------------------------------------
def referenced_aggregates(expression):
    """``[(prefix, column)]`` referenced by ``expression``; ``("row_count", None)`` for row_count."""
    found = OrderedDict()
    for match in _NAME_RE.finditer(expression or ""):
        if match.group(1) == "row_count":
            found[("row_count", None)] = True
        else:
            found[(match.group(2), match.group(3))] = True
    return list(found)


def _aggregate_columns(df, references):
    from pyspark.sql import functions as F

    exprs = [F.count(F.lit(1)).alias("row_count")]
    for prefix, column in references:
        if prefix == "row_count":
            continue
        if column not in df.columns:
            raise ConfigError("expression references %s_%s but the frame has no column %s"
                              % (prefix, column, column))
        col = F.col(column)
        alias = "%s_%s" % (prefix, column)
        if prefix == "sum":
            exprs.append(F.sum(col).cast("double").alias(alias))
        elif prefix == "avg":
            exprs.append(F.avg(col).cast("double").alias(alias))
        elif prefix == "min":
            exprs.append(F.min(col).alias(alias))
        elif prefix == "max":
            exprs.append(F.max(col).alias(alias))
        elif prefix == "nulls":
            exprs.append(F.sum(F.when(col.isNull(), 1).otherwise(0)).alias(alias))
        elif prefix == "distinct":
            exprs.append(F.approx_count_distinct(col).alias(alias))
    return exprs


def build_expression_context(df, expression, partition_value=None, run_date=None):
    """Aggregate values an expression needs, as a dict of plain Python numbers."""
    references = referenced_aggregates(expression)
    row = df.agg(*_aggregate_columns(df, references)).collect()[0]
    context = {}
    for name, value in row.asDict().items():
        if value is None and name.startswith(("sum_", "nulls_")):
            value = 0
        if hasattr(value, "is_finite"):  # Decimal min/max
            value = float(value)
        context[name] = value
    context["partition_value"] = partition_value
    context["run_date"] = run_date
    return context


def evaluate_expression(expression, context):
    """Evaluate a LEGACY_EXPRESSION against ``context``; returns a bool.

    Kept compatible with the shell-script era expressions, which were passed to
    ``python -c`` the same way.
    """
    scope = dict(_SAFE_HELPERS)
    scope["__builtins__"] = {}
    outcome = eval(expression, scope, dict(context))
    return bool(outcome)


class LegacyExpressionEvaluator(object):
    """Runs LEGACY_EXPRESSION rules and returns ``DqResult`` objects like ``DqEngine``."""

    def __init__(self, spark, table_loader=None, run_date=None):
        self.spark = spark
        self.table_loader = table_loader
        self.run_date = run_date

    def _load(self, rule, partition_value):
        partition_filter = None
        if rule.partition_column and partition_value is not None:
            partition_filter = partition_filter_expr(rule.partition_column, partition_value)
        if self.table_loader is not None:
            return self.table_loader(rule.table, partition_filter)
        df = self.spark.table(rule.table)
        return df.filter(partition_filter) if partition_filter else df

    def run_rule(self, rule, partition_value=None, df=None):
        expression = rule.params["expression"]
        try:
            frame = df if df is not None else self._load(rule, partition_value)
            context = build_expression_context(frame, expression, partition_value, self.run_date)
            passed = evaluate_expression(expression, context)
        except Exception as exc:  # pylint: disable=broad-except
            LOG.exception("LEGACY_EXPRESSION %s on %s could not be evaluated", rule.rule_id, rule.table)
            return DqResult(rule.rule_id, rule.rule_type, rule.table, rule.column_label, rule.severity, DQ_ERROR,
                            None, None, None, None, [],
                            OrderedDict([("error", ("%s: %s" % (type(exc).__name__, exc))[:1000]),
                                         ("expression", expression)]))
        if passed:
            status = DQ_PASS
        else:
            status = DQ_FAIL if rule.severity == BLOCKING_SEVERITY else DQ_WARN
        details = OrderedDict([("expression", expression)])
        for key in sorted(context):
            if key not in ("partition_value", "run_date") and context[key] is not None:
                details[key] = str(context[key])
        total = int(context.get("row_count") or 0)
        LOG.info("DQ %-28s LEGACY_EXPRESSION %-40s %s (%s)", rule.rule_id, rule.table, status, expression)
        return DqResult(rule.rule_id, rule.rule_type, rule.table, rule.column_label, rule.severity, status,
                        1.0 if passed else 0.0, 1.0, None, total, [], details)

    def run_rules(self, rules, partition_value=None):
        return [self.run_rule(rule, partition_value) for rule in rules
                if rule.enabled and rule.rule_type in LEGACY_RULE_TYPES]
