"""
Slowly changing dimension (type 2) helpers shared by dim_product_scd2 and dim_customer_scd2.

Version layout (every SCD2 table in synth_core)::

    <entity>_sk          BIGINT     surrogate key of the version
    <natural key cols>              e.g. sku_id, customer_ref
    <attributes>                    tracked (new version on change) or type-1 (overwritten)
    scd_hash             STRING     sha256 over the tracked attributes
    effective_start_ts   TIMESTAMP  first instant the version is valid
    effective_end_ts     TIMESTAMP  last instant (next start - 1 second; 9999-12-31 23:59:59 open)
    is_current           BOOLEAN    exactly one per key (unless hard-deleted)
    [is_deleted]         BOOLEAN    soft-delete flag (dim_customer)
    load_ts              TIMESTAMP

:func:`apply_scd2` merges a batch of incoming records into the full dimension and
returns the complete new dimension (history included), ready for an overwrite:

* several records per key in one batch are allowed - they become a chain of versions
  ordered by the effective timestamp (CRM sends a full day of CDC at once);
* records equal to the version before them (same hash, same delete flag) are dropped;
* records older than the open version are "late" and ignored by default: re-ordering
  history would change the surrogate keys facts already point to (RDE-1488);
* deletes either add a flagged version (``delete_flag_col`` present in the dimension,
  soft delete) or just close the open version (hard delete).

The merge never collects rows to the driver; only the result counters are computed with
one small aggregate when ``compute_counts`` is on.
"""
import collections
import datetime
import logging

from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.sql.types import MapType

from store_analytics.common.constants import HIGH_TS
from store_analytics.common.dataframe_utils import add_record_hash
from store_analytics.common.exceptions import DataQualityError, SchemaMismatchError
from store_analytics.engineering.core.surrogate_keys import assign_surrogate_keys, max_surrogate_key

LOG = logging.getLogger(__name__)

SCD_HASH_COL = "scd_hash"
EFFECTIVE_START_COL = "effective_start_ts"
EFFECTIVE_END_COL = "effective_end_ts"
IS_CURRENT_COL = "is_current"
LOAD_TS_COL = "load_ts"
LATE_POLICIES = ("ignore", "error")

_EFF = "_sa_eff_ts"
_NEW_HASH = "_sa_new_hash"
_DEL = "_sa_del"
_CUR_SK = "_sa_cur_sk"
_CUR_HASH = "_sa_cur_hash"
_CUR_START = "_sa_cur_start"
_CUR_DEL = "_sa_cur_del"
_NEXT = "_sa_next_ts"
_FIRST = "_sa_first_ts"
_RN = "_sa_rn"
_HASH_TMP = "_sa_h_"

_Scd2ResultBase = collections.namedtuple("Scd2Result", "dimension_df inserted updated unchanged deleted")


class Scd2Result(_Scd2ResultBase):
    """Outcome of :func:`apply_scd2`.

    ``inserted`` = keys that got their first version, ``updated`` = existing keys that got
    at least one new version, ``unchanged`` = open keys the batch did not change,
    ``deleted`` = keys whose newest state is deleted.  ``details`` holds the secondary
    counters (late records, duplicates, orphan deletes, new versions).
    """

    def __new__(cls, dimension_df, inserted, updated, unchanged, deleted, details=None):
        self = super(Scd2Result, cls).__new__(cls, dimension_df, inserted, updated, unchanged, deleted)
        self.__dict__["_details"] = dict(details or {})
        return self

    @property
    def details(self):
        return self.__dict__.get("_details", {})

    def metrics(self, prefix=""):
        values = collections.OrderedDict([
            (prefix + "inserted", self.inserted),
            (prefix + "updated", self.updated),
            (prefix + "unchanged", self.unchanged),
            (prefix + "deleted", self.deleted),
        ])
        for key, value in sorted(self.details.items()):
            values[prefix + key] = value
        return values


def _as_list(cols):
    if cols is None:
        return []
    if isinstance(cols, str):
        return [cols]
    return list(cols)


def _require(df, columns, what):
    missing = [c for c in columns if c not in df.columns]
    if missing:
        raise SchemaMismatchError("%s is missing column(s): %s" % (what, ", ".join(missing)))


def high_ts():
    """``9999-12-31 23:59:59`` as a TIMESTAMP column (open-ended versions)."""
    return F.lit(HIGH_TS).cast("timestamp")


def minus_one_second(column):
    """``column - INTERVAL 1 SECOND`` (end of the version before a new one starts)."""
    return F.expr("`%s` - INTERVAL 1 SECOND" % column.replace("`", "``"))


def timestamp_literal(value):
    """TIMESTAMP literal from a ``datetime``, ``date`` (midnight) or ``'YYYY-MM-DD[ HH:MM:SS]'``."""
    if isinstance(value, datetime.datetime):
        text = value.strftime("%Y-%m-%d %H:%M:%S")
    elif isinstance(value, datetime.date):
        text = value.strftime("%Y-%m-%d 00:00:00")
    else:
        text = str(value).strip()
    return F.lit(text).cast("timestamp")


# ---------------------------------------------------------------------------------------
# hashing
# ---------------------------------------------------------------------------------------
def sorted_map(column):
    """Map with its keys sorted, so ``{"b":1,"a":2}`` and ``{"a":2,"b":1}`` hash alike.

    Spark 2.4 has no ``map_entries``-based sort helper, hence the keys/transform detour.
    """
    name = "`%s`" % column.replace("`", "``")
    return F.expr("CASE WHEN {c} IS NULL THEN NULL ELSE map_from_arrays(array_sort(map_keys({c})), "
                  "transform(array_sort(map_keys({c})), k -> {c}[k])) END".format(c=name))


def compute_scd_hash(df, cols, out_col=SCD_HASH_COL):
    """sha256 change hash over ``cols`` into ``out_col`` (see dataframe_utils.add_record_hash).

    Map columns are key-sorted first: the catalog feed re-orders ``attributes_json`` keys at
    random, which used to open a new dim_product version for ~30k SKUs a night (RDE-1377).
    """
    columns = _as_list(cols)
    if not columns:
        raise ValueError("compute_scd_hash needs at least one column")
    _require(df, columns, "hash input")
    types = dict((f.name, f.dataType) for f in df.schema.fields)
    temp_names = []
    hash_cols = []
    work = df
    for name in columns:
        if isinstance(types[name], MapType):
            temp = _HASH_TMP + name
            work = work.withColumn(temp, sorted_map(name))
            temp_names.append(temp)
            hash_cols.append(temp)
        else:
            hash_cols.append(name)
    hashed = add_record_hash(work, hash_cols, out_col=out_col)
    return hashed.drop(*temp_names) if temp_names else hashed


# ---------------------------------------------------------------------------------------
# merge
# ---------------------------------------------------------------------------------------
def _effective_expr(incoming_df, effective_ts):
    if isinstance(effective_ts, str) and effective_ts in incoming_df.columns:
        return F.col(effective_ts).cast("timestamp")
    if hasattr(effective_ts, "_jc"):  # a Column
        return effective_ts.cast("timestamp")
    return timestamp_literal(effective_ts)


def _key_join(left_keys, right_prefix=""):
    return [F.col(k) == F.col(right_prefix + k) for k in left_keys]


def apply_scd2(current_df, incoming_df, key_cols, tracked_cols, effective_ts, sk_col, delete_flag_col=None,
               hash_col=SCD_HASH_COL, load_ts=None, late_policy="ignore", compute_counts=True):
    """Merge ``incoming_df`` into the SCD2 dimension ``current_df``; returns :class:`Scd2Result`.

    :param current_df: the full dimension (all versions), schema = target table.
    :param incoming_df: new records; must carry the key and tracked columns, plus any other
        dimension attribute (missing ones become NULL in the new versions).
    :param key_cols: natural key column(s).
    :param tracked_cols: attributes whose change opens a new version.
    :param effective_ts: name of an incoming timestamp column (``"cdc_ts"``), a Column, or
        a literal ``datetime``/``date``/string applied to the whole batch.
    :param sk_col: surrogate key column; new versions are numbered after the current max.
    :param delete_flag_col: boolean column of ``incoming_df`` marking deletes.  When the
        dimension has a column of the same name the delete becomes a flagged version
        (soft delete); otherwise the open version is closed (hard delete).
    :param late_policy: ``"ignore"`` (default) drops records not newer than the open
        version, ``"error"`` raises :class:`DataQualityError`.
    """
    keys = _as_list(key_cols)
    tracked = _as_list(tracked_cols)
    if not keys or not tracked:
        raise ValueError("apply_scd2 needs key_cols and tracked_cols")
    if late_policy not in LATE_POLICIES:
        raise ValueError("late_policy must be one of %s" % (LATE_POLICIES,))
    _require(current_df, keys + [sk_col, EFFECTIVE_START_COL, EFFECTIVE_END_COL, IS_CURRENT_COL],
             "current dimension")
    _require(incoming_df, keys + tracked + ([delete_flag_col] if delete_flag_col else []), "incoming records")

    dim_fields = list(current_df.schema.fields)
    dim_columns = [f.name for f in dim_fields]
    soft_delete = bool(delete_flag_col) and delete_flag_col in dim_columns
    load_value = timestamp_literal(load_ts) if load_ts is not None else F.current_timestamp()
    if hash_col not in dim_columns:
        current_df = compute_scd_hash(current_df, tracked, out_col=hash_col)

    # -- 1. incoming: effective ts, hash, delete flag, de-duplication ----------------------
    inc = incoming_df.withColumn(_EFF, _effective_expr(incoming_df, effective_ts))
    inc = compute_scd_hash(inc, tracked, out_col=_NEW_HASH)
    inc = inc.withColumn(_DEL, F.coalesce(F.col(delete_flag_col).cast("boolean"), F.lit(False))
                         if delete_flag_col else F.lit(False))
    null_eff = inc.where(F.col(_EFF).isNull())
    inc = inc.where(F.col(_EFF).isNotNull())
    same_instant = Window.partitionBy(*(keys + [_EFF])).orderBy(F.col(_DEL).desc(), F.col(_NEW_HASH).desc())
    inc = inc.withColumn(_RN, F.row_number().over(same_instant))
    duplicates = inc.where(F.col(_RN) > 1)
    inc = inc.where(F.col(_RN) == 1).drop(_RN)

    # -- 2. attach the open version of every key -------------------------------------------
    open_versions = current_df.where(F.coalesce(F.col(IS_CURRENT_COL), F.lit(False)))
    open_cols = [F.col(k).alias("_sa_k_" + k) for k in keys] + [
        F.col(sk_col).alias(_CUR_SK), F.col(hash_col).alias(_CUR_HASH),
        F.col(EFFECTIVE_START_COL).alias(_CUR_START),
        (F.coalesce(F.col(delete_flag_col), F.lit(False)) if soft_delete else F.lit(False)).alias(_CUR_DEL)]
    open_slim = open_versions.select(*open_cols)
    condition = None
    for clause in _key_join(keys, "_sa_k_"):
        condition = clause if condition is None else condition & clause
    inc = inc.join(open_slim, condition, "left").drop(*["_sa_k_" + k for k in keys])

    late = inc.where(F.col(_CUR_SK).isNotNull() & (F.col(_EFF) <= F.col(_CUR_START)))
    if late_policy == "error":
        late_count = late.count()
        if late_count:
            raise DataQualityError("%d incoming record(s) are not newer than the open version" % late_count,
                                   rule_id="SCD2_LATE_RECORDS", details={"late_records": late_count})
    inc = inc.where(F.col(_CUR_SK).isNull() | (F.col(_EFF) > F.col(_CUR_START)))

    # -- 3. drop records equal to their predecessor ----------------------------------------
    chain = Window.partitionBy(*keys).orderBy(F.col(_EFF))
    prev_hash = F.coalesce(F.lag(F.col(_NEW_HASH)).over(chain), F.col(_CUR_HASH))
    prev_del = F.coalesce(F.lag(F.col(_DEL)).over(chain), F.col(_CUR_DEL))
    has_prev = F.lag(F.col(_EFF)).over(chain).isNotNull() | F.col(_CUR_SK).isNotNull()
    inc = (inc.withColumn("_sa_prev_hash", prev_hash).withColumn("_sa_prev_del", prev_del)
           .withColumn("_sa_has_prev", has_prev))
    changed = ((~F.col("_sa_has_prev")) |
               (F.col(_NEW_HASH) != F.coalesce(F.col("_sa_prev_hash"), F.lit(""))) |
               (F.col(_DEL) != F.coalesce(F.col("_sa_prev_del"), F.lit(False))))
    # a delete for a key we never had is noise from the CRM purge jobs
    orphan_delete = F.col(_DEL) & (~F.col("_sa_has_prev"))
    kept = inc.where(changed & ~orphan_delete)
    orphan_deletes = inc.where(orphan_delete)
    equal_records = inc.where(~changed)
    kept = kept.drop("_sa_prev_hash", "_sa_prev_del", "_sa_has_prev")

    # -- 4. version chain: next start closes the previous version --------------------------
    kept = kept.withColumn(_NEXT, F.lead(F.col(_EFF)).over(chain))
    kept = kept.withColumn(_FIRST, F.min(F.col(_EFF)).over(Window.partitionBy(*keys)))
    new_versions = kept if soft_delete else kept.where(~F.col(_DEL))

    start_after = max_surrogate_key(current_df, sk_col)
    numbered = assign_surrogate_keys(new_versions, keys, "_sa_new_sk", start_after=start_after,
                                     order_cols=keys + [_EFF])
    incoming_cols = set(incoming_df.columns)
    version_exprs = []
    for field in dim_fields:
        name = field.name
        if name == sk_col:
            value = F.col("_sa_new_sk")
        elif name == hash_col:
            value = F.col(_NEW_HASH)
        elif name == EFFECTIVE_START_COL:
            value = F.col(_EFF)
        elif name == EFFECTIVE_END_COL:
            value = F.when(F.col(_NEXT).isNull(), high_ts()).otherwise(minus_one_second(_NEXT))
        elif name == IS_CURRENT_COL:
            value = F.col(_NEXT).isNull()
        elif soft_delete and name == delete_flag_col:
            value = F.col(_DEL)
        elif name == LOAD_TS_COL:
            value = load_value
        elif name in incoming_cols:
            value = F.col(name)
        else:
            value = F.lit(None)
        version_exprs.append(value.cast(field.dataType).alias(name))
    version_rows = numbered.select(*version_exprs)

    # -- 5. close the open versions of touched keys ----------------------------------------
    touched = kept.groupBy(*keys).agg(F.min(F.col(_EFF)).alias(_FIRST))
    touched_renamed = touched.select(*([F.col(k).alias("_sa_t_" + k) for k in keys] + [F.col(_FIRST)]))
    t_condition = None
    for clause in _key_join(keys, "_sa_t_"):
        t_condition = clause if t_condition is None else t_condition & clause
    flagged = current_df.join(touched_renamed, t_condition, "left")
    is_open = F.coalesce(F.col(IS_CURRENT_COL), F.lit(False))
    to_close = is_open & F.col(_FIRST).isNotNull()
    closed_exprs = []
    for field in dim_fields:
        name = field.name
        if name == EFFECTIVE_END_COL:
            value = F.when(to_close, minus_one_second(_FIRST)).otherwise(F.col(name))
        elif name == IS_CURRENT_COL:
            value = F.when(to_close, F.lit(False)).otherwise(F.col(name))
        elif name == LOAD_TS_COL:
            value = F.when(to_close, load_value).otherwise(F.col(name))
        else:
            value = F.col(name)
        closed_exprs.append(value.cast(field.dataType).alias(name))
    history = flagged.select(*closed_exprs)
    dimension_df = history.unionByName(version_rows)

    details = {}
    inserted = updated = unchanged = deleted = None
    if compute_counts:
        inserted, updated, unchanged, deleted, details = _count_changes(
            open_versions, kept, keys, late, duplicates, orphan_deletes, equal_records, null_eff, numbered)
        LOG.info("SCD2 merge on %s: inserted=%s updated=%s unchanged=%s deleted=%s %s", ",".join(keys), inserted,
                 updated, unchanged, deleted, details)
    return Scd2Result(dimension_df, inserted, updated, unchanged, deleted, details)


def _count_changes(open_versions, kept, keys, late, duplicates, orphan_deletes, equal_records, null_eff, numbered):
    """Counters of :class:`Scd2Result`; one aggregate over the per-key change summary."""
    last = Window.partitionBy(*keys).orderBy(F.col(_EFF).desc())
    per_key = (kept.withColumn(_RN, F.row_number().over(last))
               .where(F.col(_RN) == 1)
               .select(*(keys + [F.col(_CUR_SK).isNotNull().alias("had_open"), F.col(_DEL).alias("ends_deleted")])))
    summary = per_key.agg(
        F.sum(F.when(~F.col("had_open") & ~F.col("ends_deleted"), 1).otherwise(0)).alias("inserted"),
        F.sum(F.when(F.col("had_open") & ~F.col("ends_deleted"), 1).otherwise(0)).alias("updated"),
        F.sum(F.when(F.col("ends_deleted"), 1).otherwise(0)).alias("deleted"),
        F.sum(F.when(F.col("had_open"), 1).otherwise(0)).alias("touched_open"),
    ).collect()[0]
    open_count = open_versions.count()
    touched_open = int(summary["touched_open"] or 0)
    details = {
        "late_records": late.count(),
        "duplicate_records": duplicates.count(),
        "orphan_deletes": orphan_deletes.count(),
        "unchanged_records": equal_records.count(),
        "null_effective_ts": null_eff.count(),
        "new_versions": numbered.count(),
    }
    return (int(summary["inserted"] or 0), int(summary["updated"] or 0), max(open_count - touched_open, 0),
            int(summary["deleted"] or 0), details)


# ---------------------------------------------------------------------------------------
# helpers around SCD2 tables
# ---------------------------------------------------------------------------------------
def current_versions(dim_df, include_deleted=True, delete_flag_col="is_deleted"):
    """Open versions; ``include_deleted=False`` also drops soft-deleted members."""
    current = dim_df.where(F.coalesce(F.col(IS_CURRENT_COL), F.lit(False)))
    if not include_deleted and delete_flag_col in dim_df.columns:
        current = current.where(~F.coalesce(F.col(delete_flag_col), F.lit(False)))
    return current


def versions_as_of(dim_df, as_of):
    """The version of every key valid at ``as_of`` (datetime, date or timestamp string)."""
    instant = timestamp_literal(as_of)
    return dim_df.where((F.col(EFFECTIVE_START_COL) <= instant) & (F.col(EFFECTIVE_END_COL) >= instant))


def propagate_type1_columns(dim_df, key_cols, type1_cols):
    """Overwrite type-1 attributes on every version with the value of the open version.

    Example: a corrected UPC must show on the history of the SKU as well, otherwise last
    year's sales do not join to the POS scan data.  Keys without an open version (hard
    deleted) keep their history unchanged.
    """
    keys = _as_list(key_cols)
    cols = [c for c in _as_list(type1_cols) if c in dim_df.columns]
    if not cols:
        return dim_df
    open_values = (current_versions(dim_df)
                   .select(*([F.col(k).alias("_sa_p_" + k) for k in keys] +
                             [F.col(c).alias("_sa_p1_" + c) for c in cols])))
    condition = None
    for clause in _key_join(keys, "_sa_p_"):
        condition = clause if condition is None else condition & clause
    joined = dim_df.join(open_values, condition, "left")
    has_open = F.col("_sa_p_" + keys[0]).isNotNull()
    exprs = []
    for field in dim_df.schema.fields:
        if field.name in cols:
            exprs.append(F.when(has_open, F.col("_sa_p1_" + field.name)).otherwise(F.col(field.name))
                         .cast(field.dataType).alias(field.name))
        else:
            exprs.append(F.col(field.name))
    return joined.select(*exprs)


def overwrite_type1_columns(dim_df, incoming_df, key_cols, type1_cols, keep_existing_when_null=True):
    """Write the incoming values of type-1 attributes onto every version of the incoming keys.

    :func:`apply_scd2` does not open a version for a change that only touches type-1
    columns, so the corrected value has to be pushed onto the existing rows here.  With
    ``keep_existing_when_null`` a NULL in the delivery (malformed value nulled by the
    validation) does not wipe a good stored value.
    """
    keys = _as_list(key_cols)
    cols = [c for c in _as_list(type1_cols) if c in dim_df.columns and c in incoming_df.columns]
    if not cols:
        return dim_df
    latest = incoming_df.select(*(keys + cols)).dropDuplicates(keys)
    renamed = latest.select(*([F.col(k).alias("_sa_o_" + k) for k in keys] +
                              [F.col(c).alias("_sa_o1_" + c) for c in cols]))
    condition = None
    for clause in _key_join(keys, "_sa_o_"):
        condition = clause if condition is None else condition & clause
    joined = dim_df.join(renamed, condition, "left")
    matched = F.col("_sa_o_" + keys[0]).isNotNull()
    exprs = []
    for field in dim_df.schema.fields:
        name = field.name
        if name in cols:
            new_value = F.col("_sa_o1_" + name)
            if keep_existing_when_null:
                new_value = F.coalesce(new_value, F.col(name))
            exprs.append(F.when(matched, new_value).otherwise(F.col(name)).cast(field.dataType).alias(name))
        else:
            exprs.append(F.col(name))
    return joined.select(*exprs)


def scd2_integrity_report(dim_df, key_cols, sk_col=None):
    """Counts of SCD2 problems: several open versions, overlaps, inverted ranges.

    ``{"keys", "multiple_current", "overlapping_versions", "inverted_ranges", "no_current"}``.
    ``no_current`` is informational (hard-deleted keys), the others are defects.
    """
    keys = _as_list(key_cols)
    _require(dim_df, keys + [EFFECTIVE_START_COL, EFFECTIVE_END_COL, IS_CURRENT_COL], "SCD2 dimension")
    scope = dim_df.where(F.col(sk_col) > 0) if sk_col else dim_df
    ordered = Window.partitionBy(*keys).orderBy(F.col(EFFECTIVE_START_COL))
    flagged = scope.withColumn("_sa_prev_end", F.lag(F.col(EFFECTIVE_END_COL)).over(ordered))
    per_key = flagged.groupBy(*keys).agg(
        F.sum(F.when(F.col(IS_CURRENT_COL), 1).otherwise(0)).alias("open_versions"),
        F.sum(F.when(F.col("_sa_prev_end") >= F.col(EFFECTIVE_START_COL), 1).otherwise(0)).alias("overlaps"),
        F.sum(F.when(F.col(EFFECTIVE_END_COL) < F.col(EFFECTIVE_START_COL), 1).otherwise(0)).alias("inverted"),
    )
    row = per_key.agg(
        F.count(F.lit(1)).alias("keys"),
        F.sum(F.when(F.col("open_versions") > 1, 1).otherwise(0)).alias("multiple_current"),
        F.sum(F.when(F.col("open_versions") == 0, 1).otherwise(0)).alias("no_current"),
        F.sum(F.col("overlaps")).alias("overlapping_versions"),
        F.sum(F.col("inverted")).alias("inverted_ranges"),
    ).collect()[0]
    return dict((name, int(row[name] or 0)) for name in
                ("keys", "multiple_current", "no_current", "overlapping_versions", "inverted_ranges"))


def assert_scd2_integrity(dim_df, key_cols, sk_col=None, table_name=None):
    """Raise :class:`DataQualityError` when :func:`scd2_integrity_report` finds defects."""
    report = scd2_integrity_report(dim_df, key_cols, sk_col=sk_col)
    defects = dict((k, report[k]) for k in ("multiple_current", "overlapping_versions", "inverted_ranges")
                   if report[k])
    if defects:
        raise DataQualityError("SCD2 integrity check failed for %s: %s" % (table_name or ",".join(_as_list(key_cols)),
                                                                          defects),
                               rule_id="SCD2_INTEGRITY", details=report)
    return report


def materialize_for_overwrite(df, eager=True):
    """Cut the lineage of a frame that will overwrite one of its own source tables.

    ``insertInto(overwrite=True)`` refuses a query that reads the target ("Cannot overwrite
    a path that is also being read from"), and the dimensions are rebuilt from themselves.
    ``localCheckpoint`` keeps the blocks on the executors - no HDFS checkpoint directory
    needed - at the price of recomputing nothing if an executor is lost mid-write (the job
    simply fails and is re-run by Oozie).
    """
    return df.localCheckpoint(eager=eager)
