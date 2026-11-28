"""
Price / promotion bridge: ``synth_core.bridge_price_promo_daily`` (partition ``calendar_dt``).

Step ``core.price_promo_bridge`` of the promo_pricing pipeline - one row per SKU x store x day
with the regular price, the effective price after the best promotion, all active promo ids,
clearance flag and price-change markers.  Consumers: features/price_elasticity.py,
features/product_demand_features.py, analytics/promo_effectiveness.py,
sql/marts/mart_promo_effectiveness.hql, sql/marts/heavy_price_elasticity_backfill.hql.
Design notes: Jupyter_Notebooks/engineering/price_promo_bridge_design.

Steps
-----
``expand_price_ranges``           price rows (``ALL`` = chain-wide) -> one row per day of their
                                  validity, clipped to the build window (``sequence`` + explode)
``resolve_chain_vs_store_prices`` chain rows expanded to every open store by broadcasting
                                  dim_store (2023-10, RDE-2858); precedence per SKU x store x
                                  day: price type rank (CLEARANCE > MARKDOWN > REGULAR), store
                                  row over ``ALL``, latest ``change_ts``
``overlay_promotions``            active promotions eligible for the SKU, store and channel
``select_best_promo``             lowest promotional unit price wins; all ids are listed
``compute_effective_price``       effective = min(shelf price, best promo price); clearance is
                                  final (promotions never stack on clearance)
``flag_price_changes``            change flag and days since the last change, seeded from the
                                  previous day's bridge partition

Chain-wide rows are USD and only apply to USD stores; Canadian stores are priced by their own
store rows (change reason FX_ALIGNMENT) - otherwise a chain markdown would put a USD price on
a CAD shelf (RDE-1702).

Volumes and modes
-----------------
~250k active SKUs x ~1,200 stores; ~50M grid rows per day (2024), 3.3 TB for five years.
Daily mode rebuilds the trailing ``rebuild_days`` (28) so back-dated price corrections and
promotion edits reach the consumers; 5-7 minutes on the ``large`` profile.
``--param mode=backfill`` with --start-date/--end-date runs month-sized chunks
(``chunk_days`` 31, config/heavy_jobs.yaml ``price_promo_bridge_backfill``), each chunk an
idempotent dynamic-partition overwrite of its days; finished chunks are marked under
``<checkpoint_root>/build_price_promo_bridge/_chunks/`` and skipped with ``resume=true``.
Five years (~87B rows, 59 chunks) take 8-10 h at 2 chunks in parallel on
``root.synthmart.heavy``; the elasticity backfill (14-20 h) runs after it the same weekend.
"""
import collections
import datetime
from decimal import Decimal

from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType

from store_analytics.common.constants import BASE_CURRENCY, CHAIN_WIDE_STORE_ID, HIGH_DATE, PRICE_TYPES
from store_analytics.common.dataframe_utils import add_audit_columns, deduplicate, to_decimal
from store_analytics.common.date_utils import add_days, chunk_date_range, format_date, parse_date
from store_analytics.common.exceptions import ConfigError, DataQualityError
from store_analytics.common.job_base import SparkJob
from store_analytics.common.table_registry import Tables
from store_analytics.engineering.core.surrogate_keys import UNKNOWN_SK, lookup_surrogate_key

MONEY = DecimalType(18, 2)
PCT = DecimalType(7, 4)

PRICE_TYPE_RANK = collections.OrderedDict([("CLEARANCE", 30), ("MARKDOWN", 20), ("REGULAR", 10)])
#: promo types that change the shelf price; LOYALTY_MULTIPLIER only multiplies points
PRICE_PROMO_TYPES = ("PCT_OFF", "AMT_OFF", "BOGO", "BUNDLE")
MIN_PRICE = Decimal("0.01")
DEFAULT_REBUILD_DAYS = 28
DEFAULT_CHUNK_DAYS = 31
ONLINE_FORMAT = "ONLINE_DC"
ONLINE_CHANNELS = ("WEB", "APP")

BRIDGE_COLUMNS = (
    "product_sk", "sku_id", "store_sk", "store_id", "regular_price", "effective_price", "price_type",
    "active_promo_ids", "best_promo_id", "best_promo_discount_pct", "is_on_promo", "is_clearance",
    "price_change_flag", "days_since_price_change", "load_ts", "calendar_dt",
)
GRID_KEY = ("sku_id", "store_id", "calendar_dt")


def _date_lit(value):
    return F.lit(format_date(parse_date(value))).cast("date")


def _money_lit(value):
    return F.lit(str(value)).cast(MONEY)


# ---------------------------------------------------------------------------------------------
# 1. expansion
# ---------------------------------------------------------------------------------------------
def normalize_prices(prices_df):
    """Clean price rows: codes upper-cased, ``ALL`` for chain rows, unusable prices dropped,
    and one row per SKU x store x price type x start date (latest ``change_ts`` wins - the
    merchandising tool re-sends a corrected row with the same start date)."""
    store = F.upper(F.trim(F.coalesce(F.col("store_id"), F.lit(CHAIN_WIDE_STORE_ID))))
    cleaned = (prices_df
               .withColumn("store_id", F.when(store == "", F.lit(CHAIN_WIDE_STORE_ID)).otherwise(store))
               .withColumn("price_type", F.upper(F.trim(F.col("price_type"))))
               .where(F.col("price").isNotNull() & (F.col("price") > 0))
               .where(F.col("price_type").isin(*PRICE_TYPES))
               .where(F.col("effective_start_date").isNotNull()))
    return deduplicate(cleaned, ["sku_id", "store_id", "price_type", "effective_start_date"],
                       ["change_ts", "load_ts"], keep="last")


def expand_price_ranges(prices_df, start_date, end_date):
    """One row per price row and calendar day of ``[start_date, end_date]`` it is valid on.

    A row is valid from ``effective_start_date`` to the earlier of its
    ``effective_end_date`` (9999-12-31 = open) and the day before the next row of the same
    SKU, store and price type starts - a new REGULAR price ends the previous one even if
    the feed left it open.  Ranges are clipped to the window *before* the explode, so an
    open-ended 2019 price costs one row per window day, not one per day since 2019.
    Output: sku_id, store_id, price_type, price, price_start_date, change_ts, change_reason,
    is_store_row, calendar_dt (DATE).
    """
    start, end = _date_lit(start_date), _date_lit(end_date)
    rows = normalize_prices(prices_df)
    following = Window.partitionBy("sku_id", "store_id", "price_type").orderBy(
        F.col("effective_start_date").asc(), F.col("change_ts").asc())
    next_start = F.lead(F.col("effective_start_date")).over(following)
    feed_end = F.coalesce(F.col("effective_end_date"), F.lit(HIGH_DATE).cast("date"))
    valid_to = F.when(next_start.isNotNull(), F.least(feed_end, F.date_sub(next_start, 1))).otherwise(feed_end)
    ranged = rows.withColumn("valid_to", valid_to)
    clipped = (ranged
               .withColumn("range_start", F.greatest(F.col("effective_start_date"), start))
               .withColumn("range_end", F.least(F.col("valid_to"), end))
               .where(F.col("range_start") <= F.col("range_end")))
    return clipped.select(
        F.col("sku_id"),
        F.col("store_id"),
        F.col("price_type"),
        F.col("price").cast(MONEY).alias("price"),
        F.col("effective_start_date").alias("price_start_date"),
        F.col("change_ts"),
        F.col("change_reason"),
        (F.col("store_id") != CHAIN_WIDE_STORE_ID).alias("is_store_row"),
        F.explode(F.sequence(F.col("range_start"), F.col("range_end"))).alias("calendar_dt"),
    )


# ---------------------------------------------------------------------------------------------
# 2. precedence
# ---------------------------------------------------------------------------------------------
def store_frame(stores_df, base_currency=BASE_CURRENCY):
    """Stores that can carry prices: store_id, store_sk, store_format, currency, open/close dates.

    Not filtered on ``is_active``: a backfill must price stores that have closed since; the
    open/close dates decide per day (see :func:`resolve_chain_vs_store_prices`).
    """
    return stores_df.select(
        "store_id", "store_sk", "store_format",
        F.coalesce(F.col("currency_cd"), F.lit(base_currency)).alias("currency_cd"),
        "open_date", "close_date")


def resolve_chain_vs_store_prices(grid, stores_df, base_currency=BASE_CURRENCY):
    """Collapse the expanded price rows to one row per SKU x store x day.

    Chain rows are expanded map-side to every USD store open on the day (broadcast of the
    ~1,200 store rows); store rows are joined to their store.  The winner is the highest
    ``PRICE_TYPE_RANK`` + 1 for store rows, then the latest ``change_ts``.  ``regular_price``
    is the winning REGULAR row (store over chain) - the base of every discount; when only a
    markdown exists the shelf price stands in for it.  Rows for stores missing in dim_store
    are dropped (they are counted by the job).
    """
    stores = F.broadcast(store_frame(stores_df, base_currency))
    open_on_day = (F.col("open_date").isNull() | (F.col("open_date") <= F.col("calendar_dt"))) & \
        (F.col("close_date").isNull() | (F.col("close_date") > F.col("calendar_dt")))
    chain = (grid.where(~F.col("is_store_row")).drop("store_id")
             .crossJoin(stores.where(F.col("currency_cd") == base_currency)))
    store_rows = grid.where(F.col("is_store_row")).join(stores, "store_id", "inner")
    expanded = chain.unionByName(store_rows).where(open_on_day)

    rank_map = F.create_map(*[item for pair in PRICE_TYPE_RANK.items() for item in (F.lit(pair[0]), F.lit(pair[1]))])
    ranked = expanded.withColumn("price_rank", rank_map[F.col("price_type")] + F.col("is_store_row").cast("int"))
    winner = F.max(F.struct(F.col("price_rank"), F.col("change_ts"), F.col("price"), F.col("price_type"),
                            F.col("price_start_date"), F.col("change_reason")))
    regular = F.max(F.when(F.col("price_type") == "REGULAR",
                           F.struct(F.col("is_store_row").cast("int").alias("store_row"), F.col("change_ts"),
                                    F.col("price"), F.col("price_start_date"))))
    collapsed = ranked.groupBy("sku_id", "store_id", "store_sk", "store_format", "currency_cd", "calendar_dt").agg(
        winner.alias("_winner"), regular.alias("_regular"), F.count(F.lit(1)).alias("candidate_rows"))
    return collapsed.select(
        "sku_id", "store_id", "store_sk", "store_format", "currency_cd", "calendar_dt",
        F.col("_winner.price_type").alias("price_type"),
        F.col("_winner.price").alias("shelf_price"),
        F.col("_winner.price_start_date").alias("price_start_date"),
        F.col("_winner.change_reason").alias("change_reason"),
        F.coalesce(F.col("_regular.price"), F.col("_winner.price")).alias("regular_price"),
        F.col("_regular.price").isNull().alias("missing_regular"),
        "candidate_rows",
    )


# ---------------------------------------------------------------------------------------------
# 3-5. promotions
# ---------------------------------------------------------------------------------------------
#: price jump between consecutive rows of a SKU x store x type above this factor is reported
FAT_FINGER_FACTOR = Decimal("5")


def sanitize_promotions(promos_df):
    """Promotions the bridge may apply, plus the rejected ones with a reason.

    Returns ``(valid_df, rejected_df)``.  Rejected: end before start, PCT_OFF outside
    0 < value < 100, AMT_OFF <= 0, BOGO without a positive discount, BUNDLE without
    ``bundle_price`` / ``bundle_qty`` terms.  The merchandising tool lets planners save
    drafts with placeholder values (100 % off, -1 $); a promotion like that must never reach
    the effective price.  LOYALTY_MULTIPLIER rows pass unchanged - they never price.
    """
    promo_type = F.upper(F.col("promo_type"))
    value = F.col("discount_value")
    terms = F.col("terms")
    reason = (F.when(F.col("start_date").isNull() | F.col("end_date").isNull(), F.lit("MISSING_DATES"))
              .when(F.col("end_date") < F.col("start_date"), F.lit("END_BEFORE_START"))
              .when((promo_type == "PCT_OFF") & ((value <= 0) | (value >= 100)), F.lit("PCT_OUT_OF_RANGE"))
              .when((promo_type == "AMT_OFF") & (value <= 0), F.lit("AMT_NOT_POSITIVE"))
              .when((promo_type == "BOGO") & (F.coalesce(terms.getItem("get_pct_off").cast("double"),
                                                         value.cast("double")) <= 0), F.lit("BOGO_NO_DISCOUNT"))
              .when((promo_type == "BUNDLE") & (terms.getItem("bundle_price").isNull() |
                                                (F.coalesce(terms.getItem("bundle_qty").cast("int"), F.lit(0)) < 2)),
                    F.lit("BUNDLE_TERMS_MISSING")))
    flagged = promos_df.withColumn("reject_reason", reason)
    valid = flagged.where(F.col("reject_reason").isNull()).drop("reject_reason")
    rejected = flagged.where(F.col("reject_reason").isNotNull()).select("promo_id", "promo_type", "discount_value",
                                                                         "reject_reason")
    return valid, rejected


def price_history_findings(prices_df):
    """Price rows a merchandising analyst should review (not blocking, not changed).

    * ``FAT_FINGER``   price more than ``FAT_FINGER_FACTOR`` x (or less than 1/x) the previous
                       row of the same SKU, store and price type
    * ``ABOVE_REGULAR`` a MARKDOWN / CLEARANCE price above the chain REGULAR price that
                       starts on or before it (inverted markdowns)
    * ``OPEN_SUPERSEDED`` an open-ended row followed by a later row of the same type - the
                       later row ends it (legal, but usually a missing end date in the feed)
    """
    rows = normalize_prices(prices_df)
    ordered = Window.partitionBy("sku_id", "store_id", "price_type").orderBy("effective_start_date", "change_ts")
    previous = F.lag(F.col("price")).over(ordered)
    following_start = F.lead(F.col("effective_start_date")).over(ordered)
    factor = F.lit(str(FAT_FINGER_FACTOR)).cast("decimal(9,4)")
    staged = (rows.withColumn("_prev_price", previous)
              .withColumn("_next_start", following_start))
    fat_finger = staged.where(F.col("_prev_price").isNotNull() &
                              ((F.col("price") > F.col("_prev_price") * factor) |
                               (F.col("price") * factor < F.col("_prev_price")))) \
        .select("sku_id", "store_id", "price_type", "effective_start_date", "price", F.lit("FAT_FINGER").alias("finding"))
    superseded = staged.where(F.col("_next_start").isNotNull() &
                              (F.coalesce(F.col("effective_end_date"), F.lit(HIGH_DATE).cast("date")) >=
                               F.col("_next_start"))) \
        .select("sku_id", "store_id", "price_type", "effective_start_date", "price",
                F.lit("OPEN_SUPERSEDED").alias("finding"))
    regular = rows.where((F.col("price_type") == "REGULAR") & (F.col("store_id") == CHAIN_WIDE_STORE_ID)).select(
        F.col("sku_id").alias("_r_sku"), F.col("price").alias("_r_price"),
        F.col("effective_start_date").alias("_r_start"))
    reduced = rows.where(F.col("price_type").isin("MARKDOWN", "CLEARANCE"))
    latest_regular = Window.partitionBy("sku_id", "store_id", "price_type", "effective_start_date").orderBy(
        F.col("_r_start").desc())
    inverted = (reduced.join(regular, (F.col("sku_id") == F.col("_r_sku")) &
                             (F.col("_r_start") <= F.col("effective_start_date")), "inner")
                .withColumn("_rn", F.row_number().over(latest_regular)).where(F.col("_rn") == 1)
                .where(F.col("price") > F.col("_r_price"))
                .select("sku_id", "store_id", "price_type", "effective_start_date", "price",
                        F.lit("ABOVE_REGULAR").alias("finding")))
    return fat_finger.unionByName(superseded).unionByName(inverted)


def promo_sku_list(promos_df, products_df=None):
    """promo_id x sku_id for all promotions, with their rules.

    Promotions list their SKUs; department- or category-wide promotions (empty
    ``eligible_skus`` with ``terms['dept_cd']`` / ``terms['category_cd']``) are expanded over
    the current products when ``products_df`` is given, otherwise skipped.
    """
    promos = promos_df.select(
        "promo_id", F.upper(F.col("promo_type")).alias("promo_type"),
        F.col("discount_value").cast("decimal(18,4)").alias("discount_value"),
        "start_date", "end_date",
        F.coalesce(F.col("channels"), F.array()).alias("channels"),
        F.coalesce(F.col("eligible_skus"), F.array()).alias("eligible_skus"),
        F.coalesce(F.col("eligible_stores"), F.array()).alias("eligible_stores"),
        "terms")
    listed = promos.where(F.size(F.col("eligible_skus")) > 0).select(
        "*", F.explode(F.col("eligible_skus")).alias("sku_id")).drop("eligible_skus")
    if products_df is None:
        return listed
    current = products_df.where(F.coalesce(F.col("is_current"), F.lit(True))).select(
        F.col("sku_id").alias("_h_sku_id"), F.col("dept_cd").alias("_h_dept_cd"),
        F.col("category_cd").alias("_h_category_cd"))
    scoped = promos.where((F.size(F.col("eligible_skus")) == 0) &
                          (F.col("terms").getItem("dept_cd").isNotNull() |
                           F.col("terms").getItem("category_cd").isNotNull()))
    hierarchy = scoped.join(
        F.broadcast(current),
        (F.col("terms").getItem("category_cd") == F.col("_h_category_cd")) |
        (F.col("terms").getItem("category_cd").isNull() & (F.col("terms").getItem("dept_cd") == F.col("_h_dept_cd"))),
        "inner").withColumnRenamed("_h_sku_id", "sku_id").drop("eligible_skus", "_h_dept_cd", "_h_category_cd")
    return listed.unionByName(hierarchy)


def promo_unit_price(regular_col="regular_price"):
    """Promotional unit price Column for the promo columns of :func:`overlay_promotions`.

    PCT_OFF   regular x (1 - value/100), discount capped at ``terms.max_discount_amt``
    AMT_OFF   max(regular - value, 0.01)
    BOGO      average unit price over the deal: regular x (1 - get_pct_off/100 / buy_qty)
              (defaults buy 2, 100 % off the second = regular x 0.5)
    BUNDLE    ``terms.bundle_price / terms.bundle_qty`` when below regular
    LOYALTY_MULTIPLIER  NULL (points only)
    """
    regular = F.col(regular_col)
    value = F.col("discount_value")
    terms = F.col("terms")
    pct_discount = regular * value / F.lit(100)
    cap = terms.getItem("max_discount_amt").cast(MONEY)
    pct_price = regular - F.when(cap.isNotNull(), F.least(pct_discount, cap)).otherwise(pct_discount)
    amt_price = F.greatest(regular - value, _money_lit(MIN_PRICE))
    buy_qty = F.coalesce(terms.getItem("buy_qty").cast("int"), F.lit(2))
    get_pct = F.coalesce(terms.getItem("get_pct_off").cast("decimal(9,4)"), value, F.lit(100))
    bogo_price = regular * (F.lit(1) - get_pct / F.lit(100) / buy_qty)
    bundle_unit = terms.getItem("bundle_price").cast("decimal(18,4)") / terms.getItem("bundle_qty").cast("int")
    bundle_price = F.when(bundle_unit < regular, bundle_unit)
    price = (F.when(F.col("promo_type") == "PCT_OFF", pct_price)
             .when(F.col("promo_type") == "AMT_OFF", amt_price)
             .when(F.col("promo_type") == "BOGO", bogo_price)
             .when(F.col("promo_type") == "BUNDLE", bundle_price))
    return to_decimal(price, 18, 2)


def overlay_promotions(grid, promos_df, products_df=None):
    """Grid rows joined to every eligible active promotion (rows without promotion kept).

    Eligible = SKU listed (or in the promoted department/category), day within start/end,
    store listed or promotion chain-wide (no stores), and channel: physical stores need
    ``STORE``, the online fulfilment DC needs ``WEB`` or ``APP``.  The promotion list is
    small (a few thousand promo x SKU rows per day) and broadcast.  Adds promo_id,
    promo_type and promo_price (NULL for loyalty multipliers).
    """
    promos = F.broadcast(promo_sku_list(promos_df, products_df).select(
        F.col("promo_id"), F.col("promo_type"), F.col("discount_value"), F.col("terms"),
        F.col("sku_id").alias("_p_sku_id"), F.col("start_date").alias("_p_start"), F.col("end_date").alias("_p_end"),
        F.col("channels").alias("_p_channels"), F.col("eligible_stores").alias("_p_stores")))
    store_ok = (F.size(F.col("_p_stores")) == 0) | F.expr("array_contains(_p_stores, store_id)")
    online = F.col("store_format") == ONLINE_FORMAT
    channel_ok = (F.size(F.col("_p_channels")) == 0) | \
        F.when(online, F.expr("array_contains(_p_channels, 'WEB') OR array_contains(_p_channels, 'APP')")) \
         .otherwise(F.expr("array_contains(_p_channels, 'STORE')"))
    condition = (F.col("sku_id") == F.col("_p_sku_id")) & \
        (F.col("calendar_dt") >= F.col("_p_start")) & (F.col("calendar_dt") <= F.col("_p_end")) & \
        store_ok & channel_ok
    joined = grid.join(promos, condition, "left")
    return (joined.withColumn("promo_price", F.when(F.col("promo_type").isin(*PRICE_PROMO_TYPES),
                                                    promo_unit_price()))
            .drop("_p_sku_id", "_p_start", "_p_end", "_p_channels", "_p_stores", "discount_value", "terms"))


def select_best_promo(grid):
    """Back to one row per SKU x store x day: ``active_promo_ids`` (sorted) and the promotion
    with the lowest unit price (``best_promo_id``, ``best_promo_price``; ties by promo id)."""
    keys = list(GRID_KEY)
    carried = [c for c in grid.columns if c not in keys + ["promo_id", "promo_type", "promo_price"]]
    best = F.min(F.when(F.col("promo_price").isNotNull(), F.struct(F.col("promo_price"), F.col("promo_id"))))
    collapsed = grid.groupBy(*keys).agg(
        *([F.first(F.col(c)).alias(c) for c in carried] +
          [F.sort_array(F.collect_set(F.col("promo_id"))).alias("active_promo_ids"),
           best.alias("_best")]))
    return (collapsed
            .withColumn("best_promo_id", F.col("_best.promo_id"))
            .withColumn("best_promo_price", F.col("_best.promo_price"))
            .drop("_best"))


def compute_effective_price(grid):
    """``effective_price`` and the promotion flags.

    Clearance prices are final: listed promotions are not applied and ``best_promo_id`` is
    cleared.  Otherwise the best promotion applies when it is below the shelf price
    (a markdown can already be cheaper than the promotion).  The effective price never
    exceeds the regular price and never drops below 0.01.  ``best_promo_discount_pct`` is
    the depth of the applied promotion as a fraction of the regular price.
    """
    clearance = F.col("price_type") == "CLEARANCE"
    applies = ~clearance & F.col("best_promo_price").isNotNull() & (F.col("best_promo_price") < F.col("shelf_price"))
    effective = F.when(applies, F.col("best_promo_price")).otherwise(F.col("shelf_price"))
    effective = F.greatest(F.least(effective, F.col("regular_price")), _money_lit(MIN_PRICE))
    depth = F.when(applies & (F.col("regular_price") > 0),
                   F.round((F.col("regular_price") - F.col("best_promo_price")).cast("decimal(18,6)") /
                           F.col("regular_price"), 4))
    return (grid
            .withColumn("is_clearance", clearance)
            .withColumn("is_on_promo", applies)
            .withColumn("best_promo_id", F.when(applies, F.col("best_promo_id")))
            .withColumn("effective_price", effective.cast(MONEY))
            .withColumn("best_promo_discount_pct", F.coalesce(depth, F.lit(0)).cast(PCT))
            .withColumn("active_promo_ids", F.coalesce(F.col("active_promo_ids"), F.array().cast("array<string>"))))


# ---------------------------------------------------------------------------------------------
# 6. change markers
# ---------------------------------------------------------------------------------------------
def flag_price_changes(grid, prev_day_df):
    """``price_change_flag`` and ``days_since_price_change``.

    A change is a different regular price or price type than on the previous day.  The
    previous day comes from inside the grid (multi-day builds) or, for the first grid day,
    from ``prev_day_df`` - the bridge partition of the day before (columns sku_id, store_id,
    regular_price, price_type, days_since_price_change, calendar_dt; may be None).  Without
    any previous row a change is assumed when the winning price starts on the day itself,
    and the day count runs from the winning price's start date.

    TODO(PS): re-pricing inside a running markdown is not detected - needs the shelf price
    in the bridge (RDE-2716).
    """
    keyed = grid
    if prev_day_df is not None:
        seed = prev_day_df.select(
            F.col("sku_id").alias("_s_sku_id"), F.col("store_id").alias("_s_store_id"),
            F.col("regular_price").cast(MONEY).alias("_s_regular"), F.col("price_type").alias("_s_type"),
            F.col("days_since_price_change").alias("_s_days"),
            F.to_date(F.col("calendar_dt").cast("string")).alias("_s_dt"))
        keyed = keyed.join(seed, (F.col("sku_id") == F.col("_s_sku_id")) & (F.col("store_id") == F.col("_s_store_id")) &
                           (F.datediff(F.col("calendar_dt"), F.col("_s_dt")) == 1), "left") \
                     .drop("_s_sku_id", "_s_store_id")
    else:
        keyed = (keyed.withColumn("_s_regular", F.lit(None).cast(MONEY))
                 .withColumn("_s_type", F.lit(None).cast("string"))
                 .withColumn("_s_days", F.lit(None).cast("int"))
                 .withColumn("_s_dt", F.lit(None).cast("date")))
    by_item = Window.partitionBy("sku_id", "store_id").orderBy("calendar_dt")
    running = by_item.rowsBetween(Window.unboundedPreceding, Window.currentRow)
    prev_dt = F.lag(F.col("calendar_dt")).over(by_item)
    in_grid_prev = prev_dt.isNotNull() & (F.datediff(F.col("calendar_dt"), prev_dt) == 1)
    prev_regular = F.when(in_grid_prev, F.lag(F.col("regular_price")).over(by_item)).otherwise(F.col("_s_regular"))
    prev_type = F.when(in_grid_prev, F.lag(F.col("price_type")).over(by_item)).otherwise(F.col("_s_type"))
    staged = (keyed.withColumn("_prev_regular", prev_regular)
              .withColumn("_prev_type", prev_type)
              .withColumn("_has_prev", in_grid_prev | F.col("_s_dt").isNotNull()))
    changed = F.when(F.col("_has_prev"), (F.col("regular_price") != F.col("_prev_regular")) |
                     (F.col("price_type") != F.col("_prev_type"))) \
        .otherwise(F.col("calendar_dt") == F.col("price_start_date"))
    staged = staged.withColumn("price_change_flag", F.coalesce(changed, F.lit(False)))
    last_change = F.last(F.when(F.col("price_change_flag"), F.col("calendar_dt")), ignorenulls=True).over(running)
    seed_days = F.first(F.col("_s_days"), ignorenulls=True).over(running)
    seed_dt = F.first(F.col("_s_dt"), ignorenulls=True).over(running)
    days = (F.when(last_change.isNotNull(), F.datediff(F.col("calendar_dt"), last_change))
            .when(seed_dt.isNotNull(), seed_days + F.datediff(F.col("calendar_dt"), seed_dt))
            .otherwise(F.datediff(F.col("calendar_dt"), F.col("price_start_date"))))
    return (staged.withColumn("days_since_price_change", days.cast("int"))
            .drop("_prev_regular", "_prev_type", "_has_prev", "_s_regular", "_s_type", "_s_days", "_s_dt"))


# ---------------------------------------------------------------------------------------------
# assembly
# ---------------------------------------------------------------------------------------------
def attach_product_keys(grid, products_df):
    """product_sk valid at the end of the calendar day (SCD2 as-of)."""
    as_of = F.concat_ws(" ", F.col("calendar_dt").cast("string"), F.lit("23:59:59")).cast("timestamp")
    staged = grid.withColumn("_calendar_eod", as_of)
    keyed = lookup_surrogate_key(staged, products_df, ["sku_id"], ["sku_id"], "product_sk", as_of_col="_calendar_eod")
    return keyed.drop("_calendar_eod")


def build_bridge(prices_df, promos_df, stores_df, products_df, start_date, end_date, prev_day_df=None):
    """The full grid for ``[start_date, end_date]`` (pure; the job adds I/O, checks, chunks)."""
    grid = expand_price_ranges(prices_df, start_date, end_date)
    grid = resolve_chain_vs_store_prices(grid, stores_df)
    grid = overlay_promotions(grid, promos_df, products_df)
    grid = select_best_promo(grid)
    grid = compute_effective_price(grid)
    grid = flag_price_changes(grid, prev_day_df)
    return attach_product_keys(grid, products_df)


def finalize_bridge(grid):
    staged = add_audit_columns(grid).withColumn("calendar_dt", F.date_format(F.col("calendar_dt"), "yyyy-MM-dd"))
    return staged.select(*BRIDGE_COLUMNS)


def invariant_counts(grid):
    """Counts behind the bridge invariants (also DQ rules BPP_*): one row per key,
    effective <= regular, effective > 0."""
    duplicates = grid.groupBy(*GRID_KEY).count().where(F.col("count") > 1).count()
    row = grid.agg(
        F.count(F.lit(1)).alias("rows"),
        F.sum(F.when(F.col("effective_price") > F.col("regular_price"), 1).otherwise(0)).alias("above_regular"),
        F.sum(F.when(F.col("effective_price") <= 0, 1).otherwise(0)).alias("non_positive"),
        F.sum(F.col("is_on_promo").cast("int")).alias("on_promo"),
        F.sum(F.col("is_clearance").cast("int")).alias("clearance"),
        F.sum(F.col("price_change_flag").cast("int")).alias("price_changes"),
        F.sum(F.col("missing_regular").cast("int")).alias("missing_regular"),
        F.sum(F.when(F.col("product_sk") == UNKNOWN_SK, 1).otherwise(0)).alias("unknown_product"),
    ).collect()[0]
    counts = dict((k, int(row[k] or 0)) for k in row.asDict())
    counts["duplicate_keys"] = duplicates
    return counts


class PricePromoBridgeJob(SparkJob):
    """Build bridge_price_promo_daily for the trailing rebuild window (daily) or a range (backfill)."""

    job_name = "build_price_promo_bridge"
    pipeline = "promo_pricing"
    input_tables = (
        Tables.STG_PRICE_HISTORY,
        Tables.STG_PROMOTIONS,
        Tables.DIM_STORE,
        Tables.DIM_PRODUCT,
        Tables.BRIDGE_PRICE_PROMO_DAILY,
    )
    output_tables = (Tables.BRIDGE_PRICE_PROMO_DAILY,)
    output_paths = ("hdfs:/data/synthmart/checkpoints/build_price_promo_bridge",)
    spark_profile = "large"

    def __init__(self, spark, config, run_date, dry_run=False, params=None):
        super(PricePromoBridgeJob, self).__init__(spark, config, run_date, dry_run=dry_run, params=params)
        self.rebuild_days = self.param("rebuild_days", DEFAULT_REBUILD_DAYS, cast=int)
        if not 1 <= self.rebuild_days <= 92:
            raise ConfigError("rebuild_days must be within 1..92, got %s" % self.rebuild_days, key="rebuild_days")
        self.hdfs = None

    @property
    def mode(self):
        mode = str(self.param("mode", "daily")).lower()
        if mode not in ("daily", "backfill"):
            raise ConfigError("mode must be daily or backfill, got %r" % mode, key="mode")
        return mode

    def chunk_plan(self):
        if self.mode == "daily":
            return [(add_days(self.run_date, -(self.rebuild_days - 1)), self.run_date)]
        start = self.param("start_date", None, cast=datetime.date)
        end = self.param("end_date", None, cast=datetime.date) or self.run_date
        if start is None:
            raise ConfigError("mode=backfill needs --start-date", key="start_date")
        if start > end:
            raise ConfigError("start_date %s after end_date %s" % (start, end), key="start_date")
        heavy = self.config.get("heavy_jobs.price_promo_bridge_backfill") or {}
        chunk_days = self.param("chunk_days", heavy.get("chunk_size", DEFAULT_CHUNK_DAYS), cast=int)
        if chunk_days < 1:
            raise ConfigError("chunk_days must be positive", key="chunk_days")
        return chunk_date_range(start, end, chunk_days)

    # -- checkpoint markers ---------------------------------------------------------------
    def _marker(self, first_day, last_day):
        root = self.paths.checkpoint_dir(self.job_name) if self.paths is not None else \
            "/data/synthmart/checkpoints/%s" % self.job_name
        return "%s/_chunks/%s_%s.done" % (root, format_date(first_day).replace("-", ""),
                                          format_date(last_day).replace("-", ""))

    def _client(self):
        if self.hdfs is None:
            from store_analytics.common.hdfs_utils import HdfsClient
            self.hdfs = HdfsClient(self.config, dry_run=self.dry_run)
        return self.hdfs

    def chunk_done(self, first_day, last_day):
        if self.mode != "backfill" or not self.param("resume", False, cast=bool):
            return False
        try:
            return self._client().exists(self._marker(first_day, last_day))
        except Exception as exc:  # pylint: disable=broad-except
            self.logger.warning("Cannot check chunk marker (%s); rebuilding %s..%s", exc, first_day, last_day)
            return False

    def mark_chunk(self, first_day, last_day):
        if self.mode != "backfill" or self.dry_run:
            return
        try:
            self._client().touchz(self._marker(first_day, last_day))
        except Exception as exc:  # pylint: disable=broad-except
            self.logger.warning("Could not write chunk marker for %s..%s: %s", first_day, last_day, exc)

    # -- inputs ---------------------------------------------------------------------------
    def read_prices(self, first_day, last_day):
        prices = self.read_table(Tables.STG_PRICE_HISTORY)
        return prices.where((F.col("effective_start_date") <= _date_lit(last_day)) &
                            (F.coalesce(F.col("effective_end_date"), F.lit(HIGH_DATE).cast("date")) >=
                             _date_lit(first_day)))

    def read_promotions(self, first_day, last_day):
        promos = self.read_table(Tables.STG_PROMOTIONS)
        latest = deduplicate(promos, ["promo_id"], ["load_ts", "ingest_dt"], keep="last")
        overlapping = latest.where((F.col("start_date") <= _date_lit(last_day)) &
                                   (F.col("end_date") >= _date_lit(first_day)))
        valid, rejected = sanitize_promotions(overlapping)
        reasons = dict((r["reject_reason"], int(r["count"])) for r in rejected.groupBy("reject_reason").count().collect())
        if reasons:
            sample = [r["promo_id"] for r in rejected.select("promo_id").limit(10).collect()]
            self.logger.warning("Promotions not applied in %s..%s: %s (e.g. %s)", first_day, last_day, reasons,
                                ", ".join(sample))
        self.increment_metric("rejected_promotions", sum(reasons.values()))
        return valid

    def read_seed(self, first_day):
        previous = format_date(add_days(first_day, -1))
        return self.read_table(Tables.BRIDGE_PRICE_PROMO_DAILY, {"calendar_dt": previous},
                               columns=["sku_id", "store_id", "regular_price", "price_type",
                                        "days_since_price_change", "calendar_dt"])

    # -- run ------------------------------------------------------------------------------
    def validate(self, counts, first_day, last_day):
        span = "%s..%s" % (first_day, last_day)
        if counts["duplicate_keys"]:
            raise DataQualityError("%d SKU x store x day key(s) appear more than once in %s"
                                   % (counts["duplicate_keys"], span), rule_id="BPP_UNIQUE_KEY", details=counts)
        if counts["above_regular"] or counts["non_positive"]:
            raise DataQualityError("effective price invariant broken in %s: %d above regular, %d non-positive"
                                   % (span, counts["above_regular"], counts["non_positive"]),
                                   rule_id="BPP_EFFECTIVE_PRICE", details=counts)
        if counts["missing_regular"]:
            self.logger.warning("%d grid row(s) in %s without a REGULAR price (markdown only); shelf price used "
                                "as regular", counts["missing_regular"], span)
        if counts["unknown_product"]:
            self.logger.warning("%d grid row(s) for SKUs missing in dim_product", counts["unknown_product"])

    def report_price_findings(self, first_day, last_day):
        """Merchandising review list for rows starting in the window (metrics + log only)."""
        prices = self.read_prices(first_day, last_day)
        findings = price_history_findings(prices).where(
            F.col("effective_start_date").between(_date_lit(first_day), _date_lit(last_day)))
        counts = dict((r["finding"], int(r["count"])) for r in findings.groupBy("finding").count().collect())
        for name in ("FAT_FINGER", "ABOVE_REGULAR", "OPEN_SUPERSEDED"):
            self.add_metric("price_findings_%s" % name.lower(), counts.get(name, 0))
        if counts.get("FAT_FINGER") or counts.get("ABOVE_REGULAR"):
            sample = findings.where(F.col("finding") != "OPEN_SUPERSEDED").limit(5).collect()
            self.logger.warning("Price rows to review: %s, e.g. %s", counts,
                                ", ".join("%s/%s %s %s" % (r["sku_id"], r["store_id"], r["price_type"], r["price"])
                                          for r in sample))
        return counts

    def build_chunk(self, first_day, last_day, stores, products):
        prices = self.read_prices(first_day, last_day)
        promos = self.read_promotions(first_day, last_day)
        seed = self.read_seed(first_day)
        grid = self.persist(build_bridge(prices, promos, stores, products, first_day, last_day, seed))
        counts = invariant_counts(grid)
        self.validate(counts, first_day, last_day)
        for key, value in counts.items():
            self.increment_metric("grid_%s" % key, value)
        rows = counts["rows"]
        if rows:
            self.logger.info("Bridge %s..%s: %d rows, %.2f%% on promo, %.2f%% clearance, %d price change(s)",
                             first_day, last_day, rows, 100.0 * counts["on_promo"] / rows,
                             100.0 * counts["clearance"] / rows, counts["price_changes"])
            self.write_table(finalize_bridge(grid), Tables.BRIDGE_PRICE_PROMO_DAILY, partition_cols=["calendar_dt"])
        else:
            self.logger.warning("No prices valid in %s..%s", first_day, last_day)
        self._release_persisted()
        return rows

    def execute(self):
        plan = self.chunk_plan()
        stores = self.read_table(Tables.DIM_STORE)
        products = self.read_table(Tables.DIM_PRODUCT, columns=["product_sk", "sku_id", "dept_cd", "category_cd",
                                                                "effective_start_ts", "effective_end_ts",
                                                                "is_current"])
        unknown_stores = (self.read_table(Tables.STG_PRICE_HISTORY, columns=["store_id"])
                          .where(F.upper(F.col("store_id")) != CHAIN_WIDE_STORE_ID).select("store_id").distinct()
                          .join(stores.select("store_id"), "store_id", "left_anti").collect())
        if unknown_stores:
            self.logger.warning("Price rows for stores missing in dim_store are ignored: %s",
                                ", ".join(sorted(r["store_id"] for r in unknown_stores)[:20]))
        self.add_metric("unknown_price_stores", len(unknown_stores))
        if self.param("price_findings", True, cast=bool):
            self.report_price_findings(plan[0][0], plan[-1][1])
        processed = skipped = total = 0
        for index, (first_day, last_day) in enumerate(plan, start=1):
            if self.chunk_done(first_day, last_day):
                skipped += 1
                continue
            if len(plan) > 1:
                self.logger.info("Chunk %d/%d: %s..%s", index, len(plan), first_day, last_day)
            total += self.build_chunk(first_day, last_day, stores, products)
            self.mark_chunk(first_day, last_day)
            processed += 1
        self.add_metric("chunks_processed", processed)
        self.add_metric("chunks_skipped", skipped)
        if total == 0 and processed:
            return self.skip("no valid prices in %s..%s" % (plan[0][0], plan[-1][1]))
        return collections.OrderedDict([("mode", self.mode), ("window", "%s..%s" % (plan[0][0], plan[-1][1]))])


if __name__ == "__main__":  # pragma: no cover
    import sys
    sys.exit(PricePromoBridgeJob.main())
